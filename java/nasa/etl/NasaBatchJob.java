package nasa.etl;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.TreeSet;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.WritableComparable;
import org.apache.hadoop.io.WritableComparator;
import org.apache.hadoop.mapreduce.Counter;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Partitioner;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.TaskInputOutputContext;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.MultipleOutputs;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * One MapReduce job per batch. The mapper parses each line and emits composite keys
 * (1 = Q1, 2 = Q2, 3 = Q3). For Q2 and Q3 the key also carries the host, which gives a free
 * secondary sort: records of one group arrive host by host, so the reducer counts distinct hosts
 * by watching the host change instead of keeping a HashSet. Values are always the triple
 * "count SEP bytes SEP errors"; a combiner sums triples that share a full key (same group and host)
 * on the map side. A grouping comparator and a partitioner look at the group prefix only. A single
 * reducer aggregates all three queries and writes q1/q2/q3 through MultipleOutputs.
 * Counters RECORDS and MALFORMED feed the stats file.
 */
public class NasaBatchJob extends Configured implements Tool {
    public static final String SEP = "\u0001";
    static final int TOP_N = 20;
    enum Count { RECORDS, MALFORMED }

    public static class ParseMapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Text key = new Text();
        private final Text value = new Text();
        private final Text kept = new Text();
        private MultipleOutputs<NullWritable, Text> mos;

        @Override
        @SuppressWarnings({"unchecked", "rawtypes"})
        protected void setup(Context ctx) { mos = new MultipleOutputs(ctx); }   // "parsed" is NullWritable/Text

        @Override
        protected void cleanup(Context ctx) throws IOException, InterruptedException { mos.close(); }

        @Override
        protected void map(LongWritable offset, Text text, Context ctx) throws IOException, InterruptedException {
            ctx.getCounter(Count.RECORDS).increment(1);
            String line = new String(text.getBytes(), 0, text.getLength(), StandardCharsets.ISO_8859_1);
            LogLine r = LogLine.parse(line);
            if (r == null) {
                ctx.getCounter(Count.MALFORMED).increment(1);
                return;
            }
            // Keep the valid record (UTF-8 text, SEP-delimited) for the dataset-wide NasaFinalJob.
            kept.set(r.host + SEP + r.logDate + SEP + r.hour + SEP + r.path + SEP + r.status + SEP + r.bytes);
            mos.write("parsed", NullWritable.get(), kept, "parsed/part");
            emit(ctx, key, value, "1" + SEP + r.logDate + SEP + r.status + SEP, 1, r.bytes, 0);
            emit(ctx, key, value, "2" + SEP + r.path + SEP + r.host, 1, r.bytes, 0);
            emit(ctx, key, value, "3" + SEP + r.logDate + SEP + r.hour + SEP + r.host, 1, 0, r.isError() ? 1 : 0);
        }
    }

    /** One map-output record: key = group + SEP + host (host empty for Q1), value = the triple. */
    static void emit(TaskInputOutputContext<?, ?, Text, Text> ctx, Text key, Text value, String k, long count, long bytes,
                     long errors) throws IOException, InterruptedException {
        key.set(k);
        value.set(count + SEP + bytes + SEP + errors);
        ctx.write(key, value);
    }

    /** Resource with its aggregates, ordered by request_count DESC then path ASC. */
    static final class Top implements Comparable<Top> {
        final String path; final long count, bytes; final int hosts;
        Top(String path, long count, long bytes, int hosts) { this.path = path; this.count = count; this.bytes = bytes; this.hosts = hosts; }
        public int compareTo(Top o) {
            if (count != o.count) return count > o.count ? -1 : 1;
            return path.compareTo(o.path);
        }
    }

    /** Index of the last SEP byte of a key: everything before it is the group, everything after it the host. */
    static int groupEnd(Text key) {
        byte[] b = key.getBytes();
        for (int i = key.getLength() - 1; i >= 0; i--) if (b[i] == 1) return i;
        return key.getLength();
    }

    /** The triple "count SEP bytes SEP errors" is added into acc[0..2]. */
    static void addTriple(Text v, long[] acc) {
        String s = v.toString();
        int i = s.indexOf(SEP), j = s.indexOf(SEP, i + 1);
        acc[0] += Long.parseLong(s.substring(0, i));
        acc[1] += Long.parseLong(s.substring(i + 1, j));
        acc[2] += Long.parseLong(s.substring(j + 1));
    }

    /**
     * Map-side partial aggregation. Groups by the FULL key (group + host), so it only adds up records
     * of the same group and host and can run zero, one or many times without changing the result.
     */
    public static class AggregateCombiner extends Reducer<Text, Text, Text, Text> {
        private final Text out = new Text();

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context ctx) throws IOException, InterruptedException {
            long[] acc = new long[3];
            for (Text v : values) addTriple(v, acc);
            out.set(acc[0] + SEP + acc[1] + SEP + acc[2]);
            ctx.write(key, out);
        }
    }

    /** Groups reducer input by the group prefix only, so one reduce() call sees every host of a group, in host order. */
    public static class GroupComparator extends WritableComparator {
        public GroupComparator() { super(Text.class, true); }

        @Override
        @SuppressWarnings("rawtypes")
        public int compare(WritableComparable a, WritableComparable b) {
            Text x = (Text) a, y = (Text) b;
            return compareBytes(x.getBytes(), 0, groupEnd(x), y.getBytes(), 0, groupEnd(y));
        }
    }

    /** Sends every record of a group to the same reducer (matters only if more than one reducer is configured). */
    public static class GroupPartitioner extends Partitioner<Text, Text> {
        @Override
        public int getPartition(Text key, Text value, int numPartitions) {
            byte[] b = key.getBytes();
            int h = 1, end = groupEnd(key);
            for (int i = 0; i < end; i++) h = 31 * h + b[i];
            return (h & Integer.MAX_VALUE) % numPartitions;
        }
    }

    /**
     * Reducer input is sorted by (group, host) and grouped by group. The host is read from the key, which
     * Hadoop updates as the values are iterated, and a host change closes the previous host: distinct hosts
     * are counted without any in-memory set.
     */
    public static class AggregateReducer extends Reducer<Text, Text, NullWritable, Text> {
        private MultipleOutputs<NullWritable, Text> out;
        private final TreeSet<Top> top = new TreeSet<>();
        private final Text line = new Text();

        @Override
        protected void setup(Context ctx) { out = new MultipleOutputs<>(ctx); }

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context ctx) throws IOException, InterruptedException {
            String[] k = new String(key.getBytes(), 0, groupEnd(key), StandardCharsets.UTF_8).split(SEP, -1);
            long[] total = new long[3];       // count, bytes, errors of the whole group
            long[] host = new long[3];        // the same, for the current host only
            byte[] cur = null;
            long hosts = 0, errHosts = 0;
            for (Text v : values) {
                int g = groupEnd(key), len = key.getLength() - g - 1;
                byte[] b = key.getBytes();
                if (cur == null || cur.length != len || !sameBytes(cur, b, g + 1)) {
                    if (cur != null) { hosts++; if (host[2] > 0) errHosts++; }
                    cur = java.util.Arrays.copyOfRange(b, g + 1, g + 1 + len);
                    host[0] = host[1] = host[2] = 0;
                }
                addTriple(v, host);
                addTriple(v, total);
            }
            if (cur != null) { hosts++; if (host[2] > 0) errHosts++; }
            switch (k[0]) {
                case "1":
                    emit("q1", k[1] + SEP + k[2] + SEP + total[0] + SEP + total[1]);
                    break;
                case "2":
                    top.add(new Top(k[1], total[0], total[1], (int) hosts));
                    if (top.size() > TOP_N) top.pollLast();
                    break;
                default: {
                    double rate = (double) total[2] / (double) total[0];
                    emit("q3", k[1] + SEP + Integer.parseInt(k[2]) + SEP + total[2] + SEP + total[0] + SEP + rate + SEP + errHosts);
                }
            }
        }

        private static boolean sameBytes(byte[] a, byte[] b, int off) {
            for (int i = 0; i < a.length; i++) if (a[i] != b[off + i]) return false;
            return true;
        }

        @Override
        protected void cleanup(Context ctx) throws IOException, InterruptedException {
            for (Top t : top) emit("q2", t.path + SEP + t.count + SEP + t.bytes + SEP + t.hosts);
            out.close();
        }

        private void emit(String name, String row) throws IOException, InterruptedException {
            line.set(row);
            out.write(name, NullWritable.get(), line, name + "/part");
        }
    }

    /**
     * Shared by the batch and the final job: composite key, combiner (switch nasa.etl.combiner, default on),
     * grouping comparator, partitioner and the one reducer. The combiner must group by the full key, so its
     * grouping comparator is set explicitly to the plain Text comparator.
     */
    static void configureAggregation(Job job, Configuration conf) {
        job.setReducerClass(AggregateReducer.class);
        if (conf.getBoolean("nasa.etl.combiner", true)) {
            job.setCombinerClass(AggregateCombiner.class);
            job.setCombinerKeyGroupingComparatorClass(Text.Comparator.class);
        }
        job.setGroupingComparatorClass(GroupComparator.class);
        job.setPartitionerClass(GroupPartitioner.class);
        job.setNumReduceTasks(1);
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 3) { System.err.println("usage: NasaBatchJob <input> <output> <parsed-dir>"); return 2; }
        Configuration conf = getConf();
        conf.set("textinputformat.record.delimiter", "\n");   // LF only; bare CR stays inside the line
        // One input split by default. nasa.etl.split.bytes > 0 cuts the chunk into splits of that size so that
        // several mappers can run at once (with mapreduce.local.map.tasks.maximum); results do not depend on it.
        long splitBytes = conf.getLong("nasa.etl.split.bytes", 0);
        if (splitBytes > 0) {
            conf.setLong("mapreduce.input.fileinputformat.split.minsize", 1);
            conf.setLong("mapreduce.input.fileinputformat.split.maxsize", splitBytes);
        } else {
            conf.setLong("mapreduce.input.fileinputformat.split.minsize", Long.MAX_VALUE);
        }
        Job job = Job.getInstance(conf, "nasa-batch");
        job.setJarByClass(NasaBatchJob.class);
        job.setMapperClass(ParseMapper.class);
        configureAggregation(job, conf);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(NullWritable.class);
        job.setOutputValueClass(Text.class);
        job.setInputFormatClass(TextInputFormat.class);
        job.setOutputFormatClass(TextOutputFormat.class);
        for (String name : new String[] {"q1", "q2", "q3", "parsed"})
            MultipleOutputs.addNamedOutput(job, name, TextOutputFormat.class, NullWritable.class, Text.class);
        FileInputFormat.addInputPath(job, new org.apache.hadoop.fs.Path(args[0]));
        FileOutputFormat.setOutputPath(job, new org.apache.hadoop.fs.Path(args[1]));
        if (!job.waitForCompletion(false)) return 1;
        Counter records = job.getCounters().findCounter(Count.RECORDS);
        Counter malformed = job.getCounters().findCounter(Count.MALFORMED);
        // MultipleOutputs creates a query directory only when it writes a row (a batch with no
        // valid record has none), so create all of them to give every batch the same layout.
        for (String name : new String[] {"q1", "q2", "q3"}) Files.createDirectories(Paths.get(args[1], name));
        // Hand this batch's valid records to the dataset-wide job (survives the batch output cleanup).
        Path parsed = Paths.get(args[1], "parsed");
        Files.createDirectories(parsed);
        Files.createDirectories(Paths.get(args[2]).getParent());
        Files.move(parsed, Paths.get(args[2]));
        Path stats = Paths.get(args[1], "stats");
        Files.createDirectories(stats);
        Files.write(stats.resolve("part-r-00000"),
            (records.getValue() + SEP + malformed.getValue() + "\n").getBytes(StandardCharsets.UTF_8));
        return 0;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Configuration(), new NasaBatchJob(), args));
    }
}
