package nasa.etl;

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.MultipleOutputs;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * Dataset-wide (final) Q1-Q3: reads the valid records every batch job kept, emits the same
 * composite keys and reuses NasaBatchJob's combiner, comparators, partitioner and reducer, so batch and
 * final answers share one aggregation implementation.
 */
public class NasaFinalJob extends Configured implements Tool {
    static final String SEP = NasaBatchJob.SEP;

    public static class KeptMapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Text key = new Text();
        private final Text value = new Text();

        @Override
        protected void map(LongWritable offset, Text text, Context ctx) throws IOException, InterruptedException {
            // host, log_date, hour, path, status, bytes (the path never contains SEP: such lines are malformed)
            String[] f = text.toString().split(SEP, -1);
            int status = Integer.parseInt(f[4]);
            long bytes = Long.parseLong(f[5]);
            NasaBatchJob.emit(ctx, key, value, "1" + SEP + f[1] + SEP + f[4] + SEP, 1, bytes, 0);
            NasaBatchJob.emit(ctx, key, value, "2" + SEP + f[3] + SEP + f[0], 1, bytes, 0);
            NasaBatchJob.emit(ctx, key, value, "3" + SEP + f[1] + SEP + f[2] + SEP + f[0], 1, 0,
                status >= 400 && status <= 599 ? 1 : 0);
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 2) { System.err.println("usage: NasaFinalJob <parsed-root> <output>"); return 2; }
        Configuration conf = getConf();
        conf.set("textinputformat.record.delimiter", "\n");   // LF only, as in NasaBatchJob
        conf.setBoolean("mapreduce.input.fileinputformat.input.dir.recursive", true);
        Job job = Job.getInstance(conf, "nasa-final");
        job.setJarByClass(NasaFinalJob.class);
        job.setMapperClass(KeptMapper.class);
        NasaBatchJob.configureAggregation(job, conf);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(NullWritable.class);
        job.setOutputValueClass(Text.class);
        job.setInputFormatClass(TextInputFormat.class);
        job.setOutputFormatClass(TextOutputFormat.class);
        for (String name : new String[] {"q1", "q2", "q3"})
            MultipleOutputs.addNamedOutput(job, name, TextOutputFormat.class, NullWritable.class, Text.class);
        FileInputFormat.addInputPath(job, new org.apache.hadoop.fs.Path(args[0]));
        FileOutputFormat.setOutputPath(job, new org.apache.hadoop.fs.Path(args[1]));
        if (!job.waitForCompletion(false)) return 1;
        for (String name : new String[] {"q1", "q2", "q3"})
            java.nio.file.Files.createDirectories(java.nio.file.Paths.get(args[1], name));
        return 0;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Configuration(), new NasaFinalJob(), args));
    }
}
