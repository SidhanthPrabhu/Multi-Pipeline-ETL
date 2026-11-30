package nasa.etl;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.InputFormat;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.RecordReader;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.pig.LoadFunc;
import org.apache.pig.backend.hadoop.executionengine.mapReduceLayer.PigSplit;
import org.apache.pig.data.Tuple;
import org.apache.pig.data.TupleFactory;

/**
 * Pig loader that only READS lines: LF is the sole record delimiter (a bare CR stays inside the
 * line) and bytes are decoded as ISO-8859-1, so every byte survives unchanged. It never parses
 * log fields; all parsing happens in Pig Latin. One split keeps record boundaries exact.
 */
public class LfLatin1LineLoader extends LoadFunc {
    private RecordReader<?, Text> reader;
    private final TupleFactory tuples = TupleFactory.getInstance();

    @Override
    public void setLocation(String location, Job job) throws IOException {
        FileInputFormat.setInputPaths(job, new Path(location));
        job.getConfiguration().set("textinputformat.record.delimiter", "\n");
        job.getConfiguration().setLong("mapreduce.input.fileinputformat.split.minsize", Long.MAX_VALUE);
    }

    @Override
    public InputFormat getInputFormat() { return new TextInputFormat(); }

    @Override
    @SuppressWarnings("rawtypes")
    public void prepareToRead(RecordReader reader, PigSplit split) { this.reader = reader; }

    @Override
    public Tuple getNext() throws IOException {
        try {
            if (!reader.nextKeyValue()) return null;
            Text value = reader.getCurrentValue();
            String line = new String(value.getBytes(), 0, value.getLength(), StandardCharsets.ISO_8859_1);
            Tuple t = tuples.newTuple(1);
            t.set(0, line);
            return t;
        } catch (InterruptedException e) {
            throw new IOException(e);
        }
    }
}
