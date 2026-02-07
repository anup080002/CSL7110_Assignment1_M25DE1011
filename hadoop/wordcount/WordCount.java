import java.io.IOException;
import java.util.StringTokenizer;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;

import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;

import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import org.apache.hadoop.util.GenericOptionsParser;

/**
 * WordCount (started from the official Hadoop MapReduce tutorial and then modified for:
 * - Q5: punctuation removal using replaceAll()
 * - Q9: total job time measurement + optional split.maxsize argument
 *
 * Usage:
 *   hadoop jar WordCount.jar <input> <output> [splitMaxSizeBytes]
 *
 * Example:
 *   hadoop jar WordCount.jar /user/anup/input/200.txt /user/anup/out_wc_1mb 1048576
 */
public class WordCount {

  public static class TokenizerMapper
      extends Mapper<LongWritable, Text, Text, IntWritable> {

    private static final IntWritable ONE = new IntWritable(1);
    private final Text word = new Text();

    @Override
    public void map(LongWritable key, Text value, Context context)
        throws IOException, InterruptedException {

      // Lowercase line
      String line = value.toString().toLowerCase();

      // Q5: remove punctuation (keep letters, digits, whitespace)
      // Replace anything not a letter/digit/whitespace with a space.
      line = line.replaceAll("[^\\p{L}\\p{N}\\s]+", " ");
      // Collapse multiple spaces
      line = line.replaceAll("\\s+", " ").trim();

      StringTokenizer itr = new StringTokenizer(line);
      while (itr.hasMoreTokens()) {
        String token = itr.nextToken().trim();
        if (!token.isEmpty()) {
          word.set(token);
          context.write(word, ONE);
        }
      }
    }
  }

  public static class IntSumReducer
      extends Reducer<Text, IntWritable, Text, IntWritable> {

    private final IntWritable result = new IntWritable();

    @Override
    public void reduce(Text key, Iterable<IntWritable> values, Context context)
        throws IOException, InterruptedException {

      int sum = 0;
      for (IntWritable val : values) {
        sum += val.get();
      }
      result.set(sum);
      context.write(key, result);
    }
  }

  public static void main(String[] args) throws Exception {
    Configuration conf = new Configuration();
    String[] otherArgs = new GenericOptionsParser(conf, args).getRemainingArgs();

    // WordCount <input> <output> [splitMaxSizeBytes]
    if (otherArgs.length < 2 || otherArgs.length > 3) {
      System.err.println("Usage: WordCount <input> <output> [splitMaxSizeBytes]");
      System.exit(2);
    }

    Job job = Job.getInstance(conf, "word count");
    job.setJarByClass(WordCount.class);

    job.setMapperClass(TokenizerMapper.class);
    job.setCombinerClass(IntSumReducer.class);
    job.setReducerClass(IntSumReducer.class);

    // Explicit types (good practice)
    job.setMapOutputKeyClass(Text.class);
    job.setMapOutputValueClass(IntWritable.class);
    job.setOutputKeyClass(Text.class);
    job.setOutputValueClass(IntWritable.class);

    // Q9: optional split.maxsize
    if (otherArgs.length == 3) {
      long splitMaxSizeBytes = Long.parseLong(otherArgs[2]);
      job.getConfiguration().setLong("mapreduce.input.fileinputformat.split.maxsize", splitMaxSizeBytes);
      System.out.println("INFO_SPLIT_MAXSIZE_BYTES=" + splitMaxSizeBytes);
    }

    FileInputFormat.addInputPath(job, new Path(otherArgs[0]));
    FileOutputFormat.setOutputPath(job, new Path(otherArgs[1]));

    long startMs = System.currentTimeMillis();
    boolean ok = job.waitForCompletion(true);
    long endMs = System.currentTimeMillis();

    System.out.println("TOTAL_JOB_TIME_MS=" + (endMs - startMs));
    System.exit(ok ? 0 : 1);
  }
}
