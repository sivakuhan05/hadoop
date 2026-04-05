import java.io.IOException;
import java.util.*;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class Top3Movies {

    // Mapper
    public static class MovieMapper extends Mapper<LongWritable, Text, Text, Text> {

        public void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {

            String line = value.toString();

            // Skip header
            if (line.startsWith("movieId"))
                return;

            String[] parts = line.split(",");

            if (parts.length >= 4) {
                String title = parts[1];
                String genre = parts[2];
                String rating = parts[3];

                context.write(new Text(genre), new Text(title + "," + rating));
            }
        }
    }

    // Reducer
    public static class MovieReducer extends Reducer<Text, Text, Text, Text> {

        public void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {

            // Min-heap to keep top 3
            PriorityQueue<String[]> pq = new PriorityQueue<>(
                    (a, b) -> Double.compare(Double.parseDouble(a[1]), Double.parseDouble(b[1]))
            );

            for (Text val : values) {
                String[] parts = val.toString().split(",");
                pq.add(parts);

                if (pq.size() > 3) {
                    pq.poll();
                }
            }

            List<String[]> result = new ArrayList<>();

            while (!pq.isEmpty()) {
                result.add(pq.poll());
            }

            Collections.reverse(result);

            for (String[] movie : result) {
                context.write(key, new Text(movie[0] + "," + movie[1]));
            }
        }
    }

    // Driver
    public static void main(String[] args) throws Exception {

        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "Top 3 Movies by Genre");

        job.setJarByClass(Top3Movies.class);
        job.setMapperClass(MovieMapper.class);
        job.setReducerClass(MovieReducer.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}

