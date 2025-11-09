package com.example.bigdata;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

import java.io.IOException;
import java.time.LocalDate;
import java.time.Month;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;

public class TeamSeasonStats extends Configured implements Tool {

    private static final DateTimeFormatter DATE_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm");

    public static class StatsMapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Text outKey = new Text();
        private final Text outValue = new Text();

        @Override
        protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            if (key.get() == 0) return;
            String[] fields = value.toString().split(",");
            try {
                String homeTeamId = fields[1];
                String awayTeamId = fields[2];
                int homeScore = Integer.parseInt(fields[3]);
                int awayScore = Integer.parseInt(fields[4]);
                String dateStr = fields[5];
                int season = getSeasonFromDate(dateStr);
                if (season == -1) return;

                outKey.set(homeTeamId + "," + season);
                outValue.set(homeScore + ",1");
                context.write(outKey, outValue);

                outKey.set(awayTeamId + "," + season);
                outValue.set(awayScore + ",1");
                context.write(outKey, outValue);
            } catch (Exception e) {
                // Ignorujemy to
            }
        }

        private int getSeasonFromDate(String dateStr) {
            try {
                LocalDate date = LocalDate.parse(dateStr, DATE_FORMATTER);
                Month month = date.getMonth();
                int year = date.getYear();
                return (month.getValue() >= Month.AUGUST.getValue()) ? year : year - 1;
            } catch (DateTimeParseException e) {
                return -1;
            }
        }
    }

    public static class StatsReducer extends Reducer<Text, Text, NullWritable, Text> {
        private final Text result = new Text();

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
            long totalGoals = 0;
            long totalMatches = 0;
            for (Text val : values) {
                String[] parts = val.toString().split(",");
                try {
                    totalGoals += Long.parseLong(parts[0]);
                    totalMatches += Long.parseLong(parts[1]);
                } catch (Exception e) {}
            }
            if (totalMatches > 0) {
                double avgGoals = (double) totalGoals / totalMatches;
                String[] keyParts = key.toString().split(",");
                String outputLine = String.format("%s\t%s\t%d\t%f", keyParts[0], keyParts[1], totalMatches, avgGoals);
                result.set(outputLine);
                context.write(NullWritable.get(), result);
            }
        }
    }

    public static class StatsCombiner extends Reducer<Text, Text, Text, Text> {
        private final Text result = new Text();

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
            long totalGoals = 0;
            long totalMatches = 0;
            for (Text val : values) {
                String[] parts = val.toString().split(",");
                try {
                    totalGoals += Long.parseLong(parts[0]);
                    totalMatches += Long.parseLong(parts[1]);
                } catch (Exception e) {}
            }
            result.set(totalGoals + "," + totalMatches);
            context.write(key, result);
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("Zła ilość argumentów - powinno być: TeamSeasonStats <input_dir1> <output_dir3>");
            return -1;
        }
        Configuration conf = getConf();
        Job job = Job.getInstance(conf, "Team Season Stats");
        job.setJarByClass(TeamSeasonStats.class);
        job.setMapperClass(StatsMapper.class);
        job.setCombinerClass(StatsCombiner.class);
        job.setReducerClass(StatsReducer.class);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(NullWritable.class);
        job.setOutputValueClass(Text.class);
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        return job.waitForCompletion(true) ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        int exitCode = ToolRunner.run(new TeamSeasonStats(), args);
        System.exit(exitCode);
    }
}