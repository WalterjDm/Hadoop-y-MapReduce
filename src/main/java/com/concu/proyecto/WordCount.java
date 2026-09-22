package com.concu.proyecto;

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Partitioner;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class WordCount {


    // MAPPER

    public static class WordCountMapper
            extends Mapper<LongWritable, Text, Text, IntWritable> {

        private final IntWritable one = new IntWritable(1);
        private final Text outputKey = new Text();

        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {

            String line = value.toString().trim();

            // Si la linea esta vaciam la ignora

            if (line.isEmpty()) {
                return;
            }

            String[] words = line.split("\\s+");

            // Saber si queremos palabras o pares

            String mode = context.getConfiguration().get("wordcount.mode", "word");


            // Palabras individuales

            if (mode.equals("word")) {

                for (String word : words) {

                    if (!word.isEmpty()) {
                        outputKey.set(word);
                        context.write(outputKey, one);
                    }
                }
            }


            // Pares de palabras

            else if (mode.equals("pair")) {

                for (int i = 0; i < words.length - 1; i++) {

                    String pair = words[i] + " " + words[i + 1];

                    outputKey.set(pair);
                    context.write(outputKey, one);
                }
            }
        }
    }



    // REDUCER

    public static class WordCountReducer
            extends Reducer<Text, IntWritable, Text, IntWritable> {

        @Override
        protected void reduce(
                Text key,
                Iterable<IntWritable> values,
                Context context)
                throws IOException, InterruptedException {

            int sum = 0;

            for (IntWritable value : values) {
                sum += value.get();
            }

            context.write(key, new IntWritable(sum));
        }
    }



    // COMBINER

    public static class WordCountCombiner
            extends Reducer<Text, IntWritable, Text, IntWritable> {

        @Override
        protected void reduce(
                Text key,
                Iterable<IntWritable> values,
                Context context)
                throws IOException, InterruptedException {

            int sum = 0;

            for (IntWritable value : values) {
                sum += value.get();
            }

            context.write(key, new IntWritable(sum));
        }
    }



    // PARTITIONER PERSONALIZADO

    public static class WordCountPartitioner
            extends Partitioner<Text, IntWritable> {

        @Override
        public int getPartition(
                Text key,
                IntWritable value,
                int numPartitions) {

            return (key.hashCode() & Integer.MAX_VALUE) % numPartitions;
        }
    }



    // Job

    public static int run(
            String input,
            String output,
            String mode) throws Exception {

        return run(new Configuration(), input, output, mode);
    }

    public static int run(Configuration configuration, String input, String output,
            String mode) throws Exception {
        if (!"word".equals(mode) && !"pair".equals(mode)) {
            throw new IllegalArgumentException("Modo WordCount inválido: " + mode);
        }
        Configuration conf = new Configuration(configuration);

        conf.set("wordcount.mode", mode);

        Job job = Job.getInstance(
                conf,
                "WordCount - " + mode
        );

        job.setJarByClass(WordCount.class);

        // Mapper
        job.setMapperClass(WordCountMapper.class);

        // Combiner
        job.setCombinerClass(WordCountCombiner.class);

        // Partitioner
        job.setPartitionerClass(WordCountPartitioner.class);

        // Reducer
        job.setReducerClass(WordCountReducer.class);

        // Tipos de salida
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);

        // Entrada
        FileInputFormat.addInputPath(
                job,
                new Path(input)
        );

        // Salida
        FileOutputFormat.setOutputPath(
                job,
                new Path(output)
        );

        //  2 reducers
        job.setNumReduceTasks(2);

        return job.waitForCompletion(true) ? 0 : 1;
    }
}
