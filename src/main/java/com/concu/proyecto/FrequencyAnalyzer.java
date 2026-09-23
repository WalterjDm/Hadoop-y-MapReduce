package com.concu.proyecto;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.Partitioner;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * FrequencyAnalyzer
 * -------------------------------------------------------------
 * Proyecto: Word Count y Frequency Analysis con Hadoop MapReduce
 * Autor: Walter
 *
 * Implementa un análisis de conjuntos frecuentes al estilo Apriori
 * usando dos pasadas de MapReduce:
 *
 *   PASADA 1 (L1): cuenta ocurrencias de elementos individuales
 *                  (una reseña cuenta cada palabra una sola vez,
 *                  sin importar cuántas veces se repita en el texto)
 *                  y filtra los que cumplen Minimum Support.
 *
 *   PASADA 2 (L2): usando solo los elementos que pasaron L1, genera
 *                  todos los pares posibles dentro de cada reseña
 *                  y cuenta sus ocurrencias, filtrando de nuevo por
 *                  Minimum Support.
 *
 * Input esperado (salida de DataPreprocessor):
 *   Una reseña limpia por línea, palabras en minúscula separadas
 *   por espacios, sin puntuación ni caracteres especiales.
 *
 *   Ejemplo de línea:
 *     "el juego es muy divertido y adictivo"
 *
 * Si el formato real de DataPreprocessor es distinto (por ejemplo
 * incluye un id de reseña al inicio separado por tab), solo hay que
 * ajustar el parsing en los métodos map() de ambas pasadas.
 */
public class FrequencyAnalyzer {

    /** Ajusta este valor según el proyecto: Minimum Support >= 5000 */
    public static final int MIN_SUPPORT = 5000;

    // =====================================================================
    // PASADA 1: Conjuntos frecuentes de 1 elemento (L1)
    // =====================================================================

    public static class Pass1Mapper extends Mapper<LongWritable, Text, Text, IntWritable> {

        private static final IntWritable ONE = new IntWritable(1);
        private final Text wordOut = new Text();

        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {

            String line = value.toString().trim();
            if (line.isEmpty()) {
                return;
            }

            // Si DataPreprocessor incluye un id de reseña separado por tab,
            // descomenta la siguiente línea para quedarte solo con el texto:
            // line = line.contains("\t") ? line.split("\t", 2)[1] : line;

            String[] words = line.split("\\s+");

            // Usamos un Set para contar cada palabra UNA SOLA VEZ por reseña.
            // Esto es clave para Frequency Analysis: el "soporte" mide en
            // cuántas reseñas aparece el elemento, no cuántas veces se repite
            // dentro de una misma reseña (igual que en market basket analysis:
            // no importa si compraste 3 panes, la transacción cuenta 1 vez "pan").
            Set<String> uniqueWords = new HashSet<>();
            for (String w : words) {
                if (!w.isEmpty()) {
                    uniqueWords.add(w);
                }
            }

            for (String w : uniqueWords) {
                wordOut.set(w);
                context.write(wordOut, ONE);
            }
        }
    }

    /** Combiner reutilizable: suma parcial en el nodo map antes del shuffle */
    public static class SumCombiner extends Reducer<Text, IntWritable, Text, IntWritable> {
        private final IntWritable result = new IntWritable();

        @Override
        protected void reduce(Text key, Iterable<IntWritable> values, Context context)
                throws IOException, InterruptedException {
            int sum = 0;
            for (IntWritable v : values) {
                sum += v.get();
            }
            result.set(sum);
            context.write(key, result);
        }
    }

    public static class Pass1Reducer extends Reducer<Text, IntWritable, Text, IntWritable> {
        private final IntWritable result = new IntWritable();

        @Override
        protected void reduce(Text key, Iterable<IntWritable> values, Context context)
                throws IOException, InterruptedException {
            int sum = 0;
            for (IntWritable v : values) {
                sum += v.get();
            }
            // Filtro de Minimum Support: solo se conservan los elementos frecuentes
            if (sum >= MIN_SUPPORT) {
                result.set(sum);
                context.write(key, result);
            }
        }
    }

    // =====================================================================
    // PASADA 2: Conjuntos frecuentes de 2 elementos (L2)
    // =====================================================================

    public static class Pass2Mapper extends Mapper<LongWritable, Text, Text, IntWritable> {

        private static final IntWritable ONE = new IntWritable(1);
        private final Text pairOut = new Text();
        private Set<String> l1Items;

        /**
         * Carga el resultado de la Pasada 1 (L1) en memoria una sola vez
         * por tarea Map. Esto evita tener que
         * volver a contar TODO el vocabulario en la pasada 2 — solo
         * generamos pares entre elementos que ya sabemos que son frecuentes.
         */
        @Override
        protected void setup(Context context) throws IOException, InterruptedException {
            l1Items = new HashSet<>();
            Configuration conf = context.getConfiguration();
            String l1Path = conf.get("l1.output.path");

            Path path = new Path(l1Path);
            FileSystem fs = path.getFileSystem(conf);

            for (org.apache.hadoop.fs.FileStatus status : fs.listStatus(path)) {
                if (status.getPath().getName().startsWith("part-")) {
                    try (FSDataInputStream in = fs.open(status.getPath());
                         BufferedReader reader = new BufferedReader(
                                 new InputStreamReader(in, StandardCharsets.UTF_8))) {
                        String line;
                        while ((line = reader.readLine()) != null) {
                            String[] parts = line.split("\t");
                            if (parts.length >= 1 && !parts[0].isEmpty()) {
                                l1Items.add(parts[0]);
                            }
                        }
                    }
                }
            }
        }

        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {

            String line = value.toString().trim();
            if (line.isEmpty()) {
                return;
            }

            String[] words = line.split("\\s+");

            // Filtramos solo palabras que pasaron el umbral en L1
            Set<String> frequentInLine = new HashSet<>();
            for (String w : words) {
                if (!w.isEmpty() && l1Items.contains(w)) {
                    frequentInLine.add(w);
                }
            }

            List<String> items = new ArrayList<>(frequentInLine);

            // Generamos todos los pares únicos dentro de la reseña.
            // Ordenamos alfabéticamente cada par para que "a,b" y "b,a"
            // se cuenten como el mismo conjunto (los conjuntos no tienen orden).
            for (int i = 0; i < items.size(); i++) {
                for (int j = i + 1; j < items.size(); j++) {
                    String a = items.get(i);
                    String b = items.get(j);
                    String pairKey = (a.compareTo(b) < 0)
                            ? a + "," + b
                            : b + "," + a;
                    pairOut.set(pairKey);
                    context.write(pairOut, ONE);
                }
            }
        }
    }

    /**
     * Partitioner personalizado: distribuye los pares entre reducers
     * usando solo el PRIMER elemento del par como clave de particionado.
     * Esto agrupa en el mismo reducer todos los pares que comparten el
     * mismo primer elemento (ej. "accion,aventura" y "accion,rpg" van
     * al mismo reducer), lo cual ayuda a mantener el orden y facilita
     * un post-procesamiento posterior si se quisiera agrupar por item base.
     */
    public static class PairPartitioner extends Partitioner<Text, IntWritable> {
        @Override
        public int getPartition(Text key, IntWritable value, int numPartitions) {
            String pair = key.toString();
            String firstItem = pair.split(",")[0];
            return (firstItem.hashCode() & Integer.MAX_VALUE) % numPartitions;
        }
    }

    public static class Pass2Reducer extends Reducer<Text, IntWritable, Text, IntWritable> {
        private final IntWritable result = new IntWritable();

        @Override
        protected void reduce(Text key, Iterable<IntWritable> values, Context context)
                throws IOException, InterruptedException {
            int sum = 0;
            for (IntWritable v : values) {
                sum += v.get();
            }
            if (sum >= MIN_SUPPORT) {
                result.set(sum);
                context.write(key, result);
            }
        }
    }

    // =====================================================================
    // Orquestación de las dos pasadas (llamado desde la clase Main del grupo)
    // =====================================================================

    /**
     * Ejecuta el análisis completo de conjuntos frecuentes.
     *
     * @param inputPath  ruta HDFS del dataset ya preprocesado por DataPreprocessor
     * @param l1OutPath  ruta HDFS donde se guardará L1 (elementos frecuentes)
     * @param l2OutPath  ruta HDFS donde se guardará L2 (pares frecuentes)
     * @return true si ambas pasadas terminaron exitosamente
     */
    public static boolean run(String inputPath, String l1OutPath, String l2OutPath)
            throws Exception {

        return run(new Configuration(), inputPath, l1OutPath, l2OutPath);
    }

    public static boolean run(Configuration configuration, String inputPath,
            String l1OutPath, String l2OutPath) throws Exception {
        Configuration conf1 = new Configuration(configuration);

        // ---- PASADA 1 ----
        Job job1 = Job.getInstance(conf1, "FrequencyAnalyzer - Pasada 1 (L1)");
        job1.setJarByClass(FrequencyAnalyzer.class);
        job1.setMapperClass(Pass1Mapper.class);
        job1.setCombinerClass(SumCombiner.class);
        job1.setReducerClass(Pass1Reducer.class);
        job1.setNumReduceTasks(1);
        job1.setOutputKeyClass(Text.class);
        job1.setOutputValueClass(IntWritable.class);
        FileInputFormat.addInputPath(job1, new Path(inputPath));
        FileOutputFormat.setOutputPath(job1, new Path(l1OutPath));

        boolean pass1Success = job1.waitForCompletion(true);
        if (!pass1Success) {
            System.err.println("FrequencyAnalyzer: la Pasada 1 (L1) falló.");
            return false;
        }

        // ---- PASADA 2 ----
        Configuration conf2 = new Configuration(configuration);
        conf2.set("l1.output.path", l1OutPath);

        Job job2 = Job.getInstance(conf2, "FrequencyAnalyzer - Pasada 2 (L2)");
        job2.setJarByClass(FrequencyAnalyzer.class);
        job2.setMapperClass(Pass2Mapper.class);
        job2.setCombinerClass(SumCombiner.class);
        job2.setPartitionerClass(PairPartitioner.class);
        job2.setReducerClass(Pass2Reducer.class);
        job2.setOutputKeyClass(Text.class);
        job2.setOutputValueClass(IntWritable.class);
        job2.setNumReduceTasks(4); // ajustable según tamaño del dataset
        FileInputFormat.addInputPath(job2, new Path(inputPath));
        FileOutputFormat.setOutputPath(job2, new Path(l2OutPath));

        boolean pass2Success = job2.waitForCompletion(true);
        if (!pass2Success) {
            System.err.println("FrequencyAnalyzer: la Pasada 2 (L2) falló.");
            return false;
        }

        return true;
    }

    /**
     * Permite correr FrequencyAnalyzer de forma independiente para pruebas,
     * sin pasar por la clase Main del grupo.
     * Uso: hadoop jar proyecto.jar com.concu.proyecto.FrequencyAnalyzer <input> <l1_out> <l2_out>
     */
    public static void main(String[] args) throws Exception {
        if (args.length != 3) {
            System.err.println("Uso: com.concu.proyecto.FrequencyAnalyzer "
                    + "<texto-procesado> <l1_output> <l2_output>");
            System.exit(1);
        }
        boolean success = run(args[0], args[1], args[2]);
        System.exit(success ? 0 : 1);
    }
}
