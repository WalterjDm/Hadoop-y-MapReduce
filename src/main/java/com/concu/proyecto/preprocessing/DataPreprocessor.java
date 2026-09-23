package com.concu.proyecto.preprocessing;

import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVPrinter;
import org.apache.commons.csv.CSVRecord;

import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileContext;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Options;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.InputSplit;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.JobContext;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.RecordReader;
import org.apache.hadoop.mapreduce.TaskAttemptContext;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.FileSplit;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.PushbackReader;
import java.io.Reader;
import java.io.StringWriter;
import java.net.URI;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Iterator;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

public final class DataPreprocessor extends Configured implements Tool {

    private static final String STOPWORDS_ALIAS = "preprocessing-stopwords.txt";

    public static void main(String[] args) throws Exception {
        int exitCode = ToolRunner.run(new DataPreprocessor(), args);
        System.exit(exitCode);
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length == 3 && "split".equals(args[0])) {
            createSubsets(new Path(args[1]), new Path(args[2]));
            return 0;
        }

        if (args.length != 4 || !"preprocess".equals(args[0])) {
            System.err.println(
                    "Uso:\n"
                            + "  DataPreprocessor preprocess <entrada-csv> <salida> <stopwords>\n"
                            + "  DataPreprocessor split <processed-full> <directorio-destino>");
            return 2;
        }

        Path input = new Path(args[1]);
        Path output = new Path(args[2]);
        Path stopwords = new Path(args[3]);
        FileSystem stopwordsFs = stopwords.getFileSystem(getConf());

        if (!stopwordsFs.getFileStatus(stopwords).isFile()) {
            throw new IOException("La ruta de stopwords debe apuntar a un archivo");
        }
        try (Reader reader = utf8Reader(stopwordsFs.open(stopwords))) {
            ReviewTextProcessor.loadStopwords(reader);
        }

        Job job = Job.getInstance(getConf(), "Steam reviews preprocessing");
        job.setJarByClass(DataPreprocessor.class);
        job.setMapperClass(PreprocessingMapper.class);
        job.setInputFormatClass(CsvInputFormat.class);
        job.setOutputFormatClass(TextOutputFormat.class);
        job.setMapOutputKeyClass(NullWritable.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(NullWritable.class);
        job.setOutputValueClass(Text.class);
        job.setNumReduceTasks(0);
        FileInputFormat.addInputPath(job, input);
        FileOutputFormat.setOutputPath(job, output);
        FileOutputFormat.setCompressOutput(job, false);

        URI qualified = stopwordsFs.makeQualified(stopwords).toUri();
        if (qualified.getFragment() != null) {
            throw new IllegalArgumentException(
                    "La ruta de stopwords no debe incluir un fragmento URI");
        }
        job.addCacheFile(new URI(
                qualified.getScheme(), qualified.getAuthority(), qualified.getPath(),
                qualified.getQuery(), STOPWORDS_ALIAS));

        return job.waitForCompletion(true) ? 0 : 1;
    }

    /**
     * Deriva prefijos de 1 M y 5 M sin repetir la limpieza.
     * Publica ambos directorios juntos tras cerrar sus archivos correctamente.
     */
    private void createSubsets(Path source, Path destination) throws IOException {
        final long firstLimit = 1_000_000L;
        final long secondLimit = 5_000_000L;
        FileSystem sourceFs = source.getFileSystem(getConf());
        FileSystem destinationFs = destination.getFileSystem(getConf());
        source = sourceFs.makeQualified(source);
        destination = destinationFs.makeQualified(destination);

        if (!sourceFs.getFileStatus(source).isDirectory()) {
            throw new IOException("La entrada debe ser el directorio processed-full");
        }
        Path success = new Path(source, "_SUCCESS");
        if (!sourceFs.exists(success) || !sourceFs.getFileStatus(success).isFile()) {
            throw new IOException("La entrada no tiene un archivo _SUCCESS: " + source);
        }
        if (destinationFs.exists(destination)) {
            throw new IOException("El destino ya existe; no se sobrescribirá: " + destination);
        }

        FileStatus[] parts = sourceFs.listStatus(
                source, path -> path.getName().startsWith("part-"));
        if (parts.length == 0) {
            throw new IOException("No se encontraron archivos part-* en " + source);
        }
        Arrays.sort(parts, Comparator.comparing(status -> status.getPath().getName()));
        for (FileStatus part : parts) {
            if (!part.isFile()) {
                throw new IOException("Se esperaba un archivo de datos: " + part.getPath());
            }
        }

        Path parent = destination.getParent();
        if (parent == null || destination.getName().isEmpty()) {
            throw new IOException("Destino inválido: " + destination);
        }
        if (!destinationFs.mkdirs(parent)) {
            throw new IOException("No se pudo preparar el directorio padre: " + parent);
        }
        Path staging = new Path(parent,
                "." + destination.getName() + "-incomplete-" + UUID.randomUUID());
        Path firstDirectory = new Path(staging, "processed-1m");
        Path secondDirectory = new Path(staging, "processed-5m");

        try {
            if (!destinationFs.mkdirs(firstDirectory) || !destinationFs.mkdirs(secondDirectory)) {
                throw new IOException("No se pudieron crear los directorios temporales");
            }
            long count = 0;
            try (BufferedWriter firstWriter = outputWriter(destinationFs,
                        new Path(firstDirectory, "part-m-00000"));
                    BufferedWriter secondWriter = outputWriter(destinationFs,
                        new Path(secondDirectory, "part-m-00000"))) {
                for (FileStatus part : parts) {
                    if (count >= secondLimit) {
                        break;
                    }
                    try (BufferedReader reader = new BufferedReader(
                            utf8Reader(sourceFs.open(part.getPath())))) {
                        while (count < secondLimit) {
                            String review = reader.readLine();
                            if (review == null) {
                                break;
                            }
                            if (review.isBlank()) {
                                throw new IOException(
                                        "Línea vacía en el dataset procesado: " + part.getPath());
                            }
                            if (count < firstLimit) {
                                firstWriter.write(review);
                                firstWriter.write('\n');
                            }
                            secondWriter.write(review);
                            secondWriter.write('\n');
                            count++;
                        }
                    }
                }
                if (count < secondLimit) {
                    throw new IOException("Reseñas insuficientes: se encontraron " + count
                            + " y se necesitan " + secondLimit);
                }
            }
            createSuccessMarker(destinationFs, firstDirectory);
            createSuccessMarker(destinationFs, secondDirectory);

            // Publicación atómica en HDFS; nunca sobrescribe un destino existente.
            FileContext context = FileContext.getFileContext(destinationFs.getUri(), getConf());
            context.rename(staging, destination, Options.Rename.NONE);
            System.out.println("Subconjunto creado: " + new Path(destination, "processed-1m")
                    + " — " + firstLimit + " reseñas");
            System.out.println("Subconjunto creado: " + new Path(destination, "processed-5m")
                    + " — " + secondLimit + " reseñas");
        } catch (IOException | RuntimeException failure) {
            // Conserva el temporal para inspección; no publica resultados incompletos.
            System.err.println("No se completó la publicación de los subconjuntos.");
            System.err.println("Si quedó un directorio temporal, su ruta es: " + staging);
            throw failure;
        }
    }

    private static BufferedWriter outputWriter(FileSystem fs, Path file) throws IOException {
        return new BufferedWriter(new OutputStreamWriter(
                fs.create(file, false), StandardCharsets.UTF_8));
    }

    private static void createSuccessMarker(FileSystem fs, Path directory) throws IOException {
        try (java.io.OutputStream marker = fs.create(new Path(directory, "_SUCCESS"), false)) {
            // Marcador vacío, creado después del cierre de los archivos de datos.
        }
    }

    /**
     * Reader UTF-8 estricto: no sustituye silenciosamente bytes inválidos.
     */

    private static Reader utf8Reader(java.io.InputStream input) {
        return new InputStreamReader(
                input,
                StandardCharsets.UTF_8.newDecoder()
                        .onMalformedInput(CodingErrorAction.REPORT)
                        .onUnmappableCharacter(CodingErrorAction.REPORT));
    }

    /**
     * Integra Hadoop con el procesador independiente.
     */
    public static final class PreprocessingMapper
            extends Mapper<LongWritable, Text, NullWritable, Text> {

        private ReviewTextProcessor processor;
        private final Text output = new Text();

        @Override
        protected void setup(Context context) throws IOException {
            java.nio.file.Path localStopwords = java.nio.file.Path.of(STOPWORDS_ALIAS);

            Set<String> stopwords;

            try (Reader reader = utf8Reader(
                    Files.newInputStream(localStopwords))) {
                stopwords = ReviewTextProcessor.loadStopwords(reader);
            }

            processor = new ReviewTextProcessor(stopwords);
        }

        @Override
        protected void map(
                LongWritable key,
                Text value,
                Context context) throws IOException, InterruptedException {

            Optional<String> result = processor.process(value.toString());

            if (result.isPresent()) {
                output.set(result.get());
                context.write(NullWritable.get(), output);
            }
        }
    }

    /**
     * Un archivo CSV corresponde a una tarea.
     * No se divide por bytes porque puede contener reseñas multilínea.
     */
    public static final class CsvInputFormat
            extends FileInputFormat<LongWritable, Text> {

        @Override
        protected boolean isSplitable(JobContext context, Path filename) {
            return false;
        }

        @Override
        public RecordReader<LongWritable, Text> createRecordReader(
                InputSplit split,
                TaskAttemptContext context) {
            return new CsvRecordReader();
        }
    }

    /**
     * Lee registros CSV completos de forma progresiva.
     * No carga el archivo completo en memoria.
     */
    public static final class CsvRecordReader
            extends RecordReader<LongWritable, Text> {

        private final LongWritable key = new LongWritable();
        private final Text value = new Text();

        private FSDataInputStream input;
        private Reader reader;
        private CSVParser parser;
        private Iterator<CSVRecord> records;

        private Path path;
        private long length;
        private long recordNumber;
        private boolean finished;

        @Override
        public void initialize(
                InputSplit genericSplit,
                TaskAttemptContext context) throws IOException {

            FileSplit split = (FileSplit) genericSplit;

            path = split.getPath();
            length = split.getLength();
            recordNumber = 0;
            finished = false;

            if (split.getStart() != 0) {
                throw new IOException(
                        "El lector CSV requiere un archivo no dividido");
            }

            if (!path.getName().toLowerCase(Locale.ROOT).endsWith(".csv")) {
                throw new IOException(
                        "Se requiere un archivo .csv descomprimido: " + path);
            }

            try {
                FileSystem fs = path.getFileSystem(context.getConfiguration());
                input = fs.open(path);

                /*
                 * Acepta un BOM UTF-8 opcional al comienzo del archivo.
                 * El CSV real no necesita que agreguemos uno.
                 */
                PushbackReader bomReader = new PushbackReader(
                        new BufferedReader(utf8Reader(input)), 1);
                reader = bomReader;

                int first = bomReader.read();

                if (first != -1 && first != '\uFEFF') {
                    bomReader.unread(first);
                }

                /*
                 * El encabezado se lee como primer registro y se valida
                 * explícitamente, incluyendo la primera columna sin nombre.
                 */
                CSVFormat format = CSVFormat.RFC4180.builder()
                        .setIgnoreEmptyLines(false)
                        .build();

                parser = new CSVParser(reader, format);
                records = parser.iterator();

                if (!records.hasNext()) {
                    throw new IOException("CSV vacío: " + path);
                }

                CSVRecord header = records.next();
                validateHeader(header);

            } catch (IOException | RuntimeException failure) {
                try {
                    close();
                } catch (IOException closingFailure) {
                    failure.addSuppressed(closingFailure);
                }

                throw new IOException(
                        "No se pudo inicializar el CSV " + path,
                        failure);
            }
        }

        private void validateHeader(CSVRecord header) throws IOException {
            if (header.size() != ReviewTextProcessor.COLUMNS.size()) {
                throw new IOException(
                        "Cantidad de columnas inesperada en " + path
                                + ": " + header.size());
            }

            for (int i = 0; i < header.size(); i++) {
                String expected = ReviewTextProcessor.COLUMNS.get(i);

                if (!expected.equals(header.get(i))) {
                    throw new IOException(
                            "Encabezado incompatible en la columna " + i
                                    + " de " + path
                                    + ". Esperado: '" + expected
                                    + "', recibido: '" + header.get(i) + "'");
                }
            }
        }

        @Override
        public boolean nextKeyValue() throws IOException {
            try {
                if (!records.hasNext()) {
                    finished = true;
                    return false;
                }

                CSVRecord record = records.next();
                recordNumber++;

                /*
                 * Serializa solo el registro actual como CSV válido.
                 * Así conserva comas, comillas y saltos internos para
                 * ReviewTextProcessor.process(String).
                 */
                StringWriter serialized = new StringWriter();

                try (CSVPrinter printer = new CSVPrinter(
                        serialized, CSVFormat.RFC4180)) {
                    printer.printRecord(record);
                }

                key.set(recordNumber);
                value.set(serialized.toString());

                return true;

            } catch (IOException | RuntimeException failure) {
                throw new IOException(
                        "Error al leer el registro posterior al "
                                + recordNumber + " en " + path,
                        failure);
            }
        }

        @Override
        public LongWritable getCurrentKey() {
            return key;
        }

        @Override
        public Text getCurrentValue() {
            return value;
        }

        @Override
        public float getProgress() throws IOException {
            if (finished) {
                return 1.0f;
            }

            if (input == null || length == 0) {
                return 0.0f;
            }

            /*
             * Es aproximado por el buffering del lector.
             * Solo informa progreso; no controla la lectura.
             */
            return Math.min(
                    0.99f,
                    (float) ((double) input.getPos() / length));
        }

        @Override
        public void close() throws IOException {
            if (parser != null) {
                parser.close();
            } else if (reader != null) {
                reader.close();
            } else if (input != null) {
                input.close();
            }
        }
    }
}
