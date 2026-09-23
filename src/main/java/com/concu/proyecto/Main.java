package com.concu.proyecto;

import com.concu.proyecto.preprocessing.DataPreprocessor;
import com.concu.proyecto.preprocessing.ReviewTextProcessor;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.FileContext;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Options;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Collections;
import java.util.Set;
import java.util.TreeSet;
import java.util.List;
import java.util.PriorityQueue;
import java.util.Properties;
import java.util.UUID;
import java.util.HashSet;
import java.util.Locale;
import java.text.Normalizer;

public final class Main extends Configured implements Tool {
    private Set<String> individualStopwords = Collections.emptySet();

    private Set<String> excludedWordCountPairs = Collections.emptySet();

    private void loadIndividualStopwords() throws IOException {
        String location = getConf().getTrimmed("analysis.individual.stopwords");
        if (location == null || location.isEmpty()) {
            throw new IOException("Indique -Danalysis.individual.stopwords=<ruta del segundo txt>");
        }
        Path path = new Path(location);
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(
                path.getFileSystem(getConf()).open(path), StandardCharsets.UTF_8.newDecoder()
                        .onMalformedInput(CodingErrorAction.REPORT)
                        .onUnmappableCharacter(CodingErrorAction.REPORT)))) {
            Set<String> words = new HashSet<>();
            Set<String> pairs = new HashSet<>();
            String section = "palabras";
            String line;
            int number = 0;
            while ((line = reader.readLine()) != null) {
                number++;
                if (number == 1 && line.startsWith("\uFEFF")) {
                    line = line.substring(1);
                }
                line = Normalizer.normalize(line, Normalizer.Form.NFKC)
                        .strip().toLowerCase(Locale.ROOT);
                if (line.isEmpty()) {
                    continue;
                }
                if (line.equals("[palabras]") || line.equals("[pares-wordcount]")) {
                    section = line.substring(1, line.length() - 1);
                    continue;
                }
                if (section.equals("palabras")) {
                    words.addAll(ReviewTextProcessor.loadStopwords(new java.io.StringReader(line)));
                } else {
                    String[] tokens = line.split("\\s+");
                    if (tokens.length != 2 || !tokens[0].matches("\\p{L}[\\p{L}\\p{M}]*")
                            || !tokens[1].matches("\\p{L}[\\p{L}\\p{M}]*")) {
                        throw new IOException("Par inválido en línea " + number
                                + ": se esperan dos palabras separadas por espacios");
                    }
                    pairs.add(tokens[0] + " " + tokens[1]);
                }
            }
            if (words.isEmpty()) {
                throw new IOException("La sección de palabras está vacía");
            }
            individualStopwords = Set.copyOf(words);
            excludedWordCountPairs = Set.copyOf(pairs);
        }
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Main(), args));
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length == 1 && "--help".equals(args[0])) {
            usage();
            return 0;
        }
        if (args.length == 3 && ("top".equals(args[0]) || "top-individual".equals(args[0])
                || "top-pairs".equals(args[0]))) {
            boolean individual = "top-individual".equals(args[0]);
            boolean pairs = "top-pairs".equals(args[0]);
            if (individual || pairs) {
                loadIndividualStopwords();
            }
            writeRankings(new Path(args[1]), new Path(args[2]), individual, pairs);
            return 0;
        }
        boolean pipeline = args.length == 4
                && ("pipeline".equals(args[0]) || "pipeline-wordcount".equals(args[0]));
        boolean analyze = args.length == 3
                && ("analyze".equals(args[0]) || "wordcount".equals(args[0]));
        // Compatibilidad con Main <texto-procesado> <salida-base>.
        boolean legacy = args.length == 2 && !Arrays.asList(
                "pipeline", "pipeline-wordcount", "analyze", "wordcount", "top", "top-individual", "top-pairs").contains(args[0]);
        if (!pipeline && !analyze && !legacy) {
            usage();
            return 2;
        }
        loadIndividualStopwords();
        boolean withFrequency = legacy || "pipeline".equals(args[0]) || "analyze".equals(args[0]);
        Path input = new Path(args[legacy ? 0 : 1]);
        Path base = new Path(args[legacy ? 1 : pipeline ? 3 : 2]);
        FileSystem fs = base.getFileSystem(getConf());
        base = fs.makeQualified(base);
        requireAbsent(fs, base);
        FileSystem inputFs = input.getFileSystem(getConf());
        if (!inputFs.exists(input)) {
            throw new IOException("No existe la entrada: " + input);
        }
        input = inputFs.makeQualified(input);

        Properties manifest = new Properties();
        manifest.setProperty("individual.stopwords.source", getConf().getTrimmed("analysis.individual.stopwords"));
        manifest.setProperty("individual.stopwords", String.join(",", new TreeSet<>(individualStopwords)));
        manifest.setProperty("wordcount.excluded.pairs", String.join(";", new TreeSet<>(excludedWordCountPairs)));
        manifest.setProperty("mode", legacy ? "analyze" : args[0]);
        manifest.setProperty("input", input.toString());
        manifest.setProperty("started.utc", java.time.Instant.now().toString());
        manifest.setProperty("minimum.support", Integer.toString(FrequencyAnalyzer.MIN_SUPPORT));
        if (pipeline) {
            Path stopwords = new Path(args[2]);
            FileSystem stopFs = stopwords.getFileSystem(getConf());
            if (!stopFs.getFileStatus(stopwords).isFile()) {
                throw new IOException("Stopwords debe ser un archivo: " + stopwords);
            }
            if (!fs.mkdirs(base)) {
                throw new IOException("No se pudo crear la salida: " + base);
            }
            Path snapshot = new Path(base, "stopwords.txt");
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            try (InputStream in = stopFs.open(stopwords); OutputStream out = fs.create(snapshot, false)) {
                byte[] bytes = new byte[8192];
                int count;
                while ((count = in.read(bytes)) != -1) {
                    digest.update(bytes, 0, count);
                    out.write(bytes, 0, count);
                }
            }
            StringBuilder hash = new StringBuilder();
            for (byte b : digest.digest()) {
                hash.append(String.format("%02x", b & 0xff));
            }
            manifest.setProperty("stopwords.sha256", hash.toString());
            manifest.setProperty("stopwords.source", stopFs.makeQualified(stopwords).toString());
            storeProperties(fs, new Path(base, "run.properties"), manifest);
            Path processed = new Path(base, "processed-full");
            int code = ToolRunner.run(getConf(), new DataPreprocessor(), new String[] {
                    "preprocess", input.toString(), processed.toString(), snapshot.toString()
            });
            if (code != 0) {
                return code;
            }
            input = processed;
        } else {
            if (!fs.mkdirs(base)) {
                throw new IOException("No se pudo crear la salida: " + base);
            }
            storeProperties(fs, new Path(base, "run.properties"), manifest);
        }

        String words = new Path(base, "words").toString();
        String pairs = new Path(base, "pairs").toString();
        if (WordCount.run(getConf(), input.toString(), words, "word") != 0) {
            return 1;
        }
        writeRankings(new Path(words), new Path(base, "rankings/words"), true, false);
        if (WordCount.run(getConf(), input.toString(), pairs, "pair") != 0) {
            return 1;
        }
        writeRankings(new Path(pairs), new Path(base, "rankings/pairs"), false, true);
        if (withFrequency) {
            Path l1 = new Path(base, "l1");
            Path l2 = new Path(base, "l2");
            if (!FrequencyAnalyzer.run(getConf(), input.toString(), l1.toString(), l2.toString())) {
                return 1;
            }
            writeRankings(l1, new Path(base, "rankings/l1"), true, false);
            writeRankings(l2, new Path(base, "rankings/l2"), false, false);
        }
        try (OutputStream marker = fs.create(new Path(base, "_SUCCESS"), false)) {
            // Solo marca éxito cuando finalizaron todos los jobs solicitados y sus
            // rankings.
        }
        System.out.println("Ejecucion completada: " + base);
        return 0;
    }

    private static void usage() {
        System.out.println("Uso: hadoop jar target/steam-reviews-1.0-SNAPSHOT.jar "
                + "com.concu.proyecto.Main [opciones Hadoop] <modo> ...\n"
                + "  pipeline <csv> <stopwords> <salida-nueva>\n"
                + "  pipeline-wordcount <csv> <stopwords> <salida-nueva>\n"
                + "  analyze <texto-procesado> <salida-nueva>\n"
                + "  wordcount <texto-procesado> <salida-nueva>\n"
                + "  top <salida-de-un-job> <directorio-ranking-nuevo>\n"
                + "  top-individual <salida-words-o-l1> <directorio-ranking-nuevo>\n"
                + "  top-pairs <salida-pairs-de-WordCount> <directorio-ranking-nuevo>\n"
                + "Excepto top, indique -Danalysis.individual.stopwords=<archivo UTF-8> antes del modo.\n"
                + "La lista admite [palabras] y [pares-wordcount]; top no aplica filtros.\n"
                + "pipeline/analyze incluyen FrequencyAnalyzer; los otros modos de análisis solo WordCount.\n"
                + "Todos los análisis generan Top 10 y Top 20 globales.");
    }

    /**
     * Una entrada por clave: las salidas deben pertenecer a un solo job con
     * reducers.
     */
    private void writeRankings(Path source, Path destination, boolean individual, boolean pairs) throws IOException {
        FileSystem sourceFs = source.getFileSystem(getConf());
        FileSystem destFs = destination.getFileSystem(getConf());
        source = sourceFs.makeQualified(source);
        destination = destFs.makeQualified(destination);
        if (!sourceFs.getFileStatus(source).isDirectory()
                || !sourceFs.exists(new Path(source, "_SUCCESS"))) {
            throw new IOException("El job de origen no está completo: " + source);
        }
        requireAbsent(destFs, destination);
        FileStatus[] parts = sourceFs.listStatus(source,
                path -> path.getName().startsWith("part-r-"));
        if (parts.length == 0) {
            throw new IOException("No hay archivos part-r-* en " + source);
        }
        Comparator<RankEntry> bestFirst = Comparator.comparingLong((RankEntry e) -> e.count)
                .reversed().thenComparing(e -> e.key);
        // La raíz es el peor de los 20 conservados. Memoria acotada a 20 entradas.
        PriorityQueue<RankEntry> top = new PriorityQueue<>(20, bestFirst.reversed());
        long total = 0;
        long excluded = 0;
        for (FileStatus part : parts) {
            if (!part.isFile()) {
                throw new IOException("Parte inválida: " + part.getPath());
            }
            try (BufferedReader reader = new BufferedReader(new InputStreamReader(
                    sourceFs.open(part.getPath()), StandardCharsets.UTF_8.newDecoder()
                            .onMalformedInput(CodingErrorAction.REPORT)
                            .onUnmappableCharacter(CodingErrorAction.REPORT)))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    int separator = line.lastIndexOf('\t');
                    if (separator <= 0) {
                        throw new IOException("Se esperaba clave TAB conteo en " + part.getPath());
                    }
                    long count;
                    try {
                        count = Long.parseLong(line.substring(separator + 1));
                    } catch (NumberFormatException e) {
                        throw new IOException("Conteo inválido en " + part.getPath(), e);
                    }
                    if (count < 0) {
                        throw new IOException("Conteo negativo en " + part.getPath());
                    }
                    total++;
                    String key = line.substring(0, separator);
                    if ((individual && individualStopwords.contains(key))
                            || (pairs && excludedWordCountPairs.contains(key))) {
                        excluded++;
                        continue;
                    }
                    top.add(new RankEntry(key, count));
                    if (top.size() > 20) {
                        top.poll();
                    }
                }
            }
        }
        List<RankEntry> ranked = new ArrayList<>(top);
        ranked.sort(bestFirst);
        Path parent = destination.getParent();
        if (parent == null || !destFs.mkdirs(parent)) {
            throw new IOException("No se pudo preparar el destino: " + destination);
        }
        Path staging = new Path(parent, "." + destination.getName() + "-incomplete-" + UUID.randomUUID());
        if (!destFs.mkdirs(staging)) {
            throw new IOException("No se pudo crear: " + staging);
        }
        try {
            for (int limit : new int[] { 10, 20 }) {
                try (BufferedWriter writer = new BufferedWriter(new OutputStreamWriter(
                        destFs.create(new Path(staging, "top" + limit + ".tsv"), false),
                        StandardCharsets.UTF_8))) {
                    for (int i = 0; i < Math.min(limit, ranked.size()); i++) {
                        RankEntry entry = ranked.get(i);
                        writer.write(entry.key + "\t" + entry.count + "\n");
                    }
                }
            }
            Properties summary = new Properties();
            summary.setProperty("input", source.toString());
            summary.setProperty("part.files", Integer.toString(parts.length));
            summary.setProperty("total.keys", Long.toString(total));
            summary.setProperty("excluded.keys", Long.toString(excluded));
            summary.setProperty("eligible.keys", Long.toString(total - excluded));
            summary.setProperty("wordcount.pairs.filter", Boolean.toString(pairs));
            if (pairs) {
                summary.setProperty("wordcount.pairs.source", getConf().getTrimmed("analysis.individual.stopwords"));
                summary.setProperty("wordcount.excluded.pairs", String.join(";", new TreeSet<>(excludedWordCountPairs)));
            }
            summary.setProperty("individual.filter", Boolean.toString(individual));
            if (individual) {
                summary.setProperty("individual.stopwords.source",
                        getConf().getTrimmed("analysis.individual.stopwords"));
                // Lista efectiva de esta ejecución, incluso si luego se edita el archivo
                // externo.
                summary.setProperty("individual.stopwords",
                        String.join(",", new TreeSet<>(individualStopwords)));
            }
            summary.setProperty("ordering", "count descending; key ascending for ties");
            storeProperties(destFs, new Path(staging, "summary.properties"), summary);
            try (OutputStream marker = destFs.create(new Path(staging, "_SUCCESS"), false)) {
                // Marcador de publicación del ranking completo.
            }
            FileContext.getFileContext(destFs.getUri(), getConf())
                    .rename(staging, destination, Options.Rename.NONE);
        } catch (IOException | RuntimeException failure) {
            System.err.println("Ranking no publicado; temporal para inspeccion: " + staging);
            throw failure;
        }
        System.out.println("Top 10/20 globales: " + destination + " (" + parts.length
                + " particiones, " + total + " claves)");
    }

    private static void requireAbsent(FileSystem fs, Path path) throws IOException {
        if (fs.exists(path)) {
            throw new IOException("La salida ya existe; use una ruta nueva: " + path);
        }
    }

    private static void storeProperties(FileSystem fs, Path path, Properties properties) throws IOException {
        try (BufferedWriter writer = new BufferedWriter(new OutputStreamWriter(
                fs.create(path, false), StandardCharsets.UTF_8))) {
            properties.store(writer, "Steam reviews: provenance");
        }
    }

    private static final class RankEntry {
        private final String key;
        private final long count;

        private RankEntry(String key, long count) {
            this.key = key;
            this.count = count;
        }
    }
}
