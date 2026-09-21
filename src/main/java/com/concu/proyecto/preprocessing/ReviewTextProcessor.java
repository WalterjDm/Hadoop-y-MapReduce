package com.concu.proyecto.preprocessing;

import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.Reader;
import java.text.Normalizer;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.StringJoiner;
import java.util.regex.Pattern;

public final class ReviewTextProcessor {

        /*
         * Formato del dataset
         */
        public static final List<String> COLUMNS = List.of(
                        "",
                        "app_id",
                        "app_name",
                        "review_id",
                        "language",
                        "review",
                        "timestamp_created",
                        "timestamp_updated",
                        "recommended",
                        "votes_helpful",
                        "votes_funny",
                        "weighted_vote_score",
                        "comment_count",
                        "steam_purchase",
                        "received_for_free",
                        "written_during_early_access",
                        "author.steamid",
                        "author.num_games_owned",
                        "author.num_reviews",
                        "author.playtime_forever",
                        "author.playtime_last_two_weeks",
                        "author.playtime_at_review",
                        "author.last_played");

        private static final CSVFormat RECORD_FORMAT = CSVFormat.RFC4180.builder()
                        .setHeader(COLUMNS.toArray(new String[0]))
                        .setAllowMissingColumnNames(true)
                        .setSkipHeaderRecord(false)
                        .setIgnoreEmptyLines(false)
                        .build();

        private static final Pattern STEAM_TAG = Pattern.compile(
                        "\\[(?:/?(?:b|i|u|strike|h[1-6]|url|quote|spoiler|list|olist|"
                                        + "img|code|table|tr|th|td|hr)"
                                        + "(?:=[^\\]\\r\\n]*)?|\\*)\\]",
                        Pattern.CASE_INSENSITIVE);

        private static final Pattern URL = Pattern.compile(
                        "\\b(?:https?://|www\\.)[^\\s\\[\\]<>\"']+",
                        Pattern.CASE_INSENSITIVE | Pattern.UNICODE_CHARACTER_CLASS);

        private static final Pattern WHITESPACE = Pattern.compile(
                        "\\s+",
                        Pattern.UNICODE_CHARACTER_CLASS);

        private static final Pattern NON_LETTERS = Pattern.compile(
                        "[^\\p{L}\\p{M}]+");

        private static final Pattern WORD = Pattern.compile(
                        "\\p{L}[\\p{L}\\p{M}]*");

        private static final Pattern STOPWORD = Pattern.compile(
                        "\\p{L}+(?:'\\p{L}+)*");

        private static final Pattern CANNOT = Pattern.compile("\\bcannot\\b");
        private static final Pattern CANT = Pattern.compile("\\bcan't\\b");
        private static final Pattern WONT = Pattern.compile("\\bwon't\\b");
        private static final Pattern SHANT = Pattern.compile("\\bshan't\\b");
        private static final Pattern NEGATIVE = Pattern.compile(
                        "\\b([a-z]+)n't\\b");
        private static final Pattern AM = Pattern.compile("\\bi'm\\b");
        private static final Pattern ARE = Pattern.compile(
                        "\\b([a-z]+)'re\\b");
        private static final Pattern HAVE = Pattern.compile(
                        "\\b([a-z]+)'ve\\b");
        private static final Pattern WILL = Pattern.compile(
                        "\\b([a-z]+)'ll\\b");
        private static final Pattern AMBIGUOUS_SUFFIX = Pattern.compile(
                        "(?<=\\p{L})'(?:s|d)\\b");

        private final Set<String> stopwords;

        public ReviewTextProcessor(Set<String> stopwords) {
                Objects.requireNonNull(stopwords, "stopwords");

                if (stopwords.isEmpty()) {
                        throw new IllegalArgumentException(
                                        "El conjunto de stopwords no puede estar vacío");
                }

                this.stopwords = Set.copyOf(stopwords);
        }

        /**
         * Lee una lista externa
         */
        public static Set<String> loadStopwords(Reader source)
                        throws IOException {

                Objects.requireNonNull(source, "source");

                BufferedReader reader = source instanceof BufferedReader
                                ? (BufferedReader) source
                                : new BufferedReader(source);

                Set<String> words = new HashSet<>();
                String line;
                int lineNumber = 0;

                while ((line = reader.readLine()) != null) {
                        lineNumber++;

                        if (lineNumber == 1 && line.startsWith("\uFEFF")) {
                                line = line.substring(1);
                        }

                        String word = normalizeApostrophes(
                                        Normalizer.normalize(line, Normalizer.Form.NFKC)).strip()
                                        .toLowerCase(Locale.ROOT);

                        if (word.isEmpty()) {
                                continue;
                        }

                        if (!STOPWORD.matcher(word).matches()) {
                                throw new IOException(
                                                "Stopword inválida en la línea " + lineNumber
                                                                + ": se espera una palabra por línea");
                        }

                        words.add(word);
                }

                if (words.isEmpty()) {
                        throw new IOException("El archivo de stopwords está vacío");
                }

                return Set.copyOf(words);
        }

        /**
         * Procesa exactamente un registro y devuelve ausencia para
         * registros incompletos, vacíos o no ingleses.
         */
        public Optional<String> process(String csvRecord) throws IOException {
                if (csvRecord == null || csvRecord.isBlank()) {
                        return Optional.empty();
                }

                try (CSVParser parser = CSVParser.parse(csvRecord, RECORD_FORMAT)) {
                        List<CSVRecord> records = parser.getRecords();

                        if (records.size() != 1) {
                                throw new IOException(
                                                "Se esperaba exactamente un registro CSV completo");
                        }

                        CSVRecord record = records.get(0);

                        if (record.size() != COLUMNS.size()) {
                                return Optional.empty();
                        }

                        String review = record.get("review");

                        if (review == null || review.isBlank()) {
                                return Optional.empty();
                        }

                        String text = Normalizer.normalize(
                                        review, Normalizer.Form.NFKC);

                        String language = record.get("language").strip();

                        if (!"english".equalsIgnoreCase(language)) {
                                return Optional.empty();
                        }

                        /*
                         * Eliminar URLs
                         */
                        text = STEAM_TAG.matcher(text).replaceAll(" ");
                        text = URL.matcher(text).replaceAll(" ");
                        text = WHITESPACE.matcher(text).replaceAll(" ").strip();

                        text = normalizeApostrophes(text)
                                        .toLowerCase(Locale.ROOT);

                        text = expandContractions(text);
                        text = NON_LETTERS.matcher(text).replaceAll(" ").strip();

                        if (text.isEmpty()) {
                                return Optional.empty();
                        }

                        StringJoiner result = new StringJoiner(" ");

                        for (String token : text.split(" +")) {
                                if (WORD.matcher(token).matches()
                                                && !stopwords.contains(token)) {
                                        result.add(token);
                                }
                        }

                        String cleaned = result.toString();

                        return cleaned.isEmpty()
                                        ? Optional.empty()
                                        : Optional.of(cleaned);
                }
        }

        private static String normalizeApostrophes(String text) {
                return text.replace('\u2019', '\'')
                                .replace('\u2018', '\'')
                                .replace('\u02BC', '\'');
        }

        private static String expandContractions(String text) {
                text = CANNOT.matcher(text).replaceAll("can not");
                text = CANT.matcher(text).replaceAll("can not");
                text = WONT.matcher(text).replaceAll("will not");
                text = SHANT.matcher(text).replaceAll("shall not");
                text = NEGATIVE.matcher(text).replaceAll("$1 not");

                text = AM.matcher(text).replaceAll("i am");
                text = ARE.matcher(text).replaceAll("$1 are");
                text = HAVE.matcher(text).replaceAll("$1 have");
                text = WILL.matcher(text).replaceAll("$1 will");

                return AMBIGUOUS_SUFFIX.matcher(text).replaceAll("");
        }
}