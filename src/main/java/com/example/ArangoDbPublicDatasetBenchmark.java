package com.example;

import java.io.BufferedReader;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.Set;

public class ArangoDbPublicDatasetBenchmark {
    private static final int MAX_RELATIONSHIPS = 100_000;
    private static final int WARMUP_ITERATIONS = 20;
    private static final int MEASURED_ITERATIONS = 100;

    private static final Path DATASET =
            Path.of("data", "soc-pokec-relationships.txt");

    private static final String CURSOR_URL =
            "http://localhost:8529/_db/pokec/_api/cursor";

    private static final String AUTH =
            "Basic " + Base64.getEncoder().encodeToString(
                    "root:test123".getBytes(StandardCharsets.UTF_8));

    private static final HttpClient CLIENT =
            HttpClient.newHttpClient();

    private static final Random RANDOM =
            new Random(12345);

    private record BenchmarkResult(
            String workload,
            double p50,
            double p95,
            double min,
            double max) {}

    @FunctionalInterface
    private interface Operation {
        void run() throws IOException, InterruptedException;
    }

    public static void main(String[] args) throws Exception {
        List<Long> nodeIds = loadNodeIds();

        if (nodeIds.isEmpty()) {
            throw new IllegalStateException(
                    "No node IDs found in the selected dataset");
        }

        System.out.println(
                "Benchmark nodes available: " + nodeIds.size());

        executeAql("RETURN 1", Map.of());

        runWarmup(nodeIds);
        System.out.println("Warm-up completed");

        List<BenchmarkResult> results = new ArrayList<>();

        results.add(benchmark(
                "point_lookup",
                () -> pointLookup(randomNodeId(nodeIds))));

        results.add(benchmark(
                "one_hop_traversal",
                () -> traversal(randomNodeId(nodeIds), 1)));

        results.add(benchmark(
                "two_hop_traversal",
                () -> traversal(randomNodeId(nodeIds), 2)));

        results.add(benchmark(
                "three_hop_traversal",
                () -> traversal(randomNodeId(nodeIds), 3)));

        results.add(benchmark(
                "aggregation",
                ArangoDbPublicDatasetBenchmark::aggregation));

        writeResults(results);
    }

    private static List<Long> loadNodeIds()
            throws IOException {
        Set<Long> ids = new LinkedHashSet<>();
        int relationshipCount = 0;

        try (BufferedReader reader =
                     Files.newBufferedReader(DATASET)) {
            String line;

            while ((line = reader.readLine()) != null
                    && relationshipCount < MAX_RELATIONSHIPS) {
                line = line.trim();

                if (line.isEmpty() || line.startsWith("#")) {
                    continue;
                }

                String[] parts = line.split("\\s+");

                if (parts.length >= 2) {
                    ids.add(Long.parseLong(parts[0]));
                    ids.add(Long.parseLong(parts[1]));
                    relationshipCount++;
                }
            }
        }

        return new ArrayList<>(ids);
    }

    private static void runWarmup(
            List<Long> nodeIds)
            throws IOException, InterruptedException {
        for (int i = 0; i < WARMUP_ITERATIONS; i++) {
            long id = randomNodeId(nodeIds);

            pointLookup(id);
            traversal(id, 1);
            traversal(id, 2);
            traversal(id, 3);
            aggregation();
        }
    }

    private static long randomNodeId(List<Long> nodeIds) {
        return nodeIds.get(
                RANDOM.nextInt(nodeIds.size()));
    }

    private static void pointLookup(long id)
            throws IOException, InterruptedException {
        executeAql("""
                FOR p IN pokec_users
                    FILTER p.id == @id
                    LIMIT 1
                    RETURN p.id
                """,
                Map.of("id", id));
    }

    private static void traversal(
            long id,
            int hops)
            throws IOException, InterruptedException {
        executeAql("""
                FOR vertex IN 1..%d OUTBOUND
                    CONCAT("pokec_users/", @id)
                    pokec_relationships
                    RETURN vertex._key
                """.formatted(hops),
                Map.of("id", id));
    }

    private static void aggregation()
            throws IOException, InterruptedException {
        executeAql("""
                RETURN LENGTH(
                    FOR p IN pokec_users
                        RETURN 1
                )
                """,
                Map.of());
    }

    private static void executeAql(
            String aql,
            Map<String, Object> parameters)
            throws IOException, InterruptedException {
        String body = buildRequestBody(aql, parameters);

        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(CURSOR_URL))
                .header("Authorization", AUTH)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();

        HttpResponse<String> response =
                CLIENT.send(
                        request,
                        HttpResponse.BodyHandlers.ofString());

        if (response.statusCode() / 100 != 2) {
            throw new IOException(
                    "AQL query failed: HTTP "
                            + response.statusCode()
                            + " " + response.body());
        }
    }

    private static String buildRequestBody(
            String aql,
            Map<String, Object> parameters) {
        StringBuilder body = new StringBuilder();

        body.append("{\"query\":\"")
                .append(jsonEscape(aql))
                .append("\",\"bindVars\":{");

        boolean first = true;

        for (Map.Entry<String, Object> entry :
                parameters.entrySet()) {
            if (!first) {
                body.append(",");
            }

            body.append("\"")
                    .append(jsonEscape(entry.getKey()))
                    .append("\":")
                    .append(entry.getValue());

            first = false;
        }

        body.append("}}");
        return body.toString();
    }

    private static String jsonEscape(String value) {
        return value
                .replace("\\", "\\\\")
                .replace("\"", "\\\"")
                .replace("\r", "\\r")
                .replace("\n", "\\n");
    }

    private static BenchmarkResult benchmark(
            String workload,
            Operation operation)
            throws IOException, InterruptedException {
        List<Double> latencies = new ArrayList<>();

        for (int i = 0; i < MEASURED_ITERATIONS; i++) {
            long start = System.nanoTime();

            operation.run();

            long end = System.nanoTime();

            latencies.add(
                    (end - start) / 1_000_000.0);
        }

        Collections.sort(latencies);

        double p50 = percentile(latencies, 50);
        double p95 = percentile(latencies, 95);
        double min = latencies.get(0);
        double max = latencies.get(latencies.size() - 1);

        System.out.printf(
                Locale.US,
                "%n%s%n"
                        + "p50: %.3f ms%n"
                        + "p95: %.3f ms%n"
                        + "min: %.3f ms%n"
                        + "max: %.3f ms%n",
                workload,
                p50,
                p95,
                min,
                max);

        return new BenchmarkResult(
                workload,
                p50,
                p95,
                min,
                max);
    }

    private static double percentile(
            List<Double> values,
            double percentile) {
        double position =
                percentile / 100.0
                        * (values.size() - 1);

        int lower = (int) Math.floor(position);
        int upper = (int) Math.ceil(position);

        if (lower == upper) {
            return values.get(lower);
        }

        return values.get(lower)
                + (values.get(upper) - values.get(lower))
                * (position - lower);
    }

    private static void writeResults(
            List<BenchmarkResult> results)
            throws IOException {
        Path output =
                Path.of(
                        "results",
                        "arangodb-pokec-results.csv");

        Files.createDirectories(output.getParent());

        StringBuilder csv = new StringBuilder();

        csv.append(
                "database,dataset,workload,iterations,"
                        + "p50_ms,p95_ms,min_ms,max_ms\n");

        for (BenchmarkResult result : results) {
            csv.append(String.format(
                    Locale.US,
                    "ArangoDB,SNAP soc-Pokec subset,%s,%d,"
                            + "%.3f,%.3f,%.3f,%.3f%n",
                    result.workload(),
                    MEASURED_ITERATIONS,
                    result.p50(),
                    result.p95(),
                    result.min(),
                    result.max()));
        }

        Files.writeString(
                output,
                csv.toString(),
                StandardCharsets.UTF_8);

        System.out.println(
                "Results written to " + output);
    }
}