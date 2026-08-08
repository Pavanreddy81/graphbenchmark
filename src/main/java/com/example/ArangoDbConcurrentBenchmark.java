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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

public class ArangoDbConcurrentBenchmark {
    private static final int MAX_RELATIONSHIPS = 100_000;
    private static final int THREADS = 10;
    private static final int OPERATIONS_PER_THREAD = 50;
    private static final double WRITE_RATIO = 0.20;

    private static final Path DATASET =
            Path.of("data", "soc-pokec-relationships.txt");

    private static final String CURSOR_URL =
            "http://localhost:8529/_db/pokec/_api/cursor";

    private static final String AUTH =
            "Basic " + Base64.getEncoder().encodeToString(
                    "root:test123".getBytes(StandardCharsets.UTF_8));

    private static final HttpClient CLIENT =
            HttpClient.newHttpClient();

    private record Output(
            int operations,
            int successful,
            int failed,
            double duration,
            double throughput,
            double p50,
            double p95) {}

    public static void main(String[] args) throws Exception {
        List<Long> nodeIds = loadNodeIds();

        System.out.println(
                "Nodes available: " + nodeIds.size());

        Output output = runBenchmark(nodeIds);

        cleanupTemporaryNodes();
        writeResults(output);
    }

    private static List<Long> loadNodeIds()
            throws IOException {
        Map<Long, Boolean> ids = new HashMap<>();
        int relationships = 0;

        try (BufferedReader reader =
                     Files.newBufferedReader(DATASET)) {
            String line;

            while ((line = reader.readLine()) != null
                    && relationships < MAX_RELATIONSHIPS) {
                line = line.trim();

                if (line.isEmpty() || line.startsWith("#")) {
                    continue;
                }

                String[] parts = line.split("\\s+");

                if (parts.length >= 2) {
                    ids.put(Long.parseLong(parts[0]), true);
                    ids.put(Long.parseLong(parts[1]), true);
                    relationships++;
                }
            }
        }

        return new ArrayList<>(ids.keySet());
    }

    private static Output runBenchmark(
            List<Long> nodeIds)
            throws Exception {
        int totalOperations =
                THREADS * OPERATIONS_PER_THREAD;

        ExecutorService executor =
                Executors.newFixedThreadPool(THREADS);

        CountDownLatch ready =
                new CountDownLatch(THREADS);

        CountDownLatch start =
                new CountDownLatch(1);

        List<Double> latencies =
                Collections.synchronizedList(
                        new ArrayList<>());

        List<Future<Integer>> futures =
                new ArrayList<>();

        for (int thread = 0; thread < THREADS; thread++) {
            int threadNumber = thread;

            futures.add(executor.submit(() -> {
                Random random =
                        new Random(12345L + threadNumber);

                int failures = 0;
                ready.countDown();
                start.await();

                for (int operation = 0;
                     operation < OPERATIONS_PER_THREAD;
                     operation++) {
                    boolean write =
                            random.nextDouble() < WRITE_RATIO;

                    long nodeId =
                            nodeIds.get(
                                    random.nextInt(nodeIds.size()));

                    long begin = System.nanoTime();

                    try {
                        if (write) {
                            runWrite(threadNumber, operation);
                        } else {
                            runRead(nodeId);
                        }

                        long end = System.nanoTime();

                        latencies.add(
                                (end - begin) / 1_000_000.0);
                    } catch (Exception exception) {
                        failures++;

                        System.err.println(
                                "Operation failed: "
                                        + exception.getMessage());
                    }
                }

                return failures;
            }));
        }

        ready.await();

        long startTime = System.nanoTime();
        start.countDown();

        int failures = 0;

        for (Future<Integer> future : futures) {
            failures += future.get();
        }

        long endTime = System.nanoTime();

        executor.shutdown();
        executor.awaitTermination(
                30,
                TimeUnit.SECONDS);

        int successful =
                totalOperations - failures;

        double duration =
                (endTime - startTime)
                        / 1_000_000_000.0;

        double throughput =
                successful / duration;

        List<Double> sorted =
                new ArrayList<>(latencies);

        Collections.sort(sorted);

        double p50 = percentile(sorted, 50);
        double p95 = percentile(sorted, 95);

        System.out.printf(
                "%nTotal operations: %d%n"
                        + "Successful operations: %d%n"
                        + "Failed operations: %d%n"
                        + "Duration: %.3f seconds%n"
                        + "Throughput: %.3f queries/second%n"
                        + "p50 latency: %.3f ms%n"
                        + "p95 latency: %.3f ms%n",
                totalOperations,
                successful,
                failures,
                duration,
                throughput,
                p50,
                p95);

        return new Output(
                totalOperations,
                successful,
                failures,
                duration,
                throughput,
                p50,
                p95);
    }

    private static void runRead(long nodeId)
            throws IOException, InterruptedException {
        executeAql("""
                FOR vertex IN 1..2 OUTBOUND
                    CONCAT("pokec_users/", @id)
                    pokec_relationships
                    RETURN vertex._key
                """,
                Map.of("id", nodeId));
    }

    private static void runWrite(
            int thread,
            int operation)
            throws IOException, InterruptedException {
        String key =
                "benchmark-" + thread + "-"
                        + operation + "-"
                        + System.nanoTime();

        executeAql("""
                INSERT {
                    _key: @key,
                    id: @key
                } INTO pokec_users
                OPTIONS { overwriteMode: "ignore" }
                """,
                Map.of("key", key));
    }

    private static void cleanupTemporaryNodes()
            throws IOException, InterruptedException {
        executeAql("""
                FOR p IN pokec_users
                    FILTER STARTS_WITH(p._key, "benchmark-")
                    REMOVE p IN pokec_users
                """,
                Map.of());

        System.out.println(
                "Temporary benchmark nodes removed");
    }

    private static void executeAql(
            String aql,
            Map<String, Object> parameters)
            throws IOException, InterruptedException {
        String body =
                buildRequestBody(aql, parameters);

        HttpRequest request =
                HttpRequest.newBuilder()
                        .uri(URI.create(CURSOR_URL))
                        .header("Authorization", AUTH)
                        .header(
                                "Content-Type",
                                "application/json")
                        .POST(
                                HttpRequest.BodyPublishers
                                        .ofString(body))
                        .build();

        HttpResponse<String> response =
                CLIENT.send(
                        request,
                        HttpResponse.BodyHandlers
                                .ofString());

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
                .append(escape(aql))
                .append("\",\"bindVars\":{");

        boolean first = true;

        for (Map.Entry<String, Object> entry :
                parameters.entrySet()) {
            if (!first) {
                body.append(",");
            }

            body.append("\"")
                    .append(escape(entry.getKey()))
                    .append("\":")
                    .append(jsonValue(entry.getValue()));

            first = false;
        }

        body.append("}}");
        return body.toString();
    }

    private static String jsonValue(Object value) {
        if (value instanceof Number) {
            return value.toString();
        }

        return "\"" + escape(value.toString()) + "\"";
    }

    private static String escape(String value) {
        return value
                .replace("\\", "\\\\")
                .replace("\"", "\\\"")
                .replace("\r", "\\r")
                .replace("\n", "\\n");
    }

    private static double percentile(
            List<Double> values,
            double percentile) {
        if (values.isEmpty()) {
            return 0.0;
        }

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
            Output output)
            throws IOException {
        Path file =
                Path.of(
                        "results",
                        "arangodb-concurrent-results.csv");

        Files.createDirectories(file.getParent());

        String csv = String.format(
                java.util.Locale.US,
                "database,threads,operations,"
                        + "successful_operations,"
                        + "failed_operations,"
                        + "duration_seconds,"
                        + "throughput_qps,p50_ms,p95_ms%n"
                        + "ArangoDB,%d,%d,%d,%d,%.3f,"
                        + "%.3f,%.3f,%.3f%n",
                THREADS,
                output.operations(),
                output.successful(),
                output.failed(),
                output.duration(),
                output.throughput(),
                output.p50(),
                output.p95());

        Files.writeString(
                file,
                csv,
                StandardCharsets.UTF_8);

        System.out.println(
                "Results written to " + file);
    }
}