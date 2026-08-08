package com.example;

import com.falkordb.Driver;
import com.falkordb.FalkorDB;
import com.falkordb.Graph;
import com.falkordb.Record;
import com.falkordb.ResultSet;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

public class FalkorDbConcurrentBenchmark {
    private static final int THREADS = 10;
    private static final int OPERATIONS_PER_THREAD = 50;
    private static final double WRITE_RATIO = 0.20;

    private record Output(
            int operations,
            int successful,
            int failed,
            double durationSeconds,
            double throughput,
            double p50,
            double p95) {}

    public static void main(String[] args) throws Exception {
        List<Long> nodeIds = loadNodeIds();

        if (nodeIds.isEmpty()) {
            throw new IllegalStateException("No PokecUser nodes found");
        }

        System.out.println("Nodes available: " + nodeIds.size());

        Output output = runConcurrentBenchmark(nodeIds);
        writeResults(output);
        cleanupBenchmarkNodes();

        System.out.println("Concurrent benchmark completed");
    }

    private static List<Long> loadNodeIds() throws IOException {
        Driver driver = FalkorDB.driver("localhost", 6379);
        Graph graph = driver.graph("pokec");

        try {
            ResultSet result = graph.query("""
                    MATCH (p:PokecUser)
                    RETURN p.id AS id
                    """);

            List<Long> ids = new ArrayList<>();

            for (Record record : result) {
                Object value = record.getValue("id");
                if (value instanceof Number number) {
                    ids.add(number.longValue());
                }
            }

            return ids;
        } finally {
            driver.close();
        }
    }

    private static Output runConcurrentBenchmark(
            List<Long> nodeIds) throws Exception {
        int totalOperations = THREADS * OPERATIONS_PER_THREAD;

        ExecutorService executor =
                Executors.newFixedThreadPool(THREADS);

        CountDownLatch ready = new CountDownLatch(THREADS);
        CountDownLatch start = new CountDownLatch(1);
        List<Double> latencies =
                Collections.synchronizedList(new ArrayList<>());
        List<Future<Integer>> futures = new ArrayList<>();

        for (int thread = 0; thread < THREADS; thread++) {
            int threadNumber = thread;

            futures.add(executor.submit(() -> {
                Driver driver = FalkorDB.driver("localhost", 6379);
                Graph graph = driver.graph("pokec");
                Random random = new Random(12345L + threadNumber);
                int failures = 0;

                try {
                    graph.query("RETURN 1");
                    ready.countDown();
                    start.await();

                    for (int operation = 0;
                         operation < OPERATIONS_PER_THREAD;
                         operation++) {
                        boolean write =
                                random.nextDouble() < WRITE_RATIO;

                        long nodeId =
                                nodeIds.get(random.nextInt(nodeIds.size()));

                        long begin = System.nanoTime();

                        try {
                            if (write) {
                                runWrite(
                                        graph,
                                        threadNumber,
                                        operation);
                            } else {
                                runRead(graph, nodeId);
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
                } finally {
                    driver.close();
                }

                return failures;
            }));
        }

        ready.await();

        long benchmarkStart = System.nanoTime();
        start.countDown();

        int failures = 0;

        for (Future<Integer> future : futures) {
            failures += future.get();
        }

        long benchmarkEnd = System.nanoTime();

        executor.shutdown();
        executor.awaitTermination(30, TimeUnit.SECONDS);

        double duration =
                (benchmarkEnd - benchmarkStart)
                        / 1_000_000_000.0;

        int successful = totalOperations - failures;
        double throughput = successful / duration;

        List<Double> sorted = new ArrayList<>(latencies);
        Collections.sort(sorted);

        double p50 = percentile(sorted, 50);
        double p95 = percentile(sorted, 95);

        System.out.printf(
                Locale.US,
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

    private static void runRead(Graph graph, long nodeId) {
        Map<String, Object> params = new HashMap<>();
        params.put("id", nodeId);

        graph.query("""
                MATCH (p:PokecUser {id: $id})
                      -[:POKEC_RELATIONSHIP*1..2]->
                      (connected)
                RETURN count(connected) AS total
                """, params);
    }

    private static void runWrite(
            Graph graph,
            int threadNumber,
            int operationNumber) {
        Map<String, Object> params = new HashMap<>();
        params.put(
                "id",
                "concurrent-" + threadNumber + "-"
                        + operationNumber + "-" + System.nanoTime());

        graph.query("""
                CREATE (n:BenchmarkConcurrent {id: $id})
                RETURN n.id AS id
                """, params);
    }

    private static void cleanupBenchmarkNodes() throws IOException {
        Driver driver = FalkorDB.driver("localhost", 6379);
        Graph graph = driver.graph("pokec");

        try {
            graph.query("""
                    MATCH (n:BenchmarkConcurrent)
                    DETACH DELETE n
                    """);
            System.out.println("Temporary benchmark nodes removed");
        } finally {
            driver.close();
        }
    }

    private static double percentile(
            List<Double> values,
            double percentile) {
        if (values.isEmpty()) {
            return 0.0;
        }

        double position =
                percentile / 100.0 * (values.size() - 1);

        int lower = (int) Math.floor(position);
        int upper = (int) Math.ceil(position);

        if (lower == upper) {
            return values.get(lower);
        }

        return values.get(lower)
                + (values.get(upper) - values.get(lower))
                * (position - lower);
    }

    private static void writeResults(Output output)
            throws IOException {
        Files.createDirectories(Path.of("results"));

        Path file =
                Path.of("results", "falkordb-concurrent-results.csv");

        Files.writeString(
                file,
                String.format(
                        Locale.US,
                        "database,threads,operations,"
                                + "successful,failed,duration_seconds,"
                                + "throughput,p50_ms,p95_ms%n"
                                + "FalkorDB,%d,%d,%d,%d,%.3f,"
                                + "%.3f,%.3f,%.3f%n",
                        THREADS,
                        output.operations(),
                        output.successful(),
                        output.failed(),
                        output.durationSeconds(),
                        output.throughput(),
                        output.p50(),
                        output.p95()));

        System.out.println("Results written to " + file);
    }
}
