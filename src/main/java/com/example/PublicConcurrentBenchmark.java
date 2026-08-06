package com.example;

import org.neo4j.driver.AuthTokens;
import org.neo4j.driver.Driver;
import org.neo4j.driver.GraphDatabase;
import org.neo4j.driver.Session;
import org.neo4j.driver.SessionConfig;
import org.neo4j.driver.Values;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

public class PublicConcurrentBenchmark {

    private static final int THREADS = 10;
    private static final int OPERATIONS_PER_THREAD = 50;
    private static final double WRITE_RATIO = 0.20;

    private record BenchmarkOutput(
            int operations,
            int successfulOperations,
            int failedOperations,
            double durationSeconds,
            double throughput,
            double p50,
            double p95
    ) {
    }

    public static void main(String[] args) throws Exception {

        String uri = requiredEnvironmentVariable(
                "COGNODB_URI"
        );

        String username = requiredEnvironmentVariable(
                "COGNODB_USER"
        );

        String password = requiredEnvironmentVariable(
                "COGNODB_PASSWORD"
        );

        try (Driver driver = GraphDatabase.driver(
                uri,
                AuthTokens.basic(username, password)
        )) {
            driver.verifyConnectivity();

            List<Long> nodeIds;

            try (Session session = driver.session(
                    SessionConfig.forDatabase("neo4j")
            )) {
                nodeIds = session.run("""
                        MATCH (p:PokecUser)
                        RETURN p.id AS id
                        LIMIT 10000
                        """).list(record ->
                        record.get("id").asLong()
                );
            }

            if (nodeIds.isEmpty()) {
                throw new IllegalStateException(
                        "No PokecUser nodes were found"
                );
            }

            System.out.println(
                    "Nodes available: " + nodeIds.size()
            );

            BenchmarkOutput output =
                    runConcurrentBenchmark(
                            driver,
                            nodeIds
                    );

            writeResults(output);

            cleanupBenchmarkNodes(driver);

            System.out.println(
                    "\nConcurrent benchmark completed"
            );
        }
    }

    private static BenchmarkOutput runConcurrentBenchmark(
            Driver driver,
            List<Long> nodeIds
    ) throws Exception {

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
                        new ArrayList<>()
                );

        List<Future<Integer>> futures =
                new ArrayList<>();

        for (int thread = 0; thread < THREADS; thread++) {

            int threadNumber = thread;

            futures.add(executor.submit(() -> {

                Random random =
                        new Random(12345L + threadNumber);

                try (Session session = driver.session(
                        SessionConfig.forDatabase("neo4j")
                )) {
                    ready.countDown();
                    start.await();

                    int failures = 0;

                    for (int i = 0;
                         i < OPERATIONS_PER_THREAD;
                         i++) {

                        long nodeId =
                                nodeIds.get(
                                        random.nextInt(
                                                nodeIds.size()
                                        )
                                );

                        boolean write =
                                random.nextDouble()
                                        < WRITE_RATIO;

                        long begin =
                                System.nanoTime();

                        try {
                            if (write) {
                                runWrite(
                                        session,
                                        threadNumber,
                                        i
                                );
                            } else {
                                runRead(
                                        session,
                                        nodeId
                                );
                            }

                            long end =
                                    System.nanoTime();

                            latencies.add(
                                    (end - begin) /
                                            1_000_000.0
                            );
                        } catch (Exception exception) {
                            failures++;
                            System.err.println(
                                    "Operation failed: " +
                                            exception.getMessage()
                            );
                        }
                    }

                    return failures;
                }
            }));
        }

        ready.await();

        long benchmarkStart =
                System.nanoTime();

        start.countDown();

        int failures = 0;

        for (Future<Integer> future : futures) {
            failures += future.get();
        }

        long benchmarkEnd =
                System.nanoTime();

        executor.shutdown();
        executor.awaitTermination(
                30,
                TimeUnit.SECONDS
        );

        double durationSeconds =
                (benchmarkEnd - benchmarkStart) /
                        1_000_000_000.0;

        int successfulOperations =
                totalOperations - failures;

        double throughput =
                successfulOperations /
                        durationSeconds;

        List<Double> sortedLatencies =
                new ArrayList<>(latencies);

        Collections.sort(sortedLatencies);

        double p50 =
                percentile(sortedLatencies, 50);

        double p95 =
                percentile(sortedLatencies, 95);

        System.out.printf(
                Locale.US,
                "%nTotal operations: %d%n" +
                        "Successful operations: %d%n" +
                        "Failed operations: %d%n" +
                        "Duration: %.3f seconds%n" +
                        "Throughput: %.3f queries/second%n" +
                        "p50 latency: %.3f ms%n" +
                        "p95 latency: %.3f ms%n",
                totalOperations,
                successfulOperations,
                failures,
                durationSeconds,
                throughput,
                p50,
                p95
        );

        return new BenchmarkOutput(
                totalOperations,
                successfulOperations,
                failures,
                durationSeconds,
                throughput,
                p50,
                p95
        );
    }

    private static void runRead(
            Session session,
            long nodeId
    ) {
        session.run("""
                MATCH (p:PokecUser {id: $id})
                      -[:POKEC_RELATIONSHIP*1..2]->
                      (connected)
                RETURN count(connected) AS total
                """,
                Values.parameters("id", nodeId)
        ).consume();
    }

    private static void runWrite(
            Session session,
            int threadNumber,
            int operationNumber
    ) {
        String writeId =
                "concurrent-" +
                        threadNumber +
                        "-" +
                        operationNumber +
                        "-" +
                        System.nanoTime();

        session.run("""
                CREATE (n:BenchmarkConcurrent {
                    id: $id
                })
                RETURN n.id AS id
                """,
                Values.parameters("id", writeId)
        ).consume();
    }

    private static void cleanupBenchmarkNodes(
            Driver driver
    ) {
        try (Session session = driver.session(
                SessionConfig.forDatabase("neo4j")
        )) {
            session.run("""
                    MATCH (n:BenchmarkConcurrent)
                    DETACH DELETE n
                    """).consume();

            System.out.println(
                    "Temporary benchmark nodes removed"
            );
        }
    }

    private static double percentile(
            List<Double> sortedValues,
            double percentile
    ) {
        if (sortedValues.isEmpty()) {
            return 0.0;
        }

        double position =
                percentile / 100.0 *
                        (sortedValues.size() - 1);

        int lower =
                (int) Math.floor(position);

        int upper =
                (int) Math.ceil(position);

        if (lower == upper) {
            return sortedValues.get(lower);
        }

        double lowerValue =
                sortedValues.get(lower);

        double upperValue =
                sortedValues.get(upper);

        return lowerValue +
                (upperValue - lowerValue) *
                        (position - lower);
    }

    private static void writeResults(
            BenchmarkOutput output
    ) throws IOException {

        Path resultsDirectory =
                Path.of("results");

        Files.createDirectories(resultsDirectory);

        Path file =
                resultsDirectory.resolve(
                        "pokec-concurrent-results.csv"
                );

        String csv =
                "database,dataset,workload," +
                        "threads,operations," +
                        "successful_operations," +
                        "failed_operations," +
                        "duration_seconds," +
                        "throughput_qps,p50_ms,p95_ms\n" +

                        String.format(
                                Locale.US,
                                "CognoDB," +
                                        "SNAP soc-Pokec subset," +
                                        "concurrent_read_write,%d," +
                                        "%d,%d,%d,%.3f,%.3f,%.3f,%.3f\n",
                                THREADS,
                                output.operations(),
                                output.successfulOperations(),
                                output.failedOperations(),
                                output.durationSeconds(),
                                output.throughput(),
                                output.p50(),
                                output.p95()
                        );

        Files.writeString(
                file,
                csv,
                StandardCharsets.UTF_8
        );

        System.out.println(
                "Results saved to: " +
                        file.toAbsolutePath()
        );
    }

    private static String requiredEnvironmentVariable(
            String name
    ) {
        String value =
                System.getenv(name);

        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(
                    "Missing environment variable: " +
                            name
            );
        }

        return value;
    }
}