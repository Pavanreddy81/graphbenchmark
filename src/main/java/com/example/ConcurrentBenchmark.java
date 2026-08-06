package com.example;

import com.opencsv.CSVWriter;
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
import java.util.List;
import java.util.Locale;
import java.util.Random;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

public class ConcurrentBenchmark {

    private static final int NODE_COUNT = 10_000;
    private static final int TEST_DURATION_SECONDS = 30;

    private static final int[] CONCURRENCY_LEVELS = {
            1, 10, 40
    };

    private static final double READ_PERCENTAGE = 0.80;

    private record ConcurrentResult(
            String database,
            int clients,
            int durationSeconds,
            long successfulOperations,
            long failedOperations,
            double queriesPerSecond
    ) {
    }

    public static void main(String[] args) throws Exception {

        String uri = getRequiredEnvironmentVariable(
                "COGNODB_URI"
        );

        String username = getRequiredEnvironmentVariable(
                "COGNODB_USER"
        );

        String password = getRequiredEnvironmentVariable(
                "COGNODB_PASSWORD"
        );

        try (Driver driver = GraphDatabase.driver(
                uri,
                AuthTokens.basic(username, password)
        )) {
            driver.verifyConnectivity();

            System.out.println(
                    "Connected successfully to CognoDB"
            );

            List<ConcurrentResult> results =
                    new ArrayList<>();

            for (int clients : CONCURRENCY_LEVELS) {
                ConcurrentResult result =
                        runConcurrentTest(driver, clients);

                results.add(result);
            }

            writeResultsToCsv(results);
        }
    }

    private static ConcurrentResult runConcurrentTest(
            Driver driver,
            int clientCount
    ) throws InterruptedException {

        System.out.println(
                "\nStarting concurrent test with " +
                        clientCount +
                        " clients"
        );

        ExecutorService executor =
                Executors.newFixedThreadPool(clientCount);

        CountDownLatch ready =
                new CountDownLatch(clientCount);

        CountDownLatch start =
                new CountDownLatch(1);

        AtomicLong successfulOperations =
                new AtomicLong(0);

        AtomicLong failedOperations =
                new AtomicLong(0);

        List<Future<?>> futures =
                new ArrayList<>();

        long endTime =
                System.nanoTime() +
                        TimeUnit.SECONDS.toNanos(
                                TEST_DURATION_SECONDS
                        );

        for (int workerId = 0;
             workerId < clientCount;
             workerId++) {

            int finalWorkerId = workerId;

            Future<?> future = executor.submit(() -> {
                Random random =
                        new Random(1000L + finalWorkerId);

                try (
                        Session session = driver.session(
                                SessionConfig.forDatabase(
                                        "neo4j"
                                )
                        )
                ) {
                    ready.countDown();
                    start.await();

                    while (System.nanoTime() < endTime) {
                        boolean shouldRead =
                                random.nextDouble()
                                        < READ_PERCENTAGE;

                        try {
                            if (shouldRead) {
                                runReadQuery(
                                        session,
                                        random
                                );
                            } else {
                                runWriteQuery(
                                        session,
                                        random
                                );
                            }

                            successfulOperations.incrementAndGet();

                        } catch (Exception exception) {
                            failedOperations.incrementAndGet();

                            System.err.println(
                                    "Operation failed: " +
                                            exception.getMessage()
                            );
                        }
                    }

                } catch (Exception exception) {
                    failedOperations.incrementAndGet();

                    System.err.println(
                            "Worker failed: " +
                                    exception.getMessage()
                    );
                }
            });

            futures.add(future);
        }

        ready.await();

        long startTime = System.nanoTime();
        start.countDown();

        for (Future<?> future : futures) {
            try {
                future.get();
            } catch (ExecutionException exception) {
                failedOperations.incrementAndGet();

                System.err.println(
                        "Task failed: " +
                                exception.getCause()
                );
            }
        }

        long finishTime = System.nanoTime();

        executor.shutdown();
        executor.awaitTermination(
                10,
                TimeUnit.SECONDS
        );

        double elapsedSeconds =
                (finishTime - startTime) /
                        1_000_000_000.0;

        long successful =
                successfulOperations.get();

        long failed =
                failedOperations.get();

        double queriesPerSecond =
                successful / elapsedSeconds;

        System.out.printf(
                Locale.US,
                "Clients: %d%n" +
                        "Successful operations: %d%n" +
                        "Failed operations: %d%n" +
                        "Elapsed time: %.3f seconds%n" +
                        "Queries per second: %.2f%n",
                clientCount,
                successful,
                failed,
                elapsedSeconds,
                queriesPerSecond
        );

        return new ConcurrentResult(
                "CognoDB",
                clientCount,
                TEST_DURATION_SECONDS,
                successful,
                failed,
                queriesPerSecond
        );
    }

    private static void runReadQuery(
            Session session,
            Random random
    ) {
        int nodeId =
                random.nextInt(NODE_COUNT);

        session.run(
                """
                MATCH (p:Person {id: $id})
                RETURN p.id AS id
                LIMIT 1
                """,
                Values.parameters("id", nodeId)
        ).consume();
    }

    private static void runWriteQuery(
            Session session,
            Random random
    ) {
        int from =
                random.nextInt(NODE_COUNT);

        int to =
                random.nextInt(NODE_COUNT);

        session.run(
                """
                MATCH (a:Person {id: $from})
                MATCH (b:Person {id: $to})
                CREATE (a)-[:BENCHMARK_WRITE]->(b)
                """,
                Values.parameters(
                        "from", from,
                        "to", to
                )
        ).consume();
    }

    private static String getRequiredEnvironmentVariable(
            String variableName
    ) {
        String value =
                System.getenv(variableName);

        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(
                    "Missing environment variable: " +
                            variableName
            );
        }

        return value;
    }

    private static void writeResultsToCsv(
            List<ConcurrentResult> results
    ) throws IOException {

        Path resultsDirectory =
                Path.of("results");

        Files.createDirectories(resultsDirectory);

        Path outputFile =
                resultsDirectory.resolve(
                        "cognodb-concurrency-results.csv"
                );

        try (
                var writer = Files.newBufferedWriter(
                        outputFile,
                        StandardCharsets.UTF_8
                );

                var csvWriter = new CSVWriter(writer)
        ) {
            csvWriter.writeNext(new String[]{
                    "database",
                    "clients",
                    "duration_seconds",
                    "successful_operations",
                    "failed_operations",
                    "queries_per_second"
            });

            for (ConcurrentResult result : results) {
                csvWriter.writeNext(new String[]{
                        result.database(),
                        String.valueOf(
                                result.clients()
                        ),
                        String.valueOf(
                                result.durationSeconds()
                        ),
                        String.valueOf(
                                result.successfulOperations()
                        ),
                        String.valueOf(
                                result.failedOperations()
                        ),
                        String.format(
                                Locale.US,
                                "%.3f",
                                result.queriesPerSecond()
                        )
                });
            }
        }

        System.out.println(
                "\nConcurrency results saved to: " +
                        outputFile.toAbsolutePath()
        );
    }
}