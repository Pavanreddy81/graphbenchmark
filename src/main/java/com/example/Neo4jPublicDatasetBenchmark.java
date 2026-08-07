package com.example;

import com.opencsv.CSVWriter;
import org.neo4j.driver.AuthTokens;
import org.neo4j.driver.Driver;
import org.neo4j.driver.GraphDatabase;
import org.neo4j.driver.Record;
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

public class Neo4jPublicDatasetBenchmark {

    private static final int WARMUP_ITERATIONS = 20;
    private static final int MEASURED_ITERATIONS = 100;

    private static final Random RANDOM =
            new Random(12345);

    private record BenchmarkResult(
            String database,
            String dataset,
            String workload,
            int iterations,
            double p50,
            double p95,
            double min,
            double max
    ) {
    }

    public static void main(String[] args) throws Exception {

        String uri = requiredEnvironmentVariable(
                "NEO4J_URI"
        );

        String username = requiredEnvironmentVariable(
                "NEO4J_USER"
        );

        String password = requiredEnvironmentVariable(
                "NEO4J_PASSWORD"
        );

        try (Driver driver = GraphDatabase.driver(
                uri,
                AuthTokens.basic(username, password)
        )) {
            driver.verifyConnectivity();

            System.out.println(
                    "Connected successfully to CognoDB"
            );

            try (Session session = driver.session(
                    SessionConfig.forDatabase("neo4j")
            )) {
                List<Long> nodeIds =
                        loadNodeIds(session);

                System.out.println(
                        "Benchmark nodes available: " +
                                nodeIds.size()
                );

                if (nodeIds.isEmpty()) {
                    throw new IllegalStateException(
                            "No PokecUser nodes found"
                    );
                }

                runWarmup(session, nodeIds);

                List<BenchmarkResult> results =
                        new ArrayList<>();

                results.add(benchmark(
                        session,
                        nodeIds,
                        "point_lookup",
                        () -> runPointLookup(
                                session,
                                randomNodeId(nodeIds)
                        )
                ));

                results.add(benchmark(
                        session,
                        nodeIds,
                        "one_hop_traversal",
                        () -> runTraversal(
                                session,
                                randomNodeId(nodeIds),
                                1
                        )
                ));

                results.add(benchmark(
                        session,
                        nodeIds,
                        "two_hop_traversal",
                        () -> runTraversal(
                                session,
                                randomNodeId(nodeIds),
                                2
                        )
                ));

                results.add(benchmark(
                        session,
                        nodeIds,
                        "three_hop_traversal",
                        () -> runTraversal(
                                session,
                                randomNodeId(nodeIds),
                                3
                        )
                ));

                results.add(benchmark(
                        session,
                        nodeIds,
                        "aggregation",
                        () -> runAggregation(session)
                ));

                writeResultsToCsv(results);
            }
        }
    }

    private static List<Long> loadNodeIds(
            Session session
    ) {
        return session.run("""
                MATCH (p:PokecUser)
                RETURN p.id AS id
                """).list(record ->
                record.get("id").asLong()
        );
    }

    private static void runWarmup(
            Session session,
            List<Long> nodeIds
    ) {
        System.out.println("\nRunning warm-up...");

        for (int i = 0;
             i < WARMUP_ITERATIONS;
             i++) {

            long nodeId =
                    randomNodeId(nodeIds);

            runPointLookup(session, nodeId);
            runTraversal(session, nodeId, 1);
            runTraversal(session, nodeId, 2);
            runTraversal(session, nodeId, 3);
            runAggregation(session);
        }

        System.out.println("Warm-up completed");
    }

    private static long randomNodeId(
            List<Long> nodeIds
    ) {
        int index =
                RANDOM.nextInt(nodeIds.size());

        return nodeIds.get(index);
    }

    private static void runPointLookup(
            Session session,
            long nodeId
    ) {
        session.run("""
                MATCH (p:PokecUser {id: $id})
                RETURN p.id AS id
                LIMIT 1
                """,
                Values.parameters("id", nodeId)
        ).consume();
    }

    private static void runTraversal(
            Session session,
            long nodeId,
            int hops
    ) {
        String query = """
                MATCH (p:PokecUser {id: $id})
                      -[:POKEC_RELATIONSHIP*%d]->
                      (connected)
                RETURN count(connected) AS total
                """.formatted(hops);

        session.run(
                query,
                Values.parameters("id", nodeId)
        ).consume();
    }

    private static void runAggregation(
            Session session
    ) {
        session.run("""
                MATCH (p:PokecUser)
                RETURN count(p) AS totalUsers
                """).consume();
    }

    private static BenchmarkResult benchmark(
            Session session,
            List<Long> nodeIds,
            String workload,
            Runnable operation
    ) {
        List<Double> latencies =
                new ArrayList<>();

        for (int i = 0;
             i < MEASURED_ITERATIONS;
             i++) {

            long start =
                    System.nanoTime();

            operation.run();

            long end =
                    System.nanoTime();

            double latencyMilliseconds =
                    (end - start) /
                            1_000_000.0;

            latencies.add(latencyMilliseconds);
        }

        Collections.sort(latencies);

        double p50 =
                percentile(latencies, 50);

        double p95 =
                percentile(latencies, 95);

        double min =
                latencies.get(0);

        double max =
                latencies.get(
                        latencies.size() - 1
                );

        System.out.printf(
                Locale.US,
                "%n%s%n" +
                        "p50: %.3f ms%n" +
                        "p95: %.3f ms%n" +
                        "min: %.3f ms%n" +
                        "max: %.3f ms%n",
                workload,
                p50,
                p95,
                min,
                max
        );

        return new BenchmarkResult(
                "Neo4j",
                "SNAP soc-Pokec subset",
                workload,
                MEASURED_ITERATIONS,
                p50,
                p95,
                min,
                max
        );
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

        int lowerIndex =
                (int) Math.floor(position);

        int upperIndex =
                (int) Math.ceil(position);

        if (lowerIndex == upperIndex) {
            return sortedValues.get(
                    lowerIndex
            );
        }

        double lowerValue =
                sortedValues.get(lowerIndex);

        double upperValue =
                sortedValues.get(upperIndex);

        return lowerValue +
                (upperValue - lowerValue) *
                        (position - lowerIndex);
    }

    private static void writeResultsToCsv(
            List<BenchmarkResult> results
    ) throws IOException {

        Path resultsDirectory =
                Path.of("results");

        Files.createDirectories(resultsDirectory);

        Path outputFile =
                resultsDirectory.resolve(
                        "neo4j-pokec-results.csv"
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
                    "dataset",
                    "workload",
                    "iterations",
                    "p50_ms",
                    "p95_ms",
                    "min_ms",
                    "max_ms"
            });

            for (BenchmarkResult result : results) {
                csvWriter.writeNext(new String[]{
                        result.database(),
                        result.dataset(),
                        result.workload(),
                        String.valueOf(
                                result.iterations()
                        ),
                        format(result.p50()),
                        format(result.p95()),
                        format(result.min()),
                        format(result.max())
                });
            }
        }

        System.out.println(
                "\nResults saved to: " +
                        outputFile.toAbsolutePath()
        );
    }

    private static String format(
            double value
    ) {
        return String.format(
                Locale.US,
                "%.3f",
                value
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