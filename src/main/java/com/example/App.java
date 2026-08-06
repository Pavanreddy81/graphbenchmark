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
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;

public class App {

    private static final int NODE_COUNT = 10_000;
    private static final int RELATIONSHIP_COUNT = 100_000;
    private static final int BATCH_SIZE = 1_000;

    private static final int WARMUP_ITERATIONS = 20;
    private static final int MEASURED_ITERATIONS = 100;

    private static final Random BENCHMARK_RANDOM =
            new Random(12345);

    private record BenchmarkResult(
            String database,
            String workload,
            int iterations,
            double p50,
            double p95,
            double min,
            double max
    ) {
    }

    public static void main(String[] args) throws Exception {

        String uri = getRequiredEnvironmentVariable("COGNODB_URI");
        String username = getRequiredEnvironmentVariable("COGNODB_USER");
        String password = getRequiredEnvironmentVariable("COGNODB_PASSWORD");

        try (Driver driver = GraphDatabase.driver(
                uri,
                AuthTokens.basic(username, password)
        )) {

            driver.verifyConnectivity();
            System.out.println("Connected successfully to CognoDB");

            try (Session session = driver.session(
                    SessionConfig.forDatabase("neo4j")
            )) {

                clearDatabase(session);
                createSchema(session);

                long loadStart = System.nanoTime();

                loadNodes(session);
                loadRelationships(session);

                long loadEnd = System.nanoTime();

                double loadSeconds =
                        (loadEnd - loadStart) / 1_000_000_000.0;

                double nodeThroughput =
                        NODE_COUNT / loadSeconds;

                double relationshipThroughput =
                        RELATIONSHIP_COUNT / loadSeconds;

                System.out.println("\nData loading completed");
                System.out.printf(
                        Locale.US,
                        "Loaded %,d nodes and %,d relationships in %.3f seconds%n",
                        NODE_COUNT,
                        RELATIONSHIP_COUNT,
                        loadSeconds
                );

                System.out.printf(
                        Locale.US,
                        "Node throughput: %.2f nodes/second%n",
                        nodeThroughput
                );

                System.out.printf(
                        Locale.US,
                        "Relationship throughput: %.2f relationships/second%n",
                        relationshipThroughput
                );

                List<BenchmarkResult> results =
                        runBenchmarks(session);

                writeResultsToCsv(
                        results,
                        loadSeconds,
                        nodeThroughput,
                        relationshipThroughput
                );
            }
        }
    }

    private static String getRequiredEnvironmentVariable(
            String variableName
    ) {
        String value = System.getenv(variableName);

        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(
                    "Missing environment variable: " + variableName
            );
        }

        return value;
    }

    private static void clearDatabase(Session session) {
        System.out.println("Clearing existing database data...");

        session.run("""
                MATCH (n)
                DETACH DELETE n
                """).consume();

        System.out.println("Existing database data cleared");
    }

    private static void createSchema(Session session) {
        session.run("""
                CREATE INDEX person_id_index IF NOT EXISTS
                FOR (p:Person)
                ON (p.id)
                """).consume();

        System.out.println("Index created or already exists");
    }

    private static void loadNodes(Session session) {

        for (int start = 0;
             start < NODE_COUNT;
             start += BATCH_SIZE) {

            int end = Math.min(
                    start + BATCH_SIZE,
                    NODE_COUNT
            );

            List<Map<String, Object>> nodes =
                    new ArrayList<>();

            for (int id = start; id < end; id++) {
                nodes.add(Map.of(
                        "id", id,
                        "name", "Person-" + id,
                        "groupNumber", id % 10
                ));
            }

            session.run("""
                    UNWIND $nodes AS row
                    CREATE (p:Person {
                        id: row.id,
                        name: row.name,
                        groupNumber: row.groupNumber
                    })
                    """,
                    Values.parameters("nodes", nodes)
            ).consume();
        }

        System.out.println("Nodes loaded");
    }

    private static void loadRelationships(Session session) {

        Random random = new Random(42);

        for (int start = 0;
             start < RELATIONSHIP_COUNT;
             start += BATCH_SIZE) {

            int end = Math.min(
                    start + BATCH_SIZE,
                    RELATIONSHIP_COUNT
            );

            List<Map<String, Object>> relationships =
                    new ArrayList<>();

            for (int i = start; i < end; i++) {
                int from = random.nextInt(NODE_COUNT);
                int to = random.nextInt(NODE_COUNT);

                relationships.add(Map.of(
                        "from", from,
                        "to", to
                ));
            }

            session.run("""
                    UNWIND $relationships AS row
                    MATCH (a:Person {id: row.from})
                    MATCH (b:Person {id: row.to})
                    CREATE (a)-[:KNOWS]->(b)
                    """,
                    Values.parameters(
                            "relationships",
                            relationships
                    )
            ).consume();
        }

        System.out.println("Relationships loaded");
    }

    private static List<BenchmarkResult> runBenchmarks(
            Session session
    ) {
        System.out.println("\nRunning warm-up...");

        for (int i = 0;
             i < WARMUP_ITERATIONS;
             i++) {

            int nodeId = i % NODE_COUNT;

            runPointLookup(session, nodeId);
            runTraversal(session, nodeId, 1);
            runTraversal(session, nodeId, 2);
            runTraversal(session, nodeId, 3);
            runAggregation(session);
        }

        System.out.println("Warm-up completed");
        System.out.println("\nBenchmark results:");

        List<BenchmarkResult> results =
                new ArrayList<>();

        results.add(benchmark(
                session,
                "point_lookup",
                () -> runPointLookup(
                        session,
                        randomNodeId()
                )
        ));

        results.add(benchmark(
                session,
                "one_hop_traversal",
                () -> runTraversal(
                        session,
                        randomNodeId(),
                        1
                )
        ));

        results.add(benchmark(
                session,
                "two_hop_traversal",
                () -> runTraversal(
                        session,
                        randomNodeId(),
                        2
                )
        ));

        results.add(benchmark(
                session,
                "three_hop_traversal",
                () -> runTraversal(
                        session,
                        randomNodeId(),
                        3
                )
        ));

        results.add(benchmark(
                session,
                "aggregation",
                () -> runAggregation(session)
        ));

        return results;
    }

    private static int randomNodeId() {
        return BENCHMARK_RANDOM.nextInt(NODE_COUNT);
    }

    private static void runPointLookup(
            Session session,
            int nodeId
    ) {
        session.run("""
                MATCH (p:Person {id: $id})
                RETURN p.id AS id
                LIMIT 1
                """,
                Values.parameters("id", nodeId)
        ).consume();
    }

    private static void runTraversal(
            Session session,
            int nodeId,
            int hops
    ) {
        String query = """
                MATCH (p:Person {id: $id})
                      -[:KNOWS*%d]->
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
                MATCH (p:Person)
                RETURN p.groupNumber AS groupNumber,
                       count(*) AS total
                ORDER BY groupNumber
                """).consume();
    }

    private static BenchmarkResult benchmark(
            Session session,
            String benchmarkName,
            Runnable operation
    ) {
        List<Double> latencies =
                new ArrayList<>();

        for (int i = 0;
             i < MEASURED_ITERATIONS;
             i++) {

            long start = System.nanoTime();

            operation.run();

            long end = System.nanoTime();

            double latencyMilliseconds =
                    (end - start) / 1_000_000.0;

            latencies.add(latencyMilliseconds);
        }

        Collections.sort(latencies);

        double p50 = percentile(latencies, 50);
        double p95 = percentile(latencies, 95);
        double min = latencies.get(0);
        double max =
                latencies.get(latencies.size() - 1);

        System.out.printf(
                Locale.US,
                "%n%s%n",
                benchmarkName
        );

        System.out.printf(
                Locale.US,
                "p50: %.3f ms%n",
                p50
        );

        System.out.printf(
                Locale.US,
                "p95: %.3f ms%n",
                p95
        );

        System.out.printf(
                Locale.US,
                "min: %.3f ms%n",
                min
        );

        System.out.printf(
                Locale.US,
                "max: %.3f ms%n",
                max
        );

        return new BenchmarkResult(
                "CognoDB",
                benchmarkName,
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
            return sortedValues.get(lowerIndex);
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
            List<BenchmarkResult> results,
            double loadSeconds,
            double nodeThroughput,
            double relationshipThroughput
    ) throws IOException {

        Path resultsDirectory =
                Path.of("results");

        Files.createDirectories(resultsDirectory);

        Path outputFile =
                resultsDirectory.resolve(
                        "cognodb-results.csv"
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
                    "workload",
                    "iterations",
                    "p50_ms",
                    "p95_ms",
                    "min_ms",
                    "max_ms",
                    "load_seconds",
                    "node_throughput_per_second",
                    "relationship_throughput_per_second"
            });

            for (BenchmarkResult result : results) {
                csvWriter.writeNext(new String[]{
                        result.database(),
                        result.workload(),
                        String.valueOf(
                                result.iterations()
                        ),
                        format(result.p50()),
                        format(result.p95()),
                        format(result.min()),
                        format(result.max()),
                        format(loadSeconds),
                        format(nodeThroughput),
                        format(relationshipThroughput)
                });
            }
        }

        System.out.println(
                "\nResults saved to: " +
                        outputFile.toAbsolutePath()
        );
    }

    private static String format(double value) {
        return String.format(
                Locale.US,
                "%.3f",
                value
        );
    }
}