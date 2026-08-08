package com.example;

import com.falkordb.Driver;
import com.falkordb.FalkorDB;
import com.falkordb.Graph;
import com.falkordb.Record;
import com.falkordb.ResultSet;

import java.io.BufferedWriter;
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

public class FalkorDbPublicDatasetBenchmark {
    private static final int WARMUP_ITERATIONS = 20;
    private static final int MEASURED_ITERATIONS = 100;
    private static final Random RANDOM = new Random(12345);

    private record BenchmarkResult(
            String database,
            String dataset,
            String workload,
            int iterations,
            double p50,
            double p95,
            double min,
            double max) {}

    public static void main(String[] args) throws Exception {
        Driver driver = FalkorDB.driver("localhost", 6379);
        Graph graph = driver.graph("pokec");

        try {
            graph.query("RETURN 1");
            System.out.println("Connected to FalkorDB graph: pokec");

            List<Long> nodeIds = loadNodeIds(graph);
            if (nodeIds.isEmpty()) {
                throw new IllegalStateException(
                        "No PokecUser nodes found in graph pokec");
            }

            System.out.println("Benchmark nodes available: " + nodeIds.size());
            runWarmup(graph, nodeIds);
            System.out.println("Warm-up completed");

            List<BenchmarkResult> results = new ArrayList<>();

            results.add(benchmark(
                    graph, nodeIds, "point_lookup",
                    () -> runPointLookup(graph, randomNodeId(nodeIds))));

            results.add(benchmark(
                    graph, nodeIds, "one_hop_traversal",
                    () -> runTraversal(graph, randomNodeId(nodeIds), 1)));

            results.add(benchmark(
                    graph, nodeIds, "two_hop_traversal",
                    () -> runTraversal(graph, randomNodeId(nodeIds), 2)));

            results.add(benchmark(
                    graph, nodeIds, "three_hop_traversal",
                    () -> runTraversal(graph, randomNodeId(nodeIds), 3)));

            results.add(benchmark(
                    graph, nodeIds, "aggregation",
                    () -> runAggregation(graph)));

            writeResultsToCsv(results);
            System.out.println("Results written to results/falkordb-pokec-results.csv");
        } finally {
            driver.close();
        }
    }

   private static List<Long> loadNodeIds(Graph graph) {
    List<Long> ids = new ArrayList<>();

    long lastId = Long.MIN_VALUE;
    final int batchSize = 5000;

    while (true) {
        Map<String, Object> params = new HashMap<>();
        params.put("lastId", lastId);
        params.put("batchSize", batchSize);

        ResultSet result = graph.query("""
                MATCH (p:PokecUser)
                WHERE p.id > $lastId
                RETURN p.id AS id
                ORDER BY p.id
                LIMIT $batchSize
                """, params);

        int rowsThisBatch = 0;
        long newestId = lastId;

        for (Record record : result) {
            Object value = record.getValue("id");

            if (value instanceof Number number) {
                long id = number.longValue();
                ids.add(id);
                newestId = id;
                rowsThisBatch++;
            }
        }

        if (rowsThisBatch == 0 || newestId == lastId) {
            break;
        }

        lastId = newestId;

        if (rowsThisBatch < batchSize) {
            break;
        }
    }

    return ids;
}

    private static void runWarmup(Graph graph, List<Long> nodeIds) {
        for (int i = 0; i < WARMUP_ITERATIONS; i++) {
            long nodeId = randomNodeId(nodeIds);
            runPointLookup(graph, nodeId);
            runTraversal(graph, nodeId, 1);
            runTraversal(graph, nodeId, 2);
            runTraversal(graph, nodeId, 3);
            runAggregation(graph);
        }
    }

    private static long randomNodeId(List<Long> nodeIds) {
        return nodeIds.get(RANDOM.nextInt(nodeIds.size()));
    }

    private static void runPointLookup(Graph graph, long nodeId) {
        Map<String, Object> params = new HashMap<>();
        params.put("id", nodeId);

        graph.query("""
                MATCH (p:PokecUser {id: $id})
                RETURN p.id AS id
                LIMIT 1
                """, params);
    }

    private static void runTraversal(
            Graph graph, long nodeId, int hops) {
        Map<String, Object> params = new HashMap<>();
        params.put("id", nodeId);

        String query = """
                MATCH (p:PokecUser {id: $id})
                      -[:POKEC_RELATIONSHIP*%d]->
                      (connected)
                RETURN count(connected) AS total
                """.formatted(hops);

        graph.query(query, params);
    }

    private static void runAggregation(Graph graph) {
        graph.query("""
                MATCH (p:PokecUser)
                RETURN count(p) AS totalUsers
                """);
    }

    private static BenchmarkResult benchmark(
            Graph graph,
            List<Long> nodeIds,
            String workload,
            Runnable operation) {
        List<Double> latencies = new ArrayList<>();

        for (int i = 0; i < MEASURED_ITERATIONS; i++) {
            long start = System.nanoTime();
            operation.run();
            long end = System.nanoTime();
            latencies.add((end - start) / 1_000_000.0);
        }

        Collections.sort(latencies);

        double p50 = percentile(latencies, 50);
        double p95 = percentile(latencies, 95);
        double min = latencies.get(0);
        double max = latencies.get(latencies.size() - 1);

        System.out.printf(
                Locale.US,
                "%n%s%n p50: %.3f ms%n p95: %.3f ms%n min: %.3f ms%n max: %.3f ms%n",
                workload, p50, p95, min, max);

        return new BenchmarkResult(
                "FalkorDB",
                "SNAP soc-Pokec subset",
                workload,
                MEASURED_ITERATIONS,
                p50, p95, min, max);
    }

    private static double percentile(
            List<Double> sortedValues, double percentile) {
        if (sortedValues.isEmpty()) {
            return 0.0;
        }

        double position =
                (percentile / 100.0) * (sortedValues.size() - 1);
        int lower = (int) Math.floor(position);
        int upper = (int) Math.ceil(position);

        if (lower == upper) {
            return sortedValues.get(lower);
        }

        double fraction = position - lower;
        return sortedValues.get(lower)
                + fraction * (sortedValues.get(upper)
                - sortedValues.get(lower));
    }

    private static void writeResultsToCsv(
            List<BenchmarkResult> results) throws IOException {
        Path output = Path.of("results", "falkordb-pokec-results.csv");
        Files.createDirectories(output.getParent());

        try (BufferedWriter writer = Files.newBufferedWriter(output)) {
            writer.write(
        "database,dataset,workload,iterations,p50_ms,"
                + "p95_ms,min_ms,max_ms\n");
            for (BenchmarkResult result : results) {
                writer.write(String.format(
                        Locale.US,
                        "%s,%s,%s,%d,%.3f,%.3f,%.3f,%.3f%n",
                        result.database(),
                        result.dataset(),
                        result.workload(),
                        result.iterations(),
                        result.p50(),
                        result.p95(),
                        result.min(),
                        result.max()));
            }
        }
    }
}
