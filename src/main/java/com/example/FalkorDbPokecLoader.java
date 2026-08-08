package com.example;

import com.falkordb.Driver;
import com.falkordb.FalkorDB;
import com.falkordb.Graph;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

public class FalkorDbPokecLoader {

    private static final Path DATASET_PATH =
            Path.of("data", "soc-pokec-relationships.txt");

    private static final int MAX_RELATIONSHIPS = 100_000;
    private static final int BATCH_SIZE = 10;

    private record Edge(long from, long to) {
    }

    public static void main(String[] args) throws Exception {
        if (!Files.exists(DATASET_PATH)) {
            throw new IllegalStateException(
                    "Dataset not found: " +
                            DATASET_PATH.toAbsolutePath()
            );
        }

        System.out.println(
                "Reading public dataset: " +
                        DATASET_PATH.toAbsolutePath()
        );

        List<Edge> edges = readEdges();
        Set<Long> nodeIds = collectNodeIds(edges);

        System.out.println(
                "Selected relationships: " + edges.size()
        );

        System.out.println(
                "Unique nodes: " + nodeIds.size()
        );

        Driver driver = FalkorDB.driver("localhost", 6379);
        Graph graph = driver.graph("pokec");

        try {
            graph.query("RETURN 1");

            System.out.println(
                    "Connected successfully to FalkorDB graph: pokec"
            );

            clearDatabase(graph);
            createIndex(graph);

            long startTime = System.nanoTime();

            loadNodes(graph, nodeIds);
            loadRelationships(graph, edges);

            long endTime = System.nanoTime();

            double elapsedSeconds =
                    (endTime - startTime) / 1_000_000_000.0;

            System.out.printf(
                    "Public dataset loaded in %.3f seconds%n",
                    elapsedSeconds
            );

            System.out.println(
                    "Nodes loaded: " + nodeIds.size()
            );

            System.out.println(
                    "Relationships loaded: " + edges.size()
            );

            System.out.printf(
                    "Relationship throughput: %.2f relationships/second%n",
                    edges.size() / elapsedSeconds
            );

            verifyCounts(graph);

        } finally {
            driver.close();
        }
    }

    private static List<Edge> readEdges()
            throws IOException {

        List<Edge> edges = new ArrayList<>();

        try (BufferedReader reader =
                     Files.newBufferedReader(DATASET_PATH)) {

            String line;

            while ((line = reader.readLine()) != null &&
                    edges.size() < MAX_RELATIONSHIPS) {

                line = line.trim();

                if (line.isEmpty() ||
                        line.startsWith("#")) {
                    continue;
                }

                String[] parts = line.split("\\s+");

                if (parts.length < 2) {
                    continue;
                }

                try {
                    long from = Long.parseLong(parts[0]);
                    long to = Long.parseLong(parts[1]);

                    if (from != to) {
                        edges.add(new Edge(from, to));
                    }

                } catch (NumberFormatException ignored) {
                    // Ignore invalid rows.
                }
            }
        }

        if (edges.size() < MAX_RELATIONSHIPS) {
            throw new IllegalStateException(
                    "Only " + edges.size() +
                            " valid relationships were found"
            );
        }

        return edges;
    }

    private static Set<Long> collectNodeIds(
            List<Edge> edges
    ) {
        Set<Long> nodeIds = new HashSet<>();

        for (Edge edge : edges) {
            nodeIds.add(edge.from());
            nodeIds.add(edge.to());
        }

        return nodeIds;
    }

    private static void clearDatabase(
            Graph graph
    ) {
        System.out.println(
                "Clearing FalkorDB graph..."
        );

        graph.query("""
                MATCH (n)
                DETACH DELETE n
                """);

        System.out.println(
                "FalkorDB graph cleared"
        );
    }

    private static void createIndex(
            Graph graph
    ) {
        try {
            graph.query("""
                    CREATE INDEX FOR (p:PokecUser) ON (p.id)
                    """);

            System.out.println(
                    "PokecUser index is online"
            );

        } catch (Exception e) {
            System.out.println(
                    "Index creation skipped or already exists"
            );
        }
    }

    private static void loadNodes(
            Graph graph,
            Set<Long> nodeIds
    ) {
        List<Long> batch = new ArrayList<>();
        int loaded = 0;

        for (Long nodeId : nodeIds) {
            batch.add(nodeId);

            if (batch.size() == BATCH_SIZE) {
                insertNodeBatch(graph, batch);

                loaded += batch.size();
                batch.clear();
            }
        }

        if (!batch.isEmpty()) {
            insertNodeBatch(graph, batch);
            loaded += batch.size();
        }

        System.out.println(
                "Pokec nodes loaded: " + loaded
        );
    }

    private static void insertNodeBatch(
            Graph graph,
            List<Long> nodes
    ) {
        StringBuilder query = new StringBuilder();

        query.append("UNWIND [");

        for (int i = 0; i < nodes.size(); i++) {
            if (i > 0) {
                query.append(",");
            }

            query.append("{id:")
                    .append(nodes.get(i))
                    .append("}");
        }

        query.append("""
                ] AS row
                CREATE (p:PokecUser {id: row.id})
                """);

        graph.query(query.toString());
    }

    private static void loadRelationships(
            Graph graph,
            List<Edge> edges
    ) {
        List<Edge> batch = new ArrayList<>();
        int loaded = 0;

        for (Edge edge : edges) {
            batch.add(edge);

            if (batch.size() == BATCH_SIZE) {
                insertRelationshipBatch(graph, batch);

                loaded += batch.size();
                batch.clear();

                if (loaded % 10_000 == 0) {
                    System.out.println(
                            "Relationships loaded: " + loaded
                    );
                }
            }
        }

        if (!batch.isEmpty()) {
            insertRelationshipBatch(graph, batch);
            loaded += batch.size();
        }

        System.out.println(
                "Pokec relationships loaded: " + loaded
        );
    }

    private static void insertRelationshipBatch(
            Graph graph,
            List<Edge> relationships
    ) {
        StringBuilder query = new StringBuilder();

        query.append("UNWIND [");

        for (int i = 0; i < relationships.size(); i++) {
            if (i > 0) {
                query.append(",");
            }

            Edge edge = relationships.get(i);

            query.append("{from:")
                    .append(edge.from())
                    .append(",to:")
                    .append(edge.to())
                    .append("}");
        }

        query.append("""
                ] AS row
                MATCH (a:PokecUser {id: row.from})
                MATCH (b:PokecUser {id: row.to})
                CREATE (a)-[:POKEC_RELATIONSHIP]->(b)
                """);

        graph.query(query.toString());
    }

    private static void verifyCounts(
            Graph graph
    ) {
        System.out.println(
                "Verifying FalkorDB counts..."
        );

        graph.query("""
                MATCH (n:PokecUser)
                RETURN count(n)
                """);

        graph.query("""
                MATCH ()-[r:POKEC_RELATIONSHIP]->()
                RETURN count(r)
                """);

        System.out.println(
                "Count verification queries completed"
        );
    }
}