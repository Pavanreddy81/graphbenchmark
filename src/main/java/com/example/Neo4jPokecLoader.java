package com.example;

import org.neo4j.driver.AuthTokens;
import org.neo4j.driver.Driver;
import org.neo4j.driver.GraphDatabase;
import org.neo4j.driver.Session;
import org.neo4j.driver.SessionConfig;
import org.neo4j.driver.Values;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class Neo4jPokecLoader {

    private static final Path DATASET_PATH =
            Path.of("data", "soc-pokec-relationships.txt");

    private static final int MAX_RELATIONSHIPS = 100_000;
    private static final int BATCH_SIZE = 100;

    private record Edge(long from, long to) {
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

        List<Edge> edges =
                readEdges();

        Set<Long> nodeIds =
                collectNodeIds(edges);

        System.out.println(
                "Selected relationships: " +
                        edges.size()
        );

        System.out.println(
                "Unique nodes: " +
                        nodeIds.size()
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
                clearDatabase(session);
                createIndex(session);

                long startTime =
                        System.nanoTime();

                loadNodes(session, nodeIds);
                loadRelationships(session, edges);

                long endTime =
                        System.nanoTime();

                double elapsedSeconds =
                        (endTime - startTime) /
                                1_000_000_000.0;

                System.out.printf(
                        "Public dataset loaded in %.3f seconds%n",
                        elapsedSeconds
                );

                System.out.println(
                        "Nodes loaded: " +
                                nodeIds.size()
                );

                System.out.println(
                        "Relationships loaded: " +
                                edges.size()
                );

                System.out.printf(
                        "Relationship throughput: %.2f relationships/second%n",
                        edges.size() / elapsedSeconds
                );
            }
        }
    }

    private static List<Edge> readEdges()
            throws IOException {

        List<Edge> edges =
                new ArrayList<>();

        try (
                BufferedReader reader =
                        Files.newBufferedReader(DATASET_PATH)
        ) {
            String line;

            while (
                    (line = reader.readLine()) != null &&
                    edges.size() < MAX_RELATIONSHIPS
            ) {
                line = line.trim();

                if (line.isEmpty() ||
                        line.startsWith("#")) {
                    continue;
                }

                String[] parts =
                        line.split("\\s+");

                if (parts.length < 2) {
                    continue;
                }

                try {
                    long from =
                            Long.parseLong(parts[0]);

                    long to =
                            Long.parseLong(parts[1]);

                    if (from == to) {
                        continue;
                    }

                    edges.add(new Edge(from, to));

                } catch (NumberFormatException ignored) {
                    // Ignore invalid lines.
                }
            }
        }

        if (edges.size() < MAX_RELATIONSHIPS) {
            throw new IllegalStateException(
                    "Only " +
                            edges.size() +
                            " valid relationships were found"
            );
        }

        return edges;
    }

    private static Set<Long> collectNodeIds(
            List<Edge> edges
    ) {
        Set<Long> nodeIds =
                new HashSet<>();

        for (Edge edge : edges) {
            nodeIds.add(edge.from());
            nodeIds.add(edge.to());
        }

        return nodeIds;
    }

    private static void clearDatabase(
            Session session
    ) {
        System.out.println(
                "Clearing benchmark database..."
        );

        session.run("""
                MATCH (n)
                DETACH DELETE n
                """).consume();

        System.out.println(
                "Benchmark database cleared"
        );
    }
private static void createIndex(
        Session session
) {
    session.run("""
            CREATE INDEX pokec_id_index IF NOT EXISTS
            FOR (p:PokecUser)
            ON (p.id)
            """).consume();

    session.run("""
            CALL db.awaitIndexes(300)
            """).consume();

    System.out.println(
            "PokecUser index is online"
    );
}

    private static void loadNodes(
            Session session,
            Set<Long> nodeIds
    ) {
        List<Map<String, Object>> batch =
                new ArrayList<>();

        int loaded = 0;

        for (Long nodeId : nodeIds) {
            batch.add(Map.of(
                    "id", nodeId
            ));

            if (batch.size() == BATCH_SIZE) {
                insertNodeBatch(session, batch);

                loaded += batch.size();
                batch.clear();
            }
        }

        if (!batch.isEmpty()) {
            insertNodeBatch(session, batch);
            loaded += batch.size();
        }

        System.out.println(
                "Pokec nodes loaded: " +
                        loaded
        );
    }

    private static void insertNodeBatch(
            Session session,
            List<Map<String, Object>> nodes
    ) {
        session.run("""
                UNWIND $nodes AS row
                CREATE (p:PokecUser {
                    id: row.id
                })
                """,
                Values.parameters("nodes", nodes)
        ).consume();
    }

    private static void loadRelationships(
            Session session,
            List<Edge> edges
    ) {
        List<Map<String, Object>> batch =
                new ArrayList<>();

        int loaded = 0;

        for (Edge edge : edges) {
            batch.add(Map.of(
                    "from", edge.from(),
                    "to", edge.to()
            ));

            if (batch.size() == BATCH_SIZE) {
                insertRelationshipBatch(
                        session,
                        batch
                );

                loaded += batch.size();
                batch.clear();

                if (loaded % 10_000 == 0) {
                    System.out.println(
                            "Relationships loaded: " +
                                    loaded
                    );
                }
            }
        }

        if (!batch.isEmpty()) {
            insertRelationshipBatch(
                    session,
                    batch
            );

            loaded += batch.size();
        }

        System.out.println(
                "Pokec relationships loaded: " +
                        loaded
        );
    }

    private static void insertRelationshipBatch(
            Session session,
            List<Map<String, Object>> relationships
    ) {
        session.run("""
                UNWIND $relationships AS row
                MATCH (a:PokecUser {id: row.from})
                MATCH (b:PokecUser {id: row.to})
                CREATE (a)-[:POKEC_RELATIONSHIP]->(b)
                """,
                Values.parameters(
                        "relationships",
                        relationships
                )
        ).consume();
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
