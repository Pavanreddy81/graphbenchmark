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
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.Base64;

public class ArangoDbPokecLoader {
    private static final Path DATASET =
            Path.of("data", "soc-pokec-relationships.txt");

    private static final String BASE =
            "http://localhost:8529/_db/pokec/_api/document/";

    private static final String USERS = "pokec_users";
    private static final String RELATIONSHIPS =
            "pokec_relationships";

    private static final int MAX_RELATIONSHIPS = 100_000;
    private static final int BATCH_SIZE = 500;

    private static final HttpClient CLIENT =
            HttpClient.newHttpClient();

    private static final String AUTH =
            "Basic " + Base64.getEncoder().encodeToString(
                    "root:test123".getBytes(StandardCharsets.UTF_8));

    private record Edge(long from, long to) {}

    public static void main(String[] args) throws Exception {
        List<Edge> edges = readEdges();
        Set<Long> nodeIds = new LinkedHashSet<>();

        for (Edge edge : edges) {
            nodeIds.add(edge.from());
            nodeIds.add(edge.to());
        }

        System.out.println("Selected relationships: " + edges.size());
        System.out.println("Unique nodes: " + nodeIds.size());

        long start = System.nanoTime();

        loadNodes(nodeIds);
        loadRelationships(edges);

        double seconds =
                (System.nanoTime() - start) / 1_000_000_000.0;

        System.out.printf(
                "ArangoDB dataset loaded in %.3f seconds%n",
                seconds);

        System.out.println("Nodes loaded: " + nodeIds.size());
        System.out.println("Relationships loaded: " + edges.size());

        System.out.printf(
                "Node throughput: %.2f nodes/second%n",
                nodeIds.size() / seconds);

        System.out.printf(
                "Relationship throughput: %.2f relationships/second%n",
                edges.size() / seconds);

        verifyCounts();
    }

    private static List<Edge> readEdges() throws IOException {
        List<Edge> edges = new ArrayList<>();

        try (BufferedReader reader = Files.newBufferedReader(DATASET)) {
            String line;

            while ((line = reader.readLine()) != null
                    && edges.size() < MAX_RELATIONSHIPS) {
                line = line.trim();

                if (line.isEmpty() || line.startsWith("#")) {
                    continue;
                }

                String[] parts = line.split("\\s+");

                if (parts.length >= 2) {
                    edges.add(new Edge(
                            Long.parseLong(parts[0]),
                            Long.parseLong(parts[1])));
                }
            }
        }

        return edges;
    }

    private static void loadNodes(Set<Long> nodeIds)
            throws IOException, InterruptedException {
        List<String> batch = new ArrayList<>();

        for (long id : nodeIds) {
            batch.add(String.format(
                    "{\"_key\":\"%d\",\"id\":%d}", id, id));

            if (batch.size() == BATCH_SIZE) {
                importBatch(USERS, batch);
                batch.clear();
            }
        }

        if (!batch.isEmpty()) {
            importBatch(USERS, batch);
        }
    }

    private static void loadRelationships(List<Edge> edges)
            throws IOException, InterruptedException {
        List<String> batch = new ArrayList<>();

        for (Edge edge : edges) {
            batch.add(String.format(
                    "{\"_from\":\"%s/%d\",\"_to\":\"%s/%d\"}",
                    USERS, edge.from(), USERS, edge.to()));

            if (batch.size() == BATCH_SIZE) {
                importBatch(RELATIONSHIPS, batch);
                batch.clear();
            }
        }

        if (!batch.isEmpty()) {
            importBatch(RELATIONSHIPS, batch);
        }
    }

    private static void importBatch(
            String collection,
            List<String> documents)
            throws IOException, InterruptedException {
        String body = "[" + String.join(",", documents) + "]";

        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(BASE + collection
                        + "?type=complete"))
                .header("Authorization", AUTH)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();

        HttpResponse<String> response =
                CLIENT.send(request,
                        HttpResponse.BodyHandlers.ofString());

        if (response.statusCode() / 100 != 2) {
            throw new IOException(
                    "ArangoDB import failed: HTTP "
                            + response.statusCode()
                            + " " + response.body());
        }
    }

    private static void verifyCounts()
            throws IOException, InterruptedException {
        System.out.println("Verifying ArangoDB counts...");

        System.out.println(
                countCollection(USERS) + " documents in " + USERS);

        System.out.println(
                countCollection(RELATIONSHIPS)
                        + " documents in " + RELATIONSHIPS);
    }

    private static String countCollection(
            String collection)
            throws IOException, InterruptedException {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(
                        "http://localhost:8529/_db/pokec/_api/collection/"
                                + collection + "/count"))
                .header("Authorization", AUTH)
                .GET()
                .build();

        HttpResponse<String> response =
                CLIENT.send(request,
                        HttpResponse.BodyHandlers.ofString());

        return response.body();
    }
}