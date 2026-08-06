# Graph Database Cloud Benchmark

This project benchmarks CognoDB Cloud using the official Neo4j Java Driver.

## Project status

The current implementation benchmarks:

- Data loading
- Point lookup
- 1-hop traversal
- 2-hop traversal
- 3-hop traversal
- Aggregation

## Technology

- Java 21
- Maven
- Neo4j Java Driver
- OpenCSV
- CognoDB Cloud
- Windows PowerShell

## Current dataset

The current test uses a deterministic synthetic dataset.

- Nodes: 10,000
- Relationships: 100,000
- Node label: `Person`
- Relationship type: `KNOWS`
- Node batch size: 1,000
- Relationship batch size: 1,000

The synthetic dataset is currently used to validate the benchmark harness. A public dataset will be used for the final comparison.

## Database setup

CognoDB is accessed through environment variables:

```powershell
$env:COGNODB_URI = "your-cognodb-uri"
$env:COGNODB_USER = "cognodb"
$env:COGNODB_PASSWORD = "your-password"
```

Credentials are not stored in the source code or repository.

## Benchmark methodology

Before every benchmark run:

1. Existing benchmark data is removed.
2. The index on `Person.id` is created.
3. Nodes are loaded in batches.
4. Relationships are loaded in batches.
5. Warm-up queries are executed.
6. Measurement queries are executed.

## Query workloads

### Point lookup

```cypher
MATCH (p:Person {id: $id})
RETURN p.id
LIMIT 1
```

### 1-hop traversal

```cypher
MATCH (p:Person {id: $id})-[:KNOWS*1]->(connected)
RETURN count(connected)
```

### 2-hop traversal

```cypher
MATCH (p:Person {id: $id})-[:KNOWS*2]->(connected)
RETURN count(connected)
```

### 3-hop traversal

```cypher
MATCH (p:Person {id: $id})-[:KNOWS*3]->(connected)
RETURN count(connected)
```

### Aggregation

```cypher
MATCH (p:Person)
RETURN p.groupNumber, count(*)
ORDER BY p.groupNumber
```

## Measurement settings

- Warm-up iterations: 20
- Measured iterations per workload: 100
- Reported metrics: minimum, p50, p95, and maximum latency
- Latency type: end-to-end client-observed latency
- Client model: sequential client
- Index: `Person.id`

## CognoDB results

Results are saved in:

```text
results/cognodb-results.csv
results/cognodb-run-2.csv
results/cognodb-run-3.csv
```

## Current limitations

The current implementation has the following limitations:

- The dataset is synthetic.
- Only CognoDB has been tested.
- The workload currently uses one sequential client.
- Concurrent read/write testing has not yet been added.
- Four additional graph databases have not yet been benchmarked.
- Resource usage information has not yet been collected.

## Planned work

- Add concurrent read/write workloads.
- Use a public dataset with at least 100,000 relationships.
- Benchmark at least four additional graph databases.
- Document instance resources and regions.
- Add comparison tables and charts.
- Analyze latency, throughput, and resource differences.

## Reproducibility

From the project directory, set the environment variables and run:

```powershell
mvn clean compile exec:java
```

The benchmark output is printed to the console and written to the `results` directory.

## Concurrent workload results

The concurrent workload ran for 30 seconds at each client level.

The workload used an approximate 80% read and 20% write mix.

| Clients | Successful operations | Failed operations | Queries/second |
|---:|---:|---:|---:|
| 1 | 67 | 0 | 2.220 |
| 10 | 686 | 0 | 21.691 |
| 40 | 3,484 | 0 | 112.696 |

The concurrency benchmark reported zero failed operations in this run.

Latency was measured from the Java client and includes the network round trip to CognoDB Cloud.