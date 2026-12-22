# Neo4j Pulse - Neo4j Metrics Exporter

A lightweight Kotlin application that bridges the monitoring gap between Neo4j Community Edition and Prometheus by exposing JVM and Neo4j database metrics in Prometheus-compatible format.

Neo4j Pulse has no affiliation with either Neo4j USA or Neo4j Sweden.

## Overview

Neo4j Community Edition lacks built-in metrics export capabilities (available only in Enterprise Edition via CSV files and Prometheus endpoints). This project solves that limitation by leveraging Cypher queries to extract metrics directly from Neo4j's JMX interface and APOC procedures, then exposing them through a standard Prometheus scrape endpoint.

## Why This Project?

- **Community Edition Support**: Get comprehensive metrics without requiring Enterprise Edition
- **Prometheus Integration**: Native support for modern monitoring stacks
- **Zero Neo4j Configuration**: No need to modify Neo4j settings or install additional plugins beyond APOC
- **Comprehensive Coverage**: Monitors both JVM performance and Neo4j database internals

## What It Monitors

### JVM Metrics (via `dbms.queryJmx`)
- **Memory**: Heap and non-heap usage, committed, max values
- **Garbage Collection**: Collection counts and time for all GC types
- **Threading**: Active threads, daemon threads, thread allocation
- **CPU**: Process and system CPU load
- **Operating System**: Physical memory, available processors

### Neo4j Database Metrics (via APOC & DBMS procedures)
- **Store Statistics**: Node store, relationship store, property store sizes
- **Transaction Activity**: Active, committed (read/write), and rolled-back transactions
- **Query Activity**: Open transactions by status and the age of the oldest transaction
- **Database Size**: Total node count, relationship count, labels, relationship types

## How It Works

The exporter connects to your Neo4j database and executes several Cypher queries:

1. **`CALL dbms.queryJmx("java.lang:*")`** - Retrieves JVM metrics from the JMX interface
2. **`CALL apoc.monitor.store()`** - Gets store file sizes
3. **`CALL apoc.monitor.tx()`** - Collects transaction statistics
4. **`SHOW TRANSACTIONS`** - The `neo4j_active_queries_*` metrics count open transactions in the monitored database, including those between statements. The exporter's own transactions are excluded.
5. **`CALL apoc.meta.stats()`** - Retrieves database cardinality statistics

These metrics are parsed, transformed into Prometheus format, and exposed on port 4242 at the `/` endpoint for Prometheus to scrape.


## Quick Start

### Using Docker (Recommended)
TBD

### Using Docker Compose (Full Stack) 
TBD

### Building from Source

```bash
./gradlew build
./gradlew run
```

### Running Tests

```bash
./gradlew test                                        # unit tests
./gradlew integrationTestNeo4j5_26                    # against a real Neo4j 5.26 (requires Docker)
./gradlew integrationTest --configuration-cache       # all supported Neo4j versions, in parallel
```

## Configuration

### Environment Variables
- `NEO4J_URI` - Neo4j connection URI (default: `bolt://localhost:7687`)
- `NEO4J_USERNAME` - Database username (default: `neo4j`)
- `NEO4J_PASSWORD` - Database password (default: `password`)
- `NEO4J_DATABASE` - Target database (default: `neo4j`)

### Configuration File
Alternatively, create a `config.yml` file:

```yaml
neo4j:
  uri: bolt://localhost:7687
  username: neo4j
  password: your-password
  database: neo4j
```

## Prerequisites

- **Neo4j Community Edition 4.4 or 5.x** with APOC installed for wider metric coverage:
  - 4.4: `apoc`
  - 5.x: `apoc` and `apoc-extended` (store and transaction metrics use `apoc.monitor.*`, which is not part of APOC Core)
- **Java 23 or higher** (for building/running)
- **Docker** (optional, for containerized deployment)

## Endpoints

- `http://localhost:4242/metrics` - Prometheus metrics endpoint (also available at `/` for backward compatibility; includes `neo4j_up`, `neo4j_scrape_duration_seconds`, and per-collector scrape metrics)
- `http://localhost:4242/health` - Health check endpoint (verifies Neo4j connectivity; returns `200 OK` or `503 Service Unavailable`)
- `http://localhost:4242/health/live` - Liveness probe (always returns `200 OK` while the exporter is running)
- `http://localhost:4242/health/ready` - Readiness probe (verifies Neo4j connectivity)
- `http://localhost:4242/info` - Service information

## Example Metrics

```prometheus
# JVM Memory & GC
jvm_memory_bytes_used{area="heap"} 819429440
jvm_memory_bytes_committed{area="heap"} 8589934592
jvm_memory_bytes_max{area="heap"} 8589934592
jvm_gc_collection_count_total{gc="G1 Young Generation"} 42
jvm_gc_collection_seconds_total{gc="G1 Young Generation"} 1.235

# Neo4j Database
neo4j_nodes_total{database="neo4j"} 1500000
neo4j_nodes_by_label{database="neo4j",label="Person"} 500000
neo4j_relationships_total{database="neo4j"} 3200000
neo4j_transactions_active{database="neo4j"} 5
neo4j_active_queries_total{database="neo4j"} 2
neo4j_active_queries_by_status{database="neo4j",status="running"} 2
neo4j_active_queries_max_elapsed_seconds{database="neo4j"} 0.042

# Store Sizes
neo4j_store_total_size_bytes{database="neo4j"} 2147483648
neo4j_store_node_store_size_bytes{database="neo4j"} 524288000

# Transaction Totals
neo4j_transactions_committed_total{database="neo4j"} 605000
neo4j_transactions_opened_total{database="neo4j"} 605012
neo4j_transactions_rolled_back_total{database="neo4j"} 12
```

## Use Cases

- **Performance Monitoring**: Track memory usage, GC pressure, and query activity
- **Capacity Planning**: Monitor database growth and resource utilization
- **Troubleshooting**: Identify lock contention, long-running queries, and transaction bottlenecks
- **Alerting**: Set up Prometheus alerts for critical metrics
- **SLA Compliance**: Track uptime and performance metrics


## License
Apache 2.0 License. See `LICENSE` file for details.

## Contributing
Contributions are welcome! Please feel free to submit issues or pull requests.

---

**Note**: This exporter requires the APOC plugin (on Neo4j 5.x also APOC Extended) to be installed and enabled in your Neo4j instance for full functionality. JVM metrics are available without APOC, but Neo4j-specific metrics (store, transactions) require APOC procedures.
