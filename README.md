# RisingWave Sink Connector Pipeline

> Transform streaming data in RisingWave and deliver results to external systems (databases, search engines, message queues, data warehouses) through sink connectors.

## Overview

### What is this?

This project provides a structured, runnable pipeline for building streaming data delivery workflows with [RisingWave](https://github.com/risingwavelabs/risingwave). It takes data from a streaming source (like Kafka), transforms it using SQL materialized views, and continuously delivers the results to one or more downstream systems such as PostgreSQL, Elasticsearch, Redis, ClickHouse, Kafka, or MySQL.

### Why use this?

When you need to move real-time data from a message broker to a downstream system, you typically have to write custom consumers, handle delivery semantics, manage state, and deal with failures. RisingWave handles all of this through SQL-based sink connectors. This pipeline codifies the standard six-step pattern so you can deploy, configure, and verify a complete data delivery workflow without reinventing the plumbing.

### When to use this?

Use this when you need to:
- Continuously deliver transformed streaming data to an external database or service
- Maintain a synchronized replica of aggregated/filtered data in a target system
- Build real-time search indexes from streaming event data
- Fan out processed events to multiple downstream systems

**Example use cases:**
- Streaming user behavior events from Kafka to Elasticsearch for real-time search
- Maintaining aggregated metrics in PostgreSQL from a high-throughput event stream
- Replicating filtered CDC data to ClickHouse for analytics dashboards
- Publishing enriched events back to Kafka topics for downstream consumers

---

## Quick Start

### Prerequisites

- Python 3.10+
- Docker and Docker Compose (for deploying RisingWave and target systems)
- `psql` client (PostgreSQL CLI) for executing SQL against RisingWave

### Installation

```bash
git clone https://github.com/leeroopedia/workflow-risingwavelabs-risingwave-sink-connector-pipeline.git
cd workflow-risingwavelabs-risingwave-sink-connector-pipeline
pip install -r requirements.txt
```

### Basic Usage

**1. Start RisingWave and a PostgreSQL target:**

```bash
docker compose -f docker/docker-compose.yml up -d
```

Wait for services to become healthy (RisingWave on port 4566, PostgreSQL on port 5432).

**2. Run the SQL pipeline steps manually:**

```bash
# Create streaming source
psql -h localhost -p 4566 -d dev -U root -f sql/sources/create_source.sql

# Create materialized views
psql -h localhost -p 4566 -d dev -U root -f sql/materialized_views/create_mv.sql

# Create sink connector
psql -h localhost -p 4566 -d dev -U root -f sql/sinks/create_sink.sql
```

**3. Verify data delivery:**

```bash
python scripts/verify_sink.py --target postgres --table bhv_target --min-rows 1
```

**Or run the full pipeline programmatically:**

```bash
python scripts/run_pipeline.py \
    --config config/pipeline_config.yaml \
    --compose-file docker/docker-compose.yml \
    --sql-dir sql
```

---

## Project Structure

```
workflow-risingwavelabs-risingwave-sink-connector-pipeline/
├── README.md
├── requirements.txt
├── .gitignore
├── config/
│   └── pipeline_config.yaml         # Pipeline and connector defaults
├── src/
│   ├── __init__.py
│   ├── connectors/                   # Sink connector definitions
│   │   ├── __init__.py
│   │   ├── base.py                   # SinkConnectorConfig data model
│   │   └── registry.py              # Connector registry (factory pattern)
│   ├── pipeline/                     # Pipeline orchestration
│   │   ├── __init__.py
│   │   └── executor.py              # Six-step PipelineExecutor
│   ├── validation/                   # Data delivery verification
│   │   ├── __init__.py
│   │   └── checker.py               # Target-specific verification checks
│   └── utils/                        # Shared utilities
│       ├── __init__.py
│       ├── sql.py                    # SQL execution via psql
│       └── docker.py                # Docker Compose management
├── sql/                              # SQL files for each pipeline step
│   ├── sources/
│   │   └── create_source.sql        # Step 3: streaming source definition
│   ├── materialized_views/
│   │   └── create_mv.sql            # Step 4: transformation logic
│   └── sinks/
│       └── create_sink.sql          # Step 5: sink connector definition
├── scripts/                          # CLI entry points
│   ├── run_pipeline.py              # Full pipeline execution
│   ├── generate_sink_sql.py         # Generate CREATE SINK SQL for any connector
│   └── verify_sink.py              # Verify data delivery to target
├── docker/
│   ├── docker-compose.yml           # RisingWave + PostgreSQL target
│   └── init-target.sql              # Target database schema
├── examples/                         # Sink SQL examples for each connector
│   ├── elasticsearch_sink.sql
│   ├── kafka_sink.sql
│   ├── redis_sink.sql
│   ├── clickhouse_sink.sql
│   └── mysql_sink.sql
└── tests/
    └── test_connectors.py           # Unit tests for connector configs
```

**Why this structure?** This is a data processing pipeline, so the repository is organized around the pipeline's concerns: connector configuration (`src/connectors/`), orchestration (`src/pipeline/`), verification (`src/validation/`), and the SQL artifacts that define each step (`sql/`). The separation between Python orchestration code and SQL files makes it easy to modify the streaming logic without touching the pipeline framework.

---

## Configuration

The pipeline is configured via `config/pipeline_config.yaml`. This file defines connection parameters for RisingWave and all supported sink targets.

### Key Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `risingwave.host` | RisingWave frontend host | `localhost` |
| `risingwave.port` | RisingWave frontend port | `4566` |
| `risingwave.database` | Target database | `dev` |
| `risingwave.user` | Database user | `root` |
| `source.connector` | Source connector type | `datagen` |
| `source.datagen.rows_per_second` | Datagen throughput | `10` |
| `pipeline.service_startup_wait` | Seconds to wait after deploy | `40` |
| `pipeline.step_interval` | Seconds between pipeline steps | `10` |
| `pipeline.sink_decouple` | Enable sink decoupling | `false` |

### Sink-Specific Parameters

Each sink connector has its own section under `sinks:`. See the [config file](config/pipeline_config.yaml) for the full list, or use the SQL generation tool:

```bash
python scripts/generate_sink_sql.py --connector postgres --help
```

---

## Detailed Usage

### Step-by-Step Guide

The pipeline follows six sequential steps, matching RisingWave's standard integration test pattern:

| Step | Description | SQL File |
|------|-------------|----------|
| 1. Deploy | Start RisingWave and target system via Docker Compose | `docker/docker-compose.yml` |
| 2. Prepare Target | Create tables/indexes in the target system | `docker/init-target.sql` |
| 3. Create Source | Register a streaming data source in RisingWave | `sql/sources/create_source.sql` |
| 4. Define MVs | Create materialized views for transformation | `sql/materialized_views/create_mv.sql` |
| 5. Create Sink | Connect a materialized view to the target system | `sql/sinks/create_sink.sql` |
| 6. Verify | Check that data arrived in the target | `scripts/verify_sink.py` |

### Generating Sink SQL

Instead of writing `CREATE SINK` SQL by hand, generate it for any supported connector:

```bash
# PostgreSQL
python scripts/generate_sink_sql.py --connector postgres --sink-name my_pg_sink --source bhv_mv

# Elasticsearch
python scripts/generate_sink_sql.py --connector elasticsearch --sink-name es_sink --source bhv_mv \
    --set index=user_events

# Kafka
python scripts/generate_sink_sql.py --connector kafka --sink-name kafka_out --source bhv_mv \
    --set topic=processed_events
```

### Supported Sink Connectors

| Connector | Mode | Key Parameters |
|-----------|------|----------------|
| **PostgreSQL** (JDBC) | upsert, append-only | `jdbc.url`, `user`, `password`, `table.name` |
| **MySQL** (JDBC) | upsert, append-only | `jdbc.url`, `user`, `password`, `table.name` |
| **Elasticsearch** | upsert | `url`, `index`, `username`, `password` |
| **Redis** | append-only | `redis.url`, FORMAT PLAIN ENCODE JSON/TEMPLATE |
| **ClickHouse** | append-only | `clickhouse.url`, `clickhouse.database`, `clickhouse.table` |
| **Kafka** | append-only | `properties.bootstrap.server`, `topic` |

See the `examples/` directory for complete SQL examples for each connector.

### Switching Target Systems

To use a different target system:

1. Add the target service to `docker/docker-compose.yml`
2. Create appropriate target schemas (tables, indexes, etc.)
3. Copy and modify one of the example SQL files from `examples/`
4. Place your custom sink SQL in `sql/sinks/create_sink.sql`

---

## Development

### Running Tests

```bash
python tests/test_connectors.py
```

Or with pytest:

```bash
pip install pytest
pytest tests/
```

### Code Style

The project follows standard Python conventions. Format with:

```bash
pip install black
black src/ scripts/ tests/
```

---

## References

- [RisingWave GitHub Repository](https://github.com/risingwavelabs/risingwave)
- [RisingWave Documentation](https://docs.risingwave.com)
- [Sink Connectors Overview](https://docs.risingwave.com/deliver/overview)
- [RisingWave Docker Deployment](https://github.com/risingwavelabs/risingwave/tree/main/docker)

---

## License

This project is provided for educational and reference purposes. RisingWave is licensed under the [Apache License 2.0](https://github.com/risingwavelabs/risingwave/blob/main/LICENSE).
