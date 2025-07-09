# Connection Tester

A tool for testing database connections and emitting metrics to DataDog StatsD. Supports both PostgreSQL and ClickHouse databases with custom probe queries.

## Features

- **Multiple Database Support**: Test connections to PostgreSQL and ClickHouse databases
- **Custom Probe Queries**: Specify custom SQL queries instead of the default `SELECT 1`
- **Persistent Connections**: Option to keep connections open between tests for better performance
- **Configuration File Support**: Define multiple connections in a YAML file
- **Metrics Emission**: Send connection and query latency metrics to DataDog StatsD
- **Systemd Integration**: Generate systemd services for continuous monitoring
- **Backward Compatibility**: Works with existing PostgreSQL-only deployments

## Installation

```bash
go build -o conntester cmd/conntester/*.go
```

For x86_64 Linux (Debian containers):
```bash
./build.sh
```

## Usage

### Command Line (Single Connection)

Test a PostgreSQL connection:
```bash
./conntester -uri "postgres://user:pass@host:5432/db" -repeat 5
```

Test a ClickHouse connection with custom query:
```bash
./conntester -uri "clickhouse://user:pass@host:9000/db" -type clickhouse -query "SELECT count(*) FROM system.parts" -repeat 10
```

Use persistent connection mode:
```bash
./conntester -uri "postgres://user:pass@host:5432/db" -persistent -repeat 1
```

### Configuration File (Multiple Connections)

Create a configuration file (see `conntester-config-example.yaml`):

```yaml
connections:
  - name: postgres-prod
    uri: postgres://user:pass@host:5432/db
    type: postgres
    query: "SELECT 1"
    interval: 10s
    timeout: 5s
    persistent: false

  - name: clickhouse-metrics
    uri: clickhouse://user:pass@host:9000/metrics
    type: clickhouse
    query: "SELECT count(*) FROM metrics"
    interval: 30s
    timeout: 10s
    persistent: true
```

Run with configuration:
```bash
./conntester -config config.yaml -connection postgres-prod
```

## Configuration Options

### Connection Fields

- `name`: Unique identifier for the connection
- `uri`: Database connection string
- `type`: Database type (`postgres` or `clickhouse`), defaults to `postgres`
- `query`: SQL query to execute, defaults to `SELECT 1`
- `interval`: Test interval (e.g., `10s`, `1m`, `0.5s`)
- `timeout`: Connection timeout (e.g., `5s`, `30s`)
- `persistent`: Keep connection open between tests (boolean)

### Command Line Flags

- `-config`: Path to configuration file
- `-connection`: Connection name from config file
- `-uri`: Database connection URI (for single connection mode)
- `-type`: Database type: postgres or clickhouse
- `-query`: Query to execute for testing
- `-timeout`: Connection timeout in seconds
- `-repeat`: Repeat delay in seconds
- `-persistent`: Keep connection open between tests
- `-statsd`: StatsD server address
- `-tags`: Custom tags in format k:v,k:v

## Metrics

The tool emits the following metrics to StatsD:

- `chalk.conntester.attempt_count`: Count of connection attempts
- `chalk.conntester.duration`: Connection establishment latency
- `chalk.conntester.test_query_duration`: Query execution latency

Each metric includes tags:
- `status`: success/failure/query_failure
- `connection`: Connection name (when using config file)
- `db_type`: Database type (postgres/clickhouse)
- Custom tags provided via `-tags` flag

## Systemd Integration

Generate systemd services for all connections in a config file:

```bash
sudo ./conntester-systemd-generator.sh aws  # or 'gcp'
```

This creates individual systemd services for each connection, enabling continuous monitoring.

## Connection String Examples

### PostgreSQL
```
postgres://user:password@localhost:5432/database
postgres://user:password@host:5432/database?sslmode=require
```

### ClickHouse
```
clickhouse://user:password@localhost:9000/database
clickhouse://user:password@host:9440/database?secure=true
clickhouse://default:@localhost:9000/default
```

## Persistent Connection Mode

When `persistent: true` is set, the tool maintains an open database connection between tests. This can significantly reduce connection overhead for frequent tests. If a persistent connection fails, it's automatically reset on the next test attempt.

## Custom Queries

You can specify any valid SQL query for your database type. The query is executed after a successful connection, and its execution time is measured separately. Examples:

- PostgreSQL: `SELECT version()`, `SELECT pg_is_in_recovery()`
- ClickHouse: `SELECT hostName()`, `SELECT count(*) FROM system.parts`

The tool only checks if the query executes successfully; it doesn't validate the results.

## Building

To build for the local platform:
```bash
go build -o conntester ./cmd/conntester
```

To build for x86_64 Linux (Debian containers):
```bash
./build.sh
```

This will create a binary at `build/conntester` that can be deployed to a Debian Linux container.