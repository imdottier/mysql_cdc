# mysql_cdc Spark Streaming Pipeline

Spark Structured Streaming pipeline that ingests MySQL CDC events from Kafka (via Debezium), lands them into Iceberg tables, then runs a second-level streaming job to produce an enriched `current_balance` view.

## Idea

- **Layer 1 – Kafka → Iceberg (raw CDC)**
  - Implemented in `src/jobs/ingest_raw_cdc_stream.py`
  - Reads Debezium MySQL topics from Kafka.
  - Unwraps Debezium envelopes, applies table-specific transforms, and merges into Iceberg "raw" and transaction tables.

- **Layer 2 – Iceberg → Iceberg (enriched stream)**
  - Implemented in `src/jobs/process_enriched_stream.py`
  - Reads `eb_contract_balance_raw` as a streaming source, joins with static/snapshot tables like `account_raw` and `arrangement_raw`,
    aggregates balances per account, and writes results into a `current_balance` Iceberg table. Records that fail to join will be
    pushed to another table for retrying in the next micro batch.

## Setup

0. **Setup Spark environment**

    Should have a Spark, Kafka, Iceberg setup ready and an active MySQL database.

1. **Create a virtualenv and install dependencies**:

   ```bash
   python -m venv venv
   source venv/bin/activate
   ```

   ```bash
   pip install -r requirements.txt
   ```

2. **Install and enable pre-commit hooks**:

   ```bash
   pip install pre-commit
   pre-commit install
   ```

## Running

From the project root (`spark_streaming/`):

- **Run both layers together (default)**:

  ```bash
  python -m src.main --job all
  ```

Run the sample MySQL scripts in order in `src/sql/` to simulate source data
