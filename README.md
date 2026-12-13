# Real-Time UPI Fraud / Anomaly Detection Pipeline

End-to-end streaming data engineering project: a simulated Indian UPI transaction feed is
ingested through **Kafka**, processed with **PySpark Structured Streaming**, stored in a
**Delta Lake** bronze table, and served through **PostgreSQL** to a live **Grafana** dashboard
with rule-based fraud alerts.

## Architecture

```
Faker generator ──► Kafka (upi_transactions) ──► Spark Structured Streaming
 (Indian UPI txns        3 partitions,                │
  + injected fraud)      keyed by user_id             ├─► Delta Lake bronze   (raw history, partitioned by date)
                                                      ├─► PostgreSQL: transactions + stateless alerts
                                                      └─► PostgreSQL: windowed alerts (1-min per user)
                                                                   │
                                                                   ▼
                                                        Grafana live dashboard
```

## Fraud rules

| Rule | Type | Logic | Severity |
|---|---|---|---|
| `HIGH_VALUE_TXN` | stateless | successful txn >= Rs 50,000 | MEDIUM |
| `UPI_LIMIT_SKIMMING` | stateless | txn >= Rs 95,000 (just under the Rs 1 lakh UPI limit) | HIGH |
| `VELOCITY_BURST` | windowed | >= 6 txns by one user in 1 minute | HIGH |
| `GEO_HOPPING` | windowed | >= 3 distinct cities for one user in 1 minute | HIGH |
| `PIN_BRUTEFORCE` | windowed | >= 4 FAILED attempts for one user in 1 minute | CRITICAL |

The generator tags injected fraud with `is_fraud_label` / `fraud_type` (ground truth). The Spark
job never reads those columns; the SQL view `v_detection_summary` uses them to compute
**recall and precision** of the rules, shown on the dashboard.

## Run it (Windows / Mac / Linux, only Docker needed)

```bash
docker compose up -d kafka postgres grafana          # infra
docker compose --profile jobs up --build             # producer + Spark streaming job
```

First start downloads Spark packages (Kafka, Delta, JDBC) once, so wait 1-2 minutes.

- Grafana: http://localhost:3000  (admin / admin) -> dashboard **UPI Fraud Monitoring (Live)**
- Postgres: `localhost:5432`, db/user/password `fraud`
- Delta table: `./data/delta/bronze_transactions`

Useful queries:

```sql
SELECT rule, count(*) FROM fraud_alerts GROUP BY 1 ORDER BY 2 DESC;
SELECT * FROM v_detection_summary;
SELECT * FROM fraud_alerts ORDER BY alert_time DESC LIMIT 20;
```

Peek at the generator without Kafka: `python producer/transaction_generator.py --dry-run --max-events 10`

Run tests: `pip install -r requirements.txt pandas && python tests/test_generator.py && python tests/test_rules.py`
(`test_rules.py` needs Java.)

## Project layout

```
producer/transaction_generator.py   Faker-based UPI txn generator + 4 fraud scenarios
streaming/spark_stream.py           Kafka -> Delta + rules -> Postgres
sql/init.sql                        tables, indexes, views (incl. precision/recall)
grafana/                            provisioned datasource + dashboard JSON
docker-compose.yml, Dockerfile      one-command environment
tests/                              generator tests + Spark rule-logic test
```

## Design decisions (good interview answers)

- **Why Kafka keyed by user_id?** Events of one user land in one partition, so ordering per user is preserved.
- **Why Delta bronze?** Immutable raw history. Rules can be changed and the whole history replayed (backfill).
- **Why watermark (30 s)?** Bounds window state; late events beyond it are dropped from window rules but still land in bronze.
- **Why foreachBatch?** JDBC is not a native streaming sink; foreachBatch gives batch-write semantics and lets us fan out to multiple tables.
- **Delivery semantics:** Kafka source + checkpoints give at-least-once into Postgres; `txn_id` PRIMARY KEY makes duplicates visible. Production fix: write to a staging table + `INSERT ... ON CONFLICT DO NOTHING`.
- **Rules vs ML:** rules are explainable and instant, which regulators like. ML (Isolation Forest / XGBoost on bronze data) can be added as a second stage.

## Known limitations / next steps

1. Tumbling 1-minute windows can miss a burst split across a window boundary -> use sliding windows.
2. Add stateful per-user baselines (`applyInPandasWithState`) for "amount 10x user average".
3. Swap Postgres for **Snowflake** and the local Delta path for **AWS S3** (`DELTA_BASE=s3a://bucket/path`, set AWS creds). Power BI can read the Postgres/Snowflake tables.
4. Orchestrate Delta maintenance (OPTIMIZE/VACUUM) with **Airflow**; add **dbt** models (daily fraud report) on the Postgres tables.
5. Train an anomaly model on the bronze table and compare against the rules using the ground-truth labels.

## Resume bullets

- Built a real-time UPI fraud detection pipeline (Kafka, PySpark Structured Streaming, Delta Lake, PostgreSQL, Grafana) processing a simulated multi-city transaction stream with 5 rule-based detectors.
- Designed windowed velocity, geo-hopping and PIN brute-force detection using watermarks and stateful aggregations; evaluated precision/recall against injected ground-truth fraud.
- Containerised the full stack with Docker Compose for one-command deployment; added automated tests for the generator and the rule logic.
