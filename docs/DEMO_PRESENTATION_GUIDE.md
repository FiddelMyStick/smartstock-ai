# SmartStock AI: presentation and live-demo guide

## 1. Explain the project in one minute

SmartStock AI is an academic lakehouse and forecasting demonstration built around the public M5 Walmart sales dataset. The active integrated scope contains 100 product/store series from `CA_1`.

The system:

1. Reads M5 historical CSV inputs.
2. Loads a batch Bronze table into Spark and Delta Lake.
3. Replays selected historical events through PostgreSQL, Debezium and Kafka.
4. Normalizes and reconciles both sources in Silver.
5. Builds daily facts, dimensions and forecasting features in Gold.
6. Compares candidates, selects a model and logs it in MLflow.
7. Publishes forecast and replenishment outputs to a dashboard and PostgreSQL/Superset.
8. Registers tables and lineage in OpenMetadata.
9. Tracks availability and data-quality metrics with Prometheus and Grafana.

Every forecast and stock result is a demonstration. It is not live inventory advice.

## 2. Explain the active dataset

The M5 validation file contains 1913 calendar columns for historical demand. In the bounded demo:

```text
100 product/store series × 1913 dates = 191,300 source sales rows
```

It is not a list of 1913 independent datasets. It is one table with 1913 dates for each of 100 product/store series.

The `sales_train_evaluation.csv` and release archive also support an independent 30,490-series M5 benchmark. That benchmark is separate from the 100-series integrated lakehouse.

## 3. Trace the batch and CDC paths

### Batch path

The CSV files are joined by calendar and weekly price. Spark writes `bronze/batch_sales`.

```text
sales_train_validation.csv
calendar.csv
sell_prices.csv
        │
        ▼
Spark M5 ingestion
        │
        ▼
bronze/batch_sales
```

### Synthetic CDC path

The replay script reads selected batch rows and inserts or updates the same business records into PostgreSQL. Debezium captures logical replication changes, Kafka carries the Debezium envelope, and Spark reads that topic into `bronze/stream_sales`.

```text
Controlled replay
        │
        ▼
PostgreSQL sales_events
        │ logical replication
        ▼
Debezium
        │
        ▼
Kafka smartstock.sales
        │
        ▼
Spark streaming
        │
        ▼
bronze/stream_sales
```

The replay is synthetic relative to operational systems, but it reuses genuine historical M5 values. The recent direct insert with quantity `15` for `2016-04-25`, `CA_1`, `HOBBIES_1_019` is manually added demonstration data:

- one date
- one product/store pair
- one quantity
- one synthetic replay event

It is not a whole week and does not change the underlying M5 CSV. It is meant to demonstrate that PostgreSQL/CDC can introduce or update a row.

To demonstrate several days safely, use seven generated events with different dates and distinct event IDs. A better reproducible choice is `scripts/replay_m5_sales.py`, which replays 20 actual rows from Batch Bronze.

The Kafka consumer does not simply append every record forever:

- records are deduplicated by `event_id`
- the latest offset/partition wins if duplicate updates arrive
- matching stream records update the corresponding Bronze row
- new rows are inserted
- Delta merge preserves one active Bronze copy per event ID

The user-visible log `Merged Kafka micro-batch 2` means the streaming consumer processed one structured Kafka batch as Delta micro-batch `2`. It does not mean only two sales records exist.

## 4. Explain reconciliation and quality

Batch and stream Bronze are separate because they should not contend for the same Delta transaction log.

The reconciliation step joins both by stable event ID:

```text
SHA-256(date + "|" + store_id + "|" + item_id)
```

When the same event exists in both:

- the enriched M5 batch copy is preferred
- stream origin remains traceable
- valid records are written once to Silver
- duplicate event IDs do not count twice

Quality rules reject:

- null or empty event IDs
- null dates
- missing product/store keys
- negative or invalid quantities
- invalid or non-positive known prices

The negative synthetic row is retained in `quarantine/sales`; it does not enter Silver.

## 5. Explain Gold and feature engineering

Silver is aggregated into:

- `gold/daily_sales`
- `gold/dim_product`
- `gold/dim_store`
- `gold/dim_calendar`
- `gold/sales_cube`

Forecast features are created per product/store/day:

- `sales_qty`
- `lag_7`
- `lag_28`
- `rolling_mean_7`
- `rolling_mean_28`
- `sell_price`
- `price_change_7`
- `wday`
- `month`
- seasonal-naive next-day reference

The rolling windows use prior observations only. The target is next-day sales.

## 6. Explain model training

The training job uses chronological splits:

- training: data before the validation start
- validation: 28 labeled days
- test: 28 labeled dates
- no random train/test split

Candidates:

| Candidate | Parameters |
|---|---|
| Lag-7 baseline | Previous seven-day value; no fit |
| Linear Regression | `maxIter=50`, `regParam=0.1` |
| Random Forest | `numTrees=40`, `maxDepth=8`, `seed=42` |

The VectorAssembler combines:

```text
sales_qty
lag_7
lag_28
rolling_mean_7
rolling_mean_28
sell_price
price_change_7
wday
month
```

Validation MAE selects the best candidate. The selected model is:

- refit on all eligible rows through the latest labeled date
- serialized and logged to MLflow
- used for 100 next-day forecasts
- evaluated again on the held-out test window

The current verified 100-series integrated run selected Random Forest. Core metrics matched the prior clean run:

| Metric | Validation | Test |
|---|---:|---:|
| Lag-7 baseline MAE | 1.339 | 1.435 |
| Linear Regression MAE | 1.093 | 1.139 |
| Random Forest MAE | 1.085 | 1.145 |

The implementation reports Random Forest selected on validation MAE. The test MAE in `docs/results.md` is the held-out score and must not be described as the validation selector.

## 7. Explain replenishment

The forecast quantity is not operational stock.

For each series:

- observed 28-day mean demand is calculated
- the system deterministically selects 1–10 days of stock
- simulated on-hand is rounded mean demand × scenario days
- coverage is simulated on-hand / forecast quantity

The UI is not a purchasing system. It:

- allows lead-time and target coverage adjustments
- calculates expected lead demand
- calculates target inventory
- suggests an order quantity
- calculates shortage before delivery
- supports an editable draft and CSV export

Risk tiers:

| Coverage | Risk |
|---|---|
| No forecast demand | `no_demand` |
| `< 3 days` | `high` |
| `< 7 days` | `medium` |
| `>= 7 days` | `low` |

## 8. Explain Docker Compose

Docker Compose is the local platform control plane.

| Service group | Examples | Role |
|---|---|---|
| Source | PostgreSQL, Debezium/Kafka Connect, Kafka | Source CDC and replay event transport |
| Processing | Spark Master, Spark Worker, batch/stream jobs | Delta and MLlib processing |
| Orchestration | Airflow | Finite stages, retries and evidence |
| Forecast tracking | MLflow | Parameters, metrics and model artifacts |
| BI | BI PostgreSQL, Superset | Transactional read model and dashboard |
| Dashboard | FastAPI | Simulated replenishment UI |
| Monitoring | Prometheus, Blackbox Exporter, Grafana | Health and pipeline metrics |
| Catalog | OpenMetadata, PostgreSQL, Elasticsearch | Tables and lineage |

The two catalog containers are separate:

- normal project catalog: `smartstock-ai-catalog`
- isolated reproduction catalog: `smartstock-marwa-clean-catalog`

The stack scripts operate by `.env` project names and should stop only the selected project.

## 9. Explain data freshness and rerunning

Inserting a direct CDC row does not automatically retrain or republish:

```text
PostgreSQL insert
        │
        ▼
Kafka / Spark streaming Bronze
        │
        ▼
old Silver and Gold remain until the DAG reruns
        │
        ▼
Airflow finite pipeline
        │
        ▼
new Silver / Gold / forecasts / risk
        │
        ▼
Superset and dashboard reports
```

For the manual one-day row to change visible dashboard evidence:

1. confirm the Kafka micro-batch reaches Stream Bronze
2. stop Spark Streaming
3. rerun `smartstock_finite_pipeline`
4. wait for `train_forecast`, `publish_replenishment`, `publish_superset`, and finalization
5. refresh the dashboard and Superset

The dashboard reads files under `data/lakehouse/reports/` and the inventory snapshot. It is not continuously retraining on every PostgreSQL insert.

## 10. Live demo sequence

### CLI path

```bash
cd /home/archer/smartstock-ai
./scripts/stack-status.sh
docker exec smartstock-ai-kafka-connect-1 \
  curl -fsS http://localhost:8083/connectors/smartstock-sales-postgres/status
```

Show Airflow, then show a Kafka replay or correction. For the existing one-row demo:

```bash
set -a
source .env
set +a

docker exec -i smartstock-ai-postgres-source-1 \
  psql -U "$POSTGRES_APP_USER" -d "$POSTGRES_DB" <<'SQL'
INSERT INTO public.sales_events
  (event_id, event_date, store_id, item_id, sales_qty, sell_price, source, event_time)
VALUES (
  encode(sha256(convert_to('2016-04-25|CA_1|HOBBIES_1_019', 'UTF8')), 'hex'),
  '2016-04-25', 'CA_1', 'HOBBIES_1_019', 15, 2.98,
  'm5_replay', '2016-04-25T12:00:00Z'
)
ON CONFLICT (event_id) DO UPDATE SET sales_qty = EXCLUDED.sales_qty;
SQL

sleep 12
docker compose -p smartstock-ai logs --since=2m spark-streaming |
  grep "Merged Kafka micro-batch"
```

This is a one-row synthetic change. It proves CDC propagation, not a new M5 data source.

### GUI path

1. Open Airflow and show the pipeline graph.
2. Open MLflow and show candidate runs.
3. Open OpenMetadata and show `smartstock.lakehouse`.
4. Open the FastAPI dashboard.
5. Open `/inventory` and choose `HOBBIES_1_019`.
6. Open Superset and show the four published views.
7. Open Grafana and Prometheus for health.

## 11. Questions to expect

**Why 191,300 rows?**

Because the integrated CSV scope uses 100 series and 1913 dates.

**Why not 30,490 series?**

The integrated lakehouse is a bounded operational demo. The 30,490-series M5 experiment is a separate benchmark.

**Why one manually inserted day?**

To demonstrate an identifiable CDC event end to end.

**Did we generate the M5 dataset?**

No. The dataset came from the public M5 archive; the replay only reproduces selected historical records and one deliberate synthetic invalid row, plus the optional manual demonstration row.

**Is the forecast live?**

No. It is trained on historical M5 windows and publishes a next-day historical demonstration.

**Did the manual insert change the published dashboard immediately?**

No. Streaming updates Bronze only. The finite DAG must rebuild Silver/Gold and publish BI reports.

**Can the project train automatically?**

Yes, when the finite Airflow DAG is triggered. It is not retraining on every Kafka event continuously.

**Is replenishment operational?**

No. It is a simulated what-if scenario.
