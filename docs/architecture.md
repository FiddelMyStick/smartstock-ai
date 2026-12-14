# Architecture and data contract

## Layers

- **Bronze:** immutable source-shaped M5 rows and CDC envelopes with source, event identity, event time and ingestion time.
- **Silver:** typed, deduplicated sales; failed quality checks go to quarantine with validation evidence.
- **Gold:** fact and dimension tables, business aggregates, forecast features/results and stock-risk outputs.

Batch CSV ingestion and the CDC stream land in separate Delta tables inside the Bronze zone (`bronze/batch_sales` and `bronze/stream_sales`) so independent writers never contend on the same Delta transaction log. A shared Silver step unions, validates and reconciles them by stable event ID. When both paths contain the same row, the enriched M5 batch row is preferred. The business key is `(event_date, store_id, item_id)` and is also the stable event identity for this replay dataset. Stream and batch origin are explicit columns. The streaming reader accepts the Debezium JSON envelope (`payload.after`) and the stream Bronze keeps source-shaped values; Silver normalizes weekday to the M5 integer convention before union.

The event key is SHA-256 of the ISO event date, store ID and item ID separated with `|`. This is appropriate for the fixed M5 replay where there is one daily quantity per product/store. A production source with corrections or multiple event versions must include a source event/version identifier in the key rather than collapsing them.

## Initial sales record

| Field | Meaning |
|---|---|
| `event_id` | Stable unique CDC event ID; generated once by the replay producer and preserved across retries. |
| `event_date` | Business date of the sale, normalized to a date. |
| `store_id` | M5 store identifier. |
| `item_id` | M5 product identifier. |
| `sales_qty` | Non-negative integer quantity. |
| `sell_price` | Optional positive unit price joined by store, item and M5 week. |
| `source` | `m5_batch` or `m5_replay`; replayed history is never labelled live. |
| `event_time` | Business/source event time. |
| `ingested_at` | UTC time this platform accepted the record. |

Silver applies row-level quality rules and writes invalid rows to `quarantine/sales` with a reason and quarantine ID. Its current demo rule treats negative quantity as invalid. It deduplicates by event ID and prefers the enriched M5 batch copy when that key also appears from the CDC replay. The controlled replay intentionally includes a negative row to demonstrate this path.

Gold tables live under `gold/`: `daily_sales`, `dim_product`, `dim_store`, `dim_calendar`, and `forecast_features`. The feature table contains current quantity, 7- and 28-day lags, prior-only rolling means, price change, weekday/month, and a one-day-ahead target. Forecast outputs are `forecast_next_day` and `stock_risk`. The dashboard reads compact reports from `lakehouse/reports/` rather than querying Spark at request time.

## Forecast contract

Predict next-day quantity for each product/store pair. Candidate features are current quantity, price/price change, weekday/month, `lag_7`, `lag_28`, and prior-only rolling means. Split the latest 28 labeled dates from earlier training dates. Compare Linear Regression and Random Forest with the seven-day lag baseline. The current bounded run selected Linear Regression on MAE (1.139 versus 1.143 Random Forest and 1.336 baseline). Log metrics, parameters, feature names, the date window and the selected Spark model in MLflow. Re-run evaluation if the sample or code changes.

## Stock-risk contract

On-hand stock is simulated as 14 times the next-day forecast. Coverage days are simulated on-hand divided by forecast demand; tiers are high below 3 days, medium below 7 days, low at 7 days or above, and `no_demand` when forecast is zero. These are illustrative thresholds only. Every dashboard stock label says simulated.
