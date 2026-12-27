# SmartStock lightweight data catalog

This catalog records the main data products without adding another stateful service to the demo. Physical paths are relative to `data/lakehouse/`; all generated data is excluded from Git. (you can still take the dataset from our releases and add it)

| Product | Layer/path | Grain and key | Important fields | Producer | Quality/access notes |
|---|---|---|---|---|---|
| M5 batch sales | Bronze / `bronze/batch_sales` | Product × store × day; `event_id` | `event_date`, `store_id`, `item_id`, `sales_qty`, `sell_price`, source/timestamps | Spark M5 ingestion | Bounded to 100 series for this demo; project team only |
| CDC replay sales | Bronze / `bronze/stream_sales` | Replay event; `event_id` | Debezium-normalized event fields, source/timestamps | PostgreSQL → Debezium → Kafka → Spark | Synthetic historical replay; separate Delta writer/checkpoint |
| Curated sales | Silver / `silver/sales` | Unique product × store × day; `event_id` | Typed dates/keys/quantity/price, source, timestamps | Batch and stream Bronze reconciliation | Duplicate keys resolved; invalid quantities excluded |
| Quarantine | `quarantine/sales` | Rejected input row; `quarantine_id` | Original fields, reason, quality metadata | Silver validation | Includes the intentionally injected negative synthetic quantity |
| Daily sales | Gold / `gold/daily_sales` | Store × product × day | Daily quantity, revenue/price summaries | Silver aggregation | Used for business trend views |
| Dimensions | Gold / `gold/dim_product`, `dim_store`, `dim_calendar` | Product, store, or calendar date | Descriptive M5 attributes | Silver + M5 calendar/price | Static lookup tables for analytics |
| Forecast features | Gold / `gold/forecast_features` | Store × product × target day | Lags, prior rolling means, calendar and price features, target | Gold feature builder | Rolling features use prior observations only |
| Forecast and risk | Gold / `gold/forecast_next_day`, `gold/stock_risk` | Store × product × forecast day | Forecast quantity, simulated on-hand, coverage, risk tier | Spark MLlib model + assumptions | Forecast is bounded-sample; on-hand/risk are simulated only |

## Stewardship and lineage

Source and derived datasets are for this demonstration, not operational replenishment. See [governance.md](governance.md) for classification, retention, access, privacy, and deletion controls, and [architecture.md](architecture.md) for event identity, table contracts, model split, and risk assumptions.
