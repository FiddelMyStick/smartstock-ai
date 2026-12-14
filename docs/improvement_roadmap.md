# Future improvement roadmap

This backlog is for work **after** the current seven-day academic demo. The core 100-series pipeline, CDC replay, quality/quarantine flow, forecasts, simulated replenishment UI, dashboards, monitoring, governance notes and OpenMetadata catalog have been exercised. The current system is not a production inventory or forecasting service.

## Priority 1 — Reproducibility and portability

- Add a documented restore drill for `.env`, source inputs, Docker volumes and generated lakehouse data.
- Record dependency and image digests, host resource observations, and the exact code revision alongside each accepted run.
- Add an automated repository hygiene check for leaked secrets, generated data and broken documentation links.
- Replace host-specific paths and one-off manual setup with parameterized configuration where that improves portability.

## Priority 2 — Data and pipeline quality

- Add explicit CDC replay receipts for event counts, Kafka offsets, Delta micro-batches, duplicates and corrections.
- Test recovery from a consumer restart using the existing checkpoint, and document delete/tombstone semantics before modeling deletes.
- Add schema evolution and late-arriving event cases with expected handling.
- Track data freshness, input completeness, price coverage and quality thresholds as run-level metrics.

## Priority 3 — Forecast evaluation

- Preserve the bounded integrated demo as a stable reference while comparing larger Spark lakehouse scopes separately.
- Add repeated seeds or cutoffs, confidence intervals and segment-level error analysis before changing the selected model.
- Make rolling-origin model selection and the final public-validation score easy to reproduce from one command.
- Treat GPU training as an optional experiment only if a tested model actually uses it and the result improves a relevant metric.

## Priority 4 — Operational polish

- Add backup/restore instructions for OpenMetadata's PostgreSQL bind mount and every named Docker volume.
- Add alert runbooks and define retention periods for logs, model artifacts, Prometheus history and synthetic replay data.
- Review authentication, authorization and network exposure before any deployment outside a private student VM or Tailscale network.
- Add CI for formatting, unit/smoke checks, Compose validation and documentation checks.

## Explicitly out of scope without a new requirement

- Full 30,490-series Spark lakehouse ingestion: the current VM's memory/disk allocation has not been validated for that run.
- Real retail integrations, customer data, live inventory actions, or automatic purchase orders.
- A claim of production forecasting accuracy based on these academic demonstration results.
