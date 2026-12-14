#!/bin/sh
set -eu

: "${POSTGRES_CDC_USER:?POSTGRES_CDC_USER must be set}"
: "${POSTGRES_CDC_PASSWORD:?POSTGRES_CDC_PASSWORD must be set}"
: "${POSTGRES_APP_USER:?POSTGRES_APP_USER must be set}"
: "${POSTGRES_APP_PASSWORD:?POSTGRES_APP_PASSWORD must be set}"

psql --set ON_ERROR_STOP=1 \
  --username "$POSTGRES_USER" \
  --dbname "$POSTGRES_DB" \
  --set=cdc_user="$POSTGRES_CDC_USER" \
  --set=app_user="$POSTGRES_APP_USER" \
  --set=source_db="$POSTGRES_DB" \
  --set=cdc_password="$POSTGRES_CDC_PASSWORD" \
  --set=app_password="$POSTGRES_APP_PASSWORD" <<'SQL'
CREATE TABLE public.sales_events (
    event_id       TEXT PRIMARY KEY,
    event_date     TEXT NOT NULL,
    store_id       TEXT NOT NULL,
    item_id        TEXT NOT NULL,
    sales_qty      INTEGER NOT NULL,
    sell_price     NUMERIC(10, 4),
    source         TEXT NOT NULL DEFAULT 'm5_replay'
                   CHECK (source IN ('m5_replay')),
    event_time     TEXT NOT NULL,
    inserted_at    TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP::text
);

CREATE INDEX ix_sales_events_inserted_at
    ON public.sales_events (inserted_at);

CREATE ROLE :"cdc_user" WITH LOGIN REPLICATION PASSWORD :'cdc_password';
CREATE ROLE :"app_user" WITH LOGIN PASSWORD :'app_password';
GRANT CONNECT, CREATE ON DATABASE :"source_db" TO :"cdc_user";
GRANT USAGE ON SCHEMA public TO :"cdc_user";
GRANT SELECT ON public.sales_events TO :"cdc_user";
GRANT CONNECT ON DATABASE :"source_db" TO :"app_user";
GRANT USAGE ON SCHEMA public TO :"app_user";
GRANT SELECT, INSERT, UPDATE ON public.sales_events TO :"app_user";

CREATE PUBLICATION smartstock_sales_publication FOR TABLE public.sales_events;
SQL
