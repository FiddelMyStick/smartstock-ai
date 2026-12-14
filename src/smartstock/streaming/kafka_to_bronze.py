"""Consume Debezium sales events and idempotently merge them into Bronze Delta."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

from delta import DeltaTable, configure_spark_with_delta_pip
from pyspark.sql import DataFrame, SparkSession, functions as F, types as T
from pyspark.sql.window import Window
from pyspark.sql.streaming import StreamingQueryListener


class ProgressReport(StreamingQueryListener):
    def __init__(self, path: Path) -> None:
        super().__init__()
        self.path = path

    def onQueryStarted(self, event) -> None:
        pass

    def onQueryTerminated(self, event) -> None:
        pass

    def onQueryProgress(self, event) -> None:
        progress = json.loads(event.progress.json)
        offsets = [source.get("metrics", {}).get("maxOffsetsBehindLatest") for source in progress["sources"]]
        report = {
            "timestamp": progress["timestamp"],
            "batch_id": progress["batchId"],
            "batch_rows": progress["numInputRows"],
            "input_rows_per_second": progress["inputRowsPerSecond"],
            "duration_seconds": progress["durationMs"].get("triggerExecution", 0) / 1000,
        }
        if any(value is not None for value in offsets):
            report["max_offsets_behind_latest"] = max(float(value) for value in offsets if value is not None)
        temporary = self.path.with_suffix(".tmp")
        temporary.write_text(json.dumps(report), encoding="utf-8")
        temporary.replace(self.path)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "smartstock.sales"))
    parser.add_argument("--output-dir", default="/opt/smartstock/data/lakehouse")
    parser.add_argument(
        "--checkpoint-dir",
        default=os.getenv("SPARK_STREAM_CHECKPOINT_DIR", "/opt/smartstock/data/checkpoints/sales"),
    )
    parser.add_argument("--master", default=os.getenv("SPARK_MASTER", "local[*]"))
    return parser.parse_args()


def event_schema() -> T.StructType:
    after = T.StructType(
        [
            T.StructField("event_id", T.StringType()),
            T.StructField("event_date", T.StringType()),
            T.StructField("store_id", T.StringType()),
            T.StructField("item_id", T.StringType()),
            T.StructField("sales_qty", T.IntegerType()),
            T.StructField("sell_price", T.StringType()),
            T.StructField("source", T.StringType()),
            T.StructField("event_time", T.StringType()),
            T.StructField("inserted_at", T.StringType()),
        ]
    )
    return T.StructType(
        [
            T.StructField("before", after),
            T.StructField("after", after),
            T.StructField("op", T.StringType()),
            T.StructField("ts_ms", T.LongType()),
        ]
    )


def bronze_frame(events: DataFrame) -> DataFrame:
    raw_value = F.col("value").cast("string")
    # Debezium's JsonConverter with schemas enabled emits {schema, payload};
    # accepting a plain envelope as well keeps local/manual replay compatible.
    connect_schema = T.StructType([T.StructField("payload", event_schema())])
    connect_after = F.from_json(raw_value, connect_schema).getField("payload").getField("after")
    plain_after = F.from_json(raw_value, event_schema()).getField("after")
    after = F.coalesce(connect_after, plain_after)
    fields = [
        F.col("event.event_id").alias("event_id"),
        F.to_date("event.event_date").alias("event_date"),
        F.col("event.store_id").alias("store_id"),
        F.col("event.item_id").alias("item_id"),
        F.lit(None).cast("string").alias("dept_id"),
        F.lit(None).cast("string").alias("cat_id"),
        F.lit(None).cast("string").alias("state_id"),
        F.col("event.sales_qty").cast("long").alias("sales_qty"),
        F.col("event.sell_price").cast("double").alias("sell_price"),
        F.date_format(F.to_date("event.event_date"), "E").alias("wday"),
        F.month(F.to_date("event.event_date")).alias("month"),
        F.year(F.to_date("event.event_date")).alias("year"),
        F.lit(None).cast("string").alias("event_name_1"),
        F.lit(None).cast("string").alias("event_type_1"),
        F.lit(None).cast("string").alias("event_name_2"),
        F.lit(None).cast("string").alias("event_type_2"),
        F.lit("m5_replay").alias("source"),
        F.to_timestamp("event.event_time").alias("event_time"),
        F.current_timestamp().alias("ingested_at"),
    ]
    return (
        events.select(after.alias("event"), "partition", "offset")
        .select(*fields, "partition", "offset")
        .where(F.col("event_id").isNotNull())
    )


def merge_batch(batch: DataFrame, batch_id: int, output_path: str) -> None:
    if batch.isEmpty():
        return
    latest = Window.partitionBy("event_id").orderBy(F.desc("offset"), F.desc("partition"))
    batch = (
        batch.withColumn("_position", F.row_number().over(latest))
        .where(F.col("_position") == 1)
        .drop("_position", "partition", "offset")
    )
    if DeltaTable.isDeltaTable(batch.sparkSession, output_path):
        target = DeltaTable.forPath(batch.sparkSession, output_path)
        (
            target.alias("target")
            .merge(batch.alias("source"), "target.event_id = source.event_id")
            .whenMatchedUpdate(
                set={
                    "sales_qty": "source.sales_qty",
                    "sell_price": "coalesce(source.sell_price, target.sell_price)",
                    "source": "source.source",
                    "event_time": "source.event_time",
                    "ingested_at": "source.ingested_at",
                }
            )
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        batch.write.format("delta").mode("append").save(output_path)
    print(f"Merged Kafka micro-batch {batch_id}")


def main() -> None:
    args = parse_args()
    builder = (
        SparkSession.builder.appName("smartstock-kafka-to-bronze")
        .master(args.master)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.jars.ivy", os.getenv("SPARK_JARS_IVY", "/tmp/spark-home/.ivy2.5.2/cache"))
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "8"))
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    try:
        root = Path(args.output_dir)
        reports = root / "reports"
        reports.mkdir(parents=True, exist_ok=True)
        spark.streams.addListener(ProgressReport(reports / "stream_progress_latest.json"))
        output_path = str(root / "bronze" / "stream_sales")
        events = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", args.bootstrap_servers)
            .option("subscribe", args.topic)
            .option("startingOffsets", "earliest")
            .option("failOnDataLoss", "false")
            .load()
        )
        parsed = bronze_frame(events)
        query = (
            parsed.writeStream.outputMode("append")
            .option("checkpointLocation", args.checkpoint_dir)
            .foreachBatch(lambda batch, batch_id: merge_batch(batch, batch_id, output_path))
            .start()
        )
        print(f"Streaming {args.topic} to {output_path}")
        query.awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
