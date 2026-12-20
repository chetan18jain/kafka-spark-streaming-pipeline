"""Spark Structured Streaming: Kafka -> Delta Lake (+ dead-letter table).

Reads JSON events from Kafka, parses them against an explicit schema,
applies a watermark so late events are handled deterministically, and
writes to Delta with checkpointing. Delta + checkpoint together give
exactly-once end to end: a restart resumes from the checkpoint and
Delta transaction log prevents duplicate commits.

Malformed events do not reach the events table. ``from_json`` never
throws: unparseable JSON (or JSON with no ``event_id``) parses to a
NULL id, and a missing/unparseable ``event_time`` parses to a NULL
timestamp even when the id is fine. Both are split off *before* the
watermark -- a NULL ``event_time`` would otherwise be dropped by the
watermark and lost silently -- and written, raw payload and Kafka
coordinates intact, to a dead-letter Delta table where they can be
inspected and replayed after the producer is fixed.

Usage:
  spark-submit src/stream_to_delta.py --bootstrap localhost:9092
"""
import argparse
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, LongType, StringType,
                               StructField, StructType, TimestampType)

EVENT_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("event_type", StringType()),
    StructField("user_id", StringType()),
    StructField("event_time", TimestampType()),
    StructField("page", StringType()),
    StructField("product_id", StringType()),
    StructField("quantity", LongType()),
    StructField("amount", DoubleType()),
])

EVENT_COLUMNS = [field.name for field in EVENT_SCHEMA.fields]

def get_spark(app_name: str) -> SparkSession:
    return (SparkSession.builder.appName(app_name)
            .config("spark.sql.extensions",
                    "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog",
                    "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .getOrCreate())

def parse_events(raw):
    """Parse the Kafka value, keeping the raw payload and coordinates.

    The raw columns ride along so the dead-letter branch can store
    exactly what arrived; the valid branch selects EVENT_COLUMNS only,
    so the events table schema is unchanged.
    """
    return (raw.select(
                F.from_json(F.col("value").cast("string"),
                            EVENT_SCHEMA).alias("e"),
                F.col("value").cast("string").alias("raw_value"),
                F.col("topic").alias("kafka_topic"),
                F.col("partition").alias("kafka_partition"),
                F.col("offset").alias("kafka_offset"),
                F.col("timestamp").alias("kafka_timestamp"))
            .select("e.*", "raw_value", "kafka_topic", "kafka_partition",
                    "kafka_offset", "kafka_timestamp"))

def malformed_condition():
    """True for rows that must not reach the watermark/dedupe.

    Three ways to be malformed, not one: NULL event_id (unparseable
    JSON or no id), a blank event_id ("" passes IS NOT NULL, then
    dropDuplicates collapses every blank-id event into one), and
    NULL event_time with a perfectly good id (missing or unparseable
    timestamp -- the watermark silently discards NULL event times,
    so splitting on event_id alone still loses those events with no
    trace anywhere).
    """
    return (F.col("event_id").isNull()
            | (F.trim(F.col("event_id")) == "")
            | F.col("event_time").isNull())

def split_events(parsed):
    """Return (valid, malformed) streams from the parsed stream.

    The split must happen before withWatermark/dropDuplicates: a
    malformed row has NULL event_time and/or NULL event_id, so the
    watermark would discard it and dedupe would collapse every bad
    row into one. Valid rows keep the watermark + dedupe; malformed
    rows bypass both and keep their raw payload for the DLQ. The two
    filters are exact complements (``~malformed`` vs ``malformed``),
    so every row lands in exactly one branch -- note the negation is
    safe here only because malformed_condition() is never NULL: the
    IS NULL terms make it true whenever a comparison would be NULL.
    """
    valid = (parsed.filter(~malformed_condition())
             .select(*EVENT_COLUMNS)
             # Drop events more than 10 minutes late relative to the
             # watermark; state for dedupe can then be cleaned up.
             .withWatermark("event_time", "10 minutes")
             .dropDuplicates(["event_id"]))
    malformed = (parsed.filter(malformed_condition())
                 .select("raw_value", "kafka_topic", "kafka_partition",
                         "kafka_offset", "kafka_timestamp"))
    return valid, malformed

def build_stream(spark, bootstrap: str, topic: str,
                 target: str, checkpoint: str, dlq: str):
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", bootstrap)
           .option("subscribe", topic)
           .option("startingOffsets", "latest")
           .load())
    valid, malformed = split_events(parse_events(raw))
    # Two queries over the same topic: each owns its checkpoint, so
    # each is exactly-once on its own. The cost is reading the topic
    # twice; the alternative (one foreachBatch after the watermark)
    # would never see the malformed rows the watermark drops.
    events_query = (valid.writeStream.format("delta")
                    .outputMode("append")
                    .option("checkpointLocation", checkpoint)
                    .option("path", target)
                    .trigger(processingTime="30 seconds")
                    .start())
    dlq_query = (malformed.writeStream.format("delta")
                 .outputMode("append")
                 .option("checkpointLocation", checkpoint + "-dlq")
                 .option("path", dlq)
                 .trigger(processingTime="30 seconds")
                 .start())
    return events_query, dlq_query

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default="events.raw")
    parser.add_argument("--target", default="data/delta/events")
    parser.add_argument("--dlq", default="data/delta/events_dlq",
                        help="dead-letter Delta table for malformed events")
    parser.add_argument("--checkpoint", default="data/checkpoints/events")
    args = parser.parse_args()
    spark = get_spark("kafka-to-delta")
    build_stream(spark, args.bootstrap, args.topic,
                 args.target, args.checkpoint, args.dlq)
    print(f"Streaming {args.topic} -> {args.target} "
          f"(checkpoint {args.checkpoint}); "
          f"malformed events -> {args.dlq}")
    spark.streams.awaitAnyTermination()

if __name__ == "__main__":
    main()
