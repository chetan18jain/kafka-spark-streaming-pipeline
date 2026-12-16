"""Batch sanity checks over the streamed Delta table.

Run after the streaming job has processed some events: verifies the
table is readable, counts events by type, and flags null keys,
duplicate event_ids or negative amounts that should never survive
parsing and dedupe.

An empty table FAILS by default: zero rows with zero problems used
to print "Validation passed", which is exactly how a stream that
never landed anything (wrong topic, checkpoint ahead of the table,
broker down) looks from the outside. Pass --allow-empty only when
an empty table is genuinely expected.
"""
import argparse
from pyspark.sql import functions as F
from stream_to_delta import get_spark


def evaluate(stats: dict, allow_empty: bool = False) -> list:
    """Turn collected counts into failure messages (empty = passed).

    Pure function, no Spark, so the rules are unit-testable: every
    problem is reported in one run instead of fixing one, re-running,
    and discovering the next.
    """
    failures = []
    if stats["total"] == 0 and not allow_empty:
        failures.append(
            "table is empty (stream landed nothing? "
            "pass --allow-empty if that is expected)")
    for name in ("null event_id", "null event_time", "negative amount",
                 "duplicate event_id rows"):
        if stats[name]:
            failures.append(f"{name}: {stats[name]}")
    return failures


def collect_stats(df) -> dict:
    """All row-level checks in ONE aggregation pass over the table.

    The old version ran count() once for the total and once per
    filter -- five full scans of the Delta table to answer questions
    a single agg() answers together. sum(when(...)) is NULL over an
    empty table, hence the coalesce to 0.
    """
    def flagged(condition):
        return F.coalesce(F.sum(F.when(condition, 1).otherwise(0)),
                          F.lit(0))

    row = df.agg(
        F.count("*").alias("total"),
        flagged(F.col("event_id").isNull()).alias("null event_id"),
        flagged(F.col("event_time").isNull()).alias("null event_time"),
        flagged(F.col("amount") < 0).alias("negative amount"),
    ).first()
    stats = row.asDict()

    # Exactly-once is a claim about event_id uniqueness, so check it:
    # dedupe within the watermark window should leave no key twice.
    # Extra rows beyond the first per key are the duplicate count.
    dup = (df.where(F.col("event_id").isNotNull())
             .groupBy("event_id").count()
             .where(F.col("count") > 1)
             .agg(F.coalesce(F.sum(F.col("count") - 1), F.lit(0))
                  .alias("extra"))
             .first())
    stats["duplicate event_id rows"] = dup["extra"]
    return stats


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--target", default="data/delta/events")
    parser.add_argument("--allow-empty", action="store_true",
                        help="do not fail when the table has zero rows")
    args = parser.parse_args()
    spark = get_spark("stream-validation")
    try:
        df = spark.read.format("delta").load(args.target)
        stats = collect_stats(df)
        print(f"Total events: {stats['total']}")
        df.groupBy("event_type").count().orderBy("event_type") \
            .show(truncate=False)
        for name, count in stats.items():
            if name != "total":
                print(f"{name}: {count}")
        failures = evaluate(stats, allow_empty=args.allow_empty)
        if failures:
            raise SystemExit("Validation FAILED:\n  "
                             + "\n  ".join(failures))
        print("Validation passed.")
    finally:
        # SystemExit above used to skip spark.stop() entirely.
        spark.stop()


if __name__ == "__main__":
    main()
