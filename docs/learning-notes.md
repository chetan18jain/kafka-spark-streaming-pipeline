# Learning notes — Kafka + Spark Structured Streaming to Delta Lake

What this project taught me, file by file, in my own words. These notes
are the thinking behind the code — the design decisions, the traps, and
the one-line answers I want to be able to give in an interview.

## The one-sentence architecture

Events arrive continuously and the job never "finishes": the producer
drops JSON events onto a Kafka topic, Spark Structured Streaming reads
them in 30-second micro-batches, dedupes and watermarks them, and
appends them to a Delta table that batch readers can query at the same
time. Same destination as Project 1 (Delta Lake), completely different
processing model.

## Batch vs streaming: when, not what

Project 1 was BATCH: files arrive, a daily pipeline processes
everything at once, the job ends. Project 2 is STREAMING: events
arrive one by one, the job runs until it is killed
(`query.awaitTermination()`), and each micro-batch is a small batch
job. The tools are the same — Spark, Delta — the difference is WHEN
data is processed. If someone asks "batch or streaming?", the answer
is about latency: how fresh does the answer need to be?

## Kafka: a durable buffer, not a database

`docker-compose.yml` — one broker, `apache/kafka:3.7.0`, port 9092.

- **KRaft mode** — `KAFKA_PROCESS_ROLES=broker,controller`: one
  process is both broker and controller. No ZooKeeper — modern Kafka
  removed it. `KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093`.
- **Replication factor 1 everywhere** — offsets topic, transaction
  state log, min ISR 1 — because there is only one broker.
  Production would use 3+ brokers and RF 3. A single broker is a
  demo convenience, not a pattern to carry into prod.
- Kafka's job in this design is a **durable buffer**. Producer and
  consumer are decoupled: Spark can stop and restart without the
  producer losing events, because Kafka holds them. Producer speed,
  broker retention, and consumer speed are independent.

## The producer: one topic, one JSON shape

`src/producer.py` — plain Python + `kafka-python`, no Spark. Making
synthetic events doesn't need a cluster; Spark enters at the stream.

- `rng.choices(["click", "order"], weights=[8, 2])` — ~80% clicks,
  ~20% orders. One topic, one JSON shape with optional fields: clicks
  add `page`, orders add `product_id` / `quantity` / `amount`. That
  union shape is what the stream must parse.
- Every event: `event_id` (`uuid.uuid4()` — globally unique, this
  becomes the dedupe key), `event_type`, `user_id` (`U0001`–`U0500`),
  `event_time` (UTC ISO timestamp).
- `acks="all"` — the producer waits until the broker(s) acknowledge:
  durability over speed.
- `random.Random(7)` — a dedicated instance, same seed = identical
  event sequence every run: repeatable demos and debugging.
- Sends every 0.1s, then `flush()` + `close()` so nothing is lost in
  the client buffer.
- Honest wrinkle: `amount` here is `uniform(500, 16000)`, NOT price ×
  quantity like Project 1. Synthetic stream data, not a consistent
  ledger — the amount is a plausible-looking number, not a real
  calculation.

## The stream: parse, watermark, dedupe, append

`src/stream_to_delta.py` — the heart of the project.

```python
raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", bootstrap)
       .option("subscribe", topic)
       .option("startingOffsets", "latest")
       .load())
events = (raw.select(F.from_json(F.col("value").cast("string"),
                                 EVENT_SCHEMA).alias("e"))
          .select("e.*")
          .withWatermark("event_time", "10 minutes")
          .dropDuplicates(["event_id"]))
```

### Explicit schema — mandatory, not style

Kafka hands the stream bytes in `value`. They are cast to string and
parsed with `from_json` against a declared 8-field `StructType`.
There is no "first file" to infer a schema from in streaming, so the
schema MUST be declared — and a bad producer change surfaces as nulls
instead of silently reshaping the data. (Those nulls are exactly what
`batch_validation.py` then catches.)

### Watermark: bounded state for a job that never ends

`withWatermark("event_time", "10 minutes")` tells Spark to track the
max `event_time` seen so far. Events arriving more than 10 minutes
behind that max are dropped, and state older than the watermark can
be evicted. That is what lets a streaming job run forever without
state growing forever. The trade is explicit: 10 minutes late is
accepted, later is dropped. Choosing the delay is a business
decision, not a technical default.

### Dedupe: producers are at-least-once

`dropDuplicates(["event_id"])` — a producer retry can resend the
same event, so the stream dedupes on the unique id. Same lesson as
Project 1's Silver dedupe, but here the dedupe key is a UUID the
producer generated, not a natural business key.

### The write: append, trigger, checkpoint

```python
events.writeStream.format("delta")
    .outputMode("append")
    .option("checkpointLocation", checkpoint)
    .option("path", target)
    .trigger(processingTime="30 seconds")
    .start()
```

- `outputMode("append")` — new rows only, never updates: the only
  mode that makes sense for an event log.
- `trigger(processingTime="30 seconds")` — one micro-batch every 30
  seconds. Smaller trigger = fresher data, more overhead per batch.
- `startingOffsets="latest"` — a fresh start SKIPS history and reads
  only new events. Replay needs `"earliest"` AND a new checkpoint
  (an old checkpoint already holds offsets past the start).

## Exactly-once: three features, not one

No single feature gives exactly-once here. It is the combination:

1. **Checkpoint offsets** — the checkpoint stores Kafka offsets +
   query state. On restart the query resumes exactly where it
   stopped, replaying only uncommitted offsets.
2. **Delta transactions** — each micro-batch commits as one Delta
   transaction, so a crash mid-batch cannot leave a half-written
   batch in the table.
3. **Dedupe on `event_id`** — absorbs producer retries, which are
   at-least-once by nature.

Delete the Delta table but keep the checkpoint (or the reverse) and
the pair is inconsistent — they live and die together. The checkpoint
is the single source of recovery truth.

## Batch validation: one table, two readers

`src/batch_validation.py` — ordinary batch
`spark.read.format("delta")` over the same table the stream is
writing. It prints the total count and counts by `event_type`, then
checks three things that should never survive parsing: null
`event_id`, null `event_time`, negative `amount`. Any problem row →
`SystemExit("Validation FAILED: ...")`.

The lakehouse point: one Delta table serves the streaming writer AND
batch readers/QA at the same time. This is Project 1's data-quality
idea, simplified, applied to a streamed table.

Two honest gaps worth knowing:

- It imports `get_spark` from `stream_to_delta`, so it must run from
  inside `src/` (or with `src` on the path) — the import is a small
  coupling between the two files.
- Each problem check calls `.count()` separately — three Spark actions
  on the same DataFrame, the same repeated-action cost Project 1's
  notes call out. A single-pass aggregation (count rows, null keys,
  negative amounts in one `agg`) would scan once instead of three
  times. Correctness first, optimisation second — but at production
  scale, uncached repeated actions are the first thing that shows up
  in the bill.

## Design decisions to quote in interviews

1. **Batch vs streaming is about WHEN data is processed** — same
   Spark, same Delta, different latency.
2. **Exactly-once = checkpoint offsets + Delta transactions + dedupe
   on `event_id`.** No single feature does it alone.
3. **Watermark trades correctness for bounded state** — 10 minutes
   late is accepted, later is dropped; the delay is a business call.
4. **Explicit schema in streaming is mandatory** — there is no first
   file to infer from, and a bad producer change must fail loudly
   (as nulls the validator catches), not silently reshape data.
5. **`startingOffsets=latest` means a fresh start SKIPS history** —
   replay needs `earliest` plus a new checkpoint.
6. **Kafka decouples** — producer speed, broker retention, and
   consumer speed are independent; the topic is a durable buffer.
7. **Checkpoint and Delta table live and die together** — delete one
   without the other and recovery is inconsistent.

## Interview lines

- "Batch or streaming is a latency question, not a tools question —
  same Spark, same Delta, different when."
- "Exactly-once here is three things working together: checkpoint
  offsets so a restart resumes where it stopped, Delta transactions
  so a micro-batch commits atomically, and dedupe on the event id
  because producers are at-least-once."
- "The watermark is how a job that never ends keeps its state
  bounded — ten minutes late is accepted, later is dropped, and
  picking that number is a business decision."
- "In streaming there is no first file to infer a schema from, so the
  schema is declared up front and a bad producer change shows up as
  nulls instead of silently reshaping the data."
- "One Delta table serves the streaming writer and the batch QA
  reader at the same time — that is the lakehouse point."
