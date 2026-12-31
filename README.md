# Kafka + Spark Structured Streaming to Delta Lake

A personal portfolio project: real-time ingestion of synthetic
clickstream/order events from **Kafka** into **Delta Lake** with
**Spark Structured Streaming** — the streaming counterpart to the batch
medallion pipeline in `azure-medallion-lakehouse-pipeline`.

## Architecture

```
producer.py                 Kafka topic            stream_to_delta.py
(synthetic events)  ----->  events.raw    ----->   parse JSON (explicit schema)
                                                    split valid / malformed
                                                    /                 \
                                     valid: watermark 10 min     malformed (no id/time):
                                     dedupe on event_id          raw payload + Kafka
                                            |                    coordinates
                                            v                         v
                                 Delta table (data/delta/events)   DLQ (data/delta/events_dlq)
                                 + checkpoint (data/checkpoints)   + checkpoint (.../events-dlq)
                                                         |
                                              batch_validation.py (counts/QA)
```

## Exactly-once delivery

Exactly-once here is not one feature — it is three mechanisms that
cover three different failure windows. Any one of them alone still
duplicates or loses rows.

**1. Checkpoint offsets — the restart window.** The streaming query
writes Kafka offsets and query state to `data/checkpoints/events`
after every micro-batch. On restart it resumes from the last
checkpointed offsets, so only uncommitted offsets are replayed.
Nothing before the checkpoint is ever re-read.

**2. Delta batch id — the crash-between-commit-and-checkpoint
window.** Each micro-batch is written to Delta as a single
transaction, and the batch id is recorded in the Delta transaction
log. If the job crashes after the Delta commit but before the
checkpoint advances, the next run replays the same batch id — and
Delta recognises it as already committed, so the batch is not
written a second time. The transaction log is what makes a replayed
micro-batch a no-op instead of a duplicate.

**3. Dedupe on `event_id` — the producer window.** The producer is
at-least-once by nature: a retry after a timeout resends an event
that may already be in the topic. `dropDuplicates(["event_id"])`
absorbs those retries, keyed on the UUID the producer generated.
Dedupe state is bounded by the 10-minute watermark, so a retry
arriving later than that is dropped with the late data instead.

The three windows, in order:

| Failure | What happens | What saves it |
|---|---|---|
| Crash mid-batch | Offsets not checkpointed | Replay re-reads uncommitted offsets only |
| Crash after Delta commit, before checkpoint | Same batch id replayed | Delta log already holds the batch id — no second write |
| Producer retry | Same `event_id` in the topic twice | `dropDuplicates` on `event_id` |

Two honest limits. First, the checkpoint and the Delta table live
and die together: delete one without the other and recovery is
inconsistent — a fresh checkpoint with an existing table re-reads
from `startingOffsets=latest` and skips history, while a kept
checkpoint with a deleted table resumes offsets the table has never
seen. Second, dedupe only works when the retry carries the same
`event_id`. If the producer generates a *new* id for the same
real-world event, no stream-side mechanism can tell the two apart —
that needs idempotency at the source, not in the pipeline.

## Run it locally

```bash
docker compose up -d                      # single-broker Kafka on :9092
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

python src/producer.py --events 200       # terminal 1: emit events
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,io.delta:delta-spark_2.12:3.2.0 \
    src/stream_to_delta.py                # terminal 2: stream to Delta
python src/batch_validation.py            # terminal 3: verify the table
```

## Reset, replay and troubleshooting

**Start over cleanly.** The checkpoint and the Delta table are a pair
— delete both together, never one alone:

```bash
rm -rf data/checkpoints/events data/checkpoints/events-dlq \
       data/delta/events data/delta/events_dlq
```

A fresh checkpoint with an old table re-reads from
`startingOffsets=latest` and skips the topic's history; a kept
checkpoint with a deleted table resumes offsets the table has never
seen. Either way the pair is inconsistent (see
[Exactly-once delivery](#exactly-once-delivery)).

**Replay the topic from the beginning.** `stream_to_delta.py` starts
with `startingOffsets=latest`, so a fresh run only sees events the
producer emits after it starts. To replay what is already in the
topic, change that option to `"earliest"` for one run, then set it
back — or simply re-run the producer after the reset above.

**Stream job fails to connect.** The job needs the broker up before
it starts: `docker compose ps` should show `portfolio-kafka` running
on `:9092`, and `docker compose logs kafka` shows broker errors. If
another process already holds port 9092 the container fails to start —
stop the other process or change the host port mapping in
`docker-compose.yml`.

**No rows in the Delta table.** Check the order of the terminals: the
producer must emit while the stream is running, because
`startingOffsets=latest` ignores anything produced before the query
started. Then run `src/batch_validation.py` — it reports the row count
and fails on null keys or negative amounts, so an empty table and a
bad table are distinguishable.

## Malformed events: dead-letter split, not a silent NULL row

`from_json` never throws on bad JSON — an event the producer mangles
parses to a NULL struct, so `select("e.*")` yields a row where every
column is NULL. Left alone, that row streams straight into Delta:
the job stays green, the checkpoint advances, and nothing tells you
the event was lost. `batch_validation.py` would catch the null keys,
but only if someone runs it.

So `stream_to_delta.py` splits the parsed stream *before* anything
else. Malformed means any of: `event_id IS NULL`, a blank
`event_id` (`""` passes `IS NOT NULL`, then dedupe collapses every
blank-id event into one), or `event_time IS NULL` with a perfectly
good id — splitting on the id alone still loses that last kind,
because the watermark silently discards NULL event times:

- **Valid** (none of the above) — watermark, dedupe, then the
  events Delta table, exactly as before.
- **Malformed** — the raw payload plus its Kafka
  topic/partition/offset/timestamp go to a dead-letter Delta table
  (`data/delta/events_dlq`, `--dlq` to move it), where bad events are
  counted, inspectable, and replayable once the producer is fixed.

The split has to come first, and that is the subtle part: a malformed
row has NULL `event_time`, so the watermark would discard it as
hopelessly late, and NULL `event_id` would make `dropDuplicates`
collapse every bad row into one. Routing after the watermark — the
obvious place — would dead-letter nothing. The two branches run as
two streaming queries over the same topic, each with its own
checkpoint (`events` and `events-dlq`), so each stays exactly-once;
the price is reading the topic twice.

The split also covers the fields each event type needs, because
field-level drift otherwise lands in the events table: an order
whose `amount` arrives as a string parses with that one field
NULLed by `from_json`, and batch validation's `amount < 0` check
cannot see it (`NULL < 0` is NULL, not true), so revenue sums
silently skip the order. An order must therefore carry
`product_id`, `quantity > 0` and `amount >= 0`; a click must carry
a `page`; `user_id` must be present (it is the producer's
partition key); and an unknown `event_type` is dead-lettered
rather than stored as a type no downstream job knows. The
type-gated checks are false for the other type even though its
fields are NULL — a click's NULL `quantity` is expected, not
malformed. What still slips through is drift in fields a type
does not need (a stray `page` on an order is stored as sent) and
extra JSON fields, which `from_json` drops against the explicit
schema.

## Design notes

- **Checkpointing** — the streaming query writes offsets and state to
  `data/checkpoints/events`. On restart it resumes exactly where it
  stopped instead of re-reading the topic, and the checkpoint is the
  single source of recovery truth: delete the Delta table without the
  checkpoint (or vice versa) and the pair is inconsistent.
- **Exactly-once** — checkpoint offsets + Delta batch-id commits +
  dedupe on `event_id`: three mechanisms for three failure windows.
  See [Exactly-once delivery](#exactly-once-delivery) above.
- **Late-arriving data** — `withWatermark("event_time", "10 minutes")`
  tells Spark how long to keep state for an event-time window: events
  up to 10 minutes late are accepted, later ones are dropped, and state
  older than the watermark is evicted so the job can run indefinitely.
- **Explicit schema** — events are parsed with a declared `StructType`
  rather than schema inference, so a malformed producer change fails
  loudly instead of silently nulling columns.
- **Producer key + delivery failures** — `src/producer.py` keys every
  event by `user_id`, because Kafka guarantees order only within a
  partition and the default partitioner hashes the key: one user's
  click → cart → order then stays on one partition in send order,
  instead of round-robining across partitions with no key. And
  `send()` is asynchronous — `acks="all"` surfaces nothing by itself,
  failure arrives only via the returned future — so the producer
  collects errbacks, flushes, and exits non-zero naming the failed
  `event_id`s rather than printing "Done" for events that never landed.
- **Batch validation** — `src/batch_validation.py` re-reads the Delta
  table in batch mode and fails on null keys, duplicate `event_id`s
  (the exactly-once claim, checked rather than assumed) or negative
  amounts, collecting every problem in one aggregation pass instead
  of a `count()` scan per check. An empty table also fails unless
  `--allow-empty` is passed: zero rows with zero problems is exactly
  what a stream that never landed anything looks like. The same
  table serves both the stream and batch QA, which is the lakehouse
  point.

## Layout

```
docker-compose.yml        single-broker Kafka (KRaft, no ZooKeeper)
src/producer.py           synthetic clickstream/order events
src/stream_to_delta.py    Kafka -> Delta streaming job (+ DLQ split)
src/batch_validation.py   batch counts + quality checks over the table
```
