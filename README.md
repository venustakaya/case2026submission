# Senior Data Engineer Technical Assessment

**Venus Ta Kai Yan**

The SQLite implementation handles the sample without a distributed runtime. The production design draws on my experience with AWS Glue, Iceberg and data governance: keep the raw submission replayable, make quality decisions explicit, and measure a bottleneck before adding compute.

**Validated sample result:** 34 source rows, 32 accepted, 2 quarantined. The prerequisite check found 5 missing prerequisites across 4 enrolments and 4 participants. A replay added no rows.

## 1. Data ingestion pipeline

[Python ingestion script](ingest.py) · [Original assessment brief and inputs](https://github.com/casestudy-2026/assessment/tree/8ee9e05b9a786dd84abf639a4e1457782f04f82b)

The script validates the CSV header, identifiers, participant fields and course references. It parses five date formats and stores dates as ISO 8601. It checks non-negative financial values at cent precision and rejects funding above the course fee. It does not require exact equality: learner co-payment may be legitimate, and I would confirm that rule with the data owner. The bundled database uses `enrollments`, even though the brief shows `enrolments`.

A SHA-256 file hash and source row number identify records in the local audit table. Ingestion and audit writes are transactional. Replaying the same file skips already audited rows; an identical enrolment ID in a different batch is a duplicate, while a conflicting payload is quarantined. For corrections I would use an explicit approval and reprocessing path. A replay with a changed date policy is not a correction mechanism. The audit table preserves raw rows for remediation and should have restricted access.

One row contains an invalid calendar date; the other is outside the configurable sample policy (2000–2100). I would ask the source owner to confirm these values rather than silently rolling dates forward. Two participant IDs have inconsistent names; I would resolve those against the identity source, not split participants by spelling. Legitimate repeat registrations are preserved.

### Run locally

Use Python 3 with SQLite JSON functions available. From this repository, place a private checkout of the original assessment beside it as `../assessment` and run:

```sh
mkdir -p work
cp ../assessment/data/courses.db work/courses.db
python3 ingest.py --csv ../assessment/data/enrolments.csv --db work/courses.db
python3 ingest.py --csv ../assessment/data/enrolments.csv --db work/courses.db
```

The first run accepts 32 rows and quarantines 2; the second reports 34 replayed. SQLite's integrity check returned `ok` after both runs. The files used for verification matched the Git blobs in the pinned assessment revision.

| Reconciliation | Source | Accepted | Quarantined |
|---|---:|---:|---:|
| Enrolments | 34 | 32 | 2 |
| Course fees | 23,900 | 22,200 | 1,700 |
| Subsidies | 10,800 | 10,000 | 800 |
| Credits used | 13,100 | 12,200 | 900 |

The supplied SQLite schema uses floating-point columns; for production financial storage I would use fixed-precision decimals or integer minor units. The public repo contains aggregate results, not the original participant data or the working database.

## 2. Database design

| Layer | Grain and transformations |
|---|---|
| Bronze | Immutable CET submission and manifest in S3. Capture centre, batch, schema version, checksum and received time. Keep ingestion time separate from course dates so late data can be replayed without losing source history. |
| Silver | Normalise participants, courses, enrolment transactions and prerequisite relationships. Resolve scoped identities, standardise dates and money, validate references, isolate bad rows with reasons, and reconcile source records and financial totals. Use Glue and Iceberg at production scale; SQLite is sufficient for the sample. |
| Gold | An enrolment fact at one row per registration, with course, participant, centre and date dimensions. Add intentional aggregates for course uptake, monthly disbursement and prerequisite compliance; record each aggregate's grain to avoid double counting. |

A course has many enrolments, but each enrolment references one course. The many-to-many relationship is **participants to courses**. Enrolment is the associative fact: it carries each registration's own dates and funding, so a participant–course pair cannot be the primary key. I would begin with `(cet_centre_id, enrollment_id)` as the source business key unless global uniqueness is guaranteed, and use a surrogate enrolment key where helpful. Participant IDs also need a defined identity scope before combining centres.

For prerequisite rules, use a separate course-to-course bridge with foreign keys, unique pairs for each rule version, and checks for unknown IDs, self-links and cycles. Effective-date that bridge if requirements change. I would use Type 2 history for changes an analyst needs to reconstruct, such as course classification or eligibility, not automatically for typo corrections. That distinction matters because treating every correction as a business event can distort reporting.

At the Silver boundary, track completeness, key uniqueness, referential integrity, validity and financial reconciliation by centre and batch. Distinguish a successfully executed job from data fit for publication. Before publishing Gold, reconcile roll-ups to Silver and validate dimension joins, including how late-arriving dimensions are handled. Start with columnar storage, coarse time partitioning appropriate to query patterns, file compaction and representative Athena benchmarks; add pre-aggregations only where workload warrants them. Restrict learner-level fields through Lake Formation, publish approved datasets through DataZone, and monitor freshness and quality separately from job success.

## 3. SQL reporting

[Prerequisite report query](prerequisites.sql)

The query expands each course's direct prerequisite array, then uses `NOT EXISTS` to find requirements with no qualifying earlier enrolment for the same participant. It returns one row per missing prerequisite; an enrolment can appear more than once. The history index orders participant, course and date to support the lookup.

The data has course dates but no registration timestamps, completion dates or completion statuses. A strictly earlier course date is therefore a **proxy**, not proof that a prerequisite was completed before registration. Same-day records do not qualify. In production I would match the effective prerequisite rule as of registration against actual completion events, and ask the business whether a previously non-compliant registration can independently qualify as a prerequisite.

To reproduce the aggregate result without printing participant records:

```sh
python3 - <<'PY'
import sqlite3
from pathlib import Path

with sqlite3.connect("work/courses.db") as db:
    rows = db.execute(Path("prerequisites.sql").read_text()).fetchall()
    print({"missing": len(rows),
           "enrolments": len({row[0] for row in rows}),
           "participants": len({row[1] for row in rows})})
PY
```

The sample produced **5 missing requirements, 4 affected enrolments and 4 affected participants**. The remaining 28 accepted enrolments had no missing direct prerequisite under this proxy.

## 4. Solution design: 200 million descriptions

**Baseline:** 200 million over 60 continuous days is about **38.6 records/s**. An illustrative 24-hour target needs **2,315 records/s end to end**, about 60 times the baseline. These are planning figures, not a measured SageMaker benchmark.

### Identify what is limiting throughput

Time reads, serialisation, request wait, responses, retries and writes at the client, and measure end-to-end records/s and p50/p95 latency on representative description lengths. Compare those timings with endpoint `ModelLatency`, `OverheadLatency`, invocations, errors, and CPU/GPU utilisation. A lightly loaded endpoint with a growing client queue suggests client or submission limits; saturated accelerators with rising model latency suggest serving capacity; a large gap between response and committed throughput points toward staging or writes. Sequential one-record requests are a hypothesis, not a diagnosis. Ramp one variable at a time until throughput flattens or latency/errors become unacceptable.

### Improve both sides

- **Caller:** Push batches with bounded concurrency and reused API clients, within the model and payload contract. Partition inputs for parallel work, but cap aggregate in-flight requests; do not make one remote call per record from a Spark UDF. Use backoff and jitter for transient errors, durable per-partition checkpoints, and bulk output writes.
- **Serving:** Benchmark model batching, CPU/GPU instance types, preprocessing, replica count and autoscaling against length buckets. Only pursue compilation or quantisation if the model owner confirms acceptable quality on a reference set. Evaluate cost per million successful predictions, not just peak throughput.
- **Offline backfill:** Pilot [SageMaker Batch Transform](https://docs.aws.amazon.com/sagemaker/latest/dg/batch-transform.html) with balanced, independently recoverable S3 shards. Benchmark effective per-instance throughput and scaling before committing to a fleet size. Pick the lowest-cost setup that meets the agreed end-to-end target, including extraction and publication. Keep the real-time endpoint for interactive calls only if that latency requirement exists.

`Iceberg source → Glue selects and shards input → S3 → Batch Transform → validated staging → Iceberg MERGE`

If predictions are deterministic and depend only on the description, reuse them by a hash of the model input, model version and preprocessing version. Validate the assumption before deduplicating; other model inputs must also be part of the key. For subsequent runs, score only new, changed or failed inputs, then fan predictions back to course IDs. Reconcile expected, successful and failed predictions before publishing. Record the source snapshot and model version so a failed shard can be retried without rebuilding the backfill. If measurements show the batch path cannot meet the target at an acceptable cost, use those results to justify a different serving setup rather than assuming more replicas solve it.

[Submission process note](SUBMISSION_NOTES.md)
