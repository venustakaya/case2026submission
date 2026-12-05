# Senior Data Engineer Technical Assessment

**Venus Ta Kai Yan**

I used Python and SQLite for the small sample. For production, I'd keep the same principles: preserve what arrived, explain why a record was rejected, and measure the bottleneck before adding compute.

**Verified on the supplied files:** 34 rows read, 32 accepted, 2 quarantined. Rerunning the same file added no duplicates. The prerequisite report found 5 missing requirements across 4 enrolments.

[1. Ingestion](#1-data-ingestion) · [2. Database design](#2-database-design) · [3. Prerequisite reporting](#3-prerequisite-reporting) · [4. Inference at scale](#4-inference-at-scale)

## 1. Data ingestion

**Keep valid records. Set aside questionable ones with a reason.** The [Python script](ingest.py) checks the CSV layout, participant fields, course IDs, dates and money. It converts five date formats to `YYYY-MM-DD` so dates can be compared consistently. The supplied database calls the destination table `enrollments`.

```mermaid
flowchart TD
    A["CET enrolment CSV"] --> B["Check the file layout and fingerprint the file"]
    B --> C{"Has this source row already been processed?"}
    C -->|Yes| R["Skip the replay"]
    C -->|No| D["Validate and standardise the row"]
    D --> E{"What did the checks find?"}
    E -->|New and valid| F["Insert enrolment and log acceptance"]
    E -->|Identical existing record| G["Log a duplicate without inserting"]
    E -->|Invalid or conflicting| H["Log the row and rejection reason"]
```

- **Dates:** An impossible date is rejected. A date outside the configurable 2000–2100 sample window is set aside for the data owner to confirm. I would not guess the corrected value.
- **Money:** Amounts must be non-negative and valid to the cent. Subsidy plus credits cannot exceed the course fee, but can be lower if co-payment is allowed. The supplied database uses floating-point columns; I'd use fixed-precision decimals or integer cents in production.
- **Identity and replay:** Two participant IDs appear under different names. I'd resolve these against the source rather than create a new person based on spelling. A file fingerprint and row number make exact runs safe to repeat. A changed date policy or a corrected source value needs an explicit reprocessing path.

| Reconciliation | Source | Accepted | Quarantined |
|---|---:|---:|---:|
| Enrolments | 34 | 32 | 2 |
| Course fees | 23,900 | 22,200 | 1,700 |
| Subsidies | 10,800 | 10,000 | 800 |
| Credits used | 13,100 | 12,200 | 900 |

### Reproduce the results

Use Python 3 with SQLite JSON functions. Put a local checkout of the [original assessment files](https://github.com/casestudy-2026/assessment/tree/8ee9e05b9a786dd84abf639a4e1457782f04f82b) alongside this repo as `../assessment`. From this repo, run:

```sh
mkdir -p work
cp ../assessment/data/courses.db work/courses.db
python3 ingest.py --csv ../assessment/data/enrolments.csv --db work/courses.db
python3 ingest.py --csv ../assessment/data/enrolments.csv --db work/courses.db
```

The first run accepts 32 rows and quarantines 2. The second skips all 34 previously processed rows, and the database integrity check returned `ok`. Keep the working database private: its audit table retains source rows so the owner can investigate problems.

## 2. Database design

**One enrolment is one registration, not one person–course pair.** A participant can register for the same course more than once. Each registration can have a different date, fee and subsidy, so combining those rows would lose part of the record.

```mermaid
flowchart TD
    A["CET submissions"] --> B["Bronze: keep the original files and receipt details"]
    B --> C["Silver: validate and link participants, courses and enrolments"]
    C -->|Invalid rows| Q["Quarantine: retain the reason for review"]
    C -->|Validated records| D["Gold: publish reporting tables"]
    D --> E["Course uptake, learning credits and compliance"]
```

| Layer | What I'd do |
|---|---|
| **Bronze** | Keep the original file in S3, with the submitting centre, received time and checksum. Keep received time separate from course date so a late submission can still be traced and replayed. |
| **Silver** | Use Glue to standardise dates and money, check unique keys and course references, and reconcile row counts and funding totals. Keep accepted records in Iceberg at production scale. Quarantine bad rows with reasons rather than silently dropping them. |
| **Gold** | Build a fact table with one row per registration, joined to participant, course, centre and date dimensions. Publish monthly funding and participation summaries where they help real queries. Use columnar storage, sensible date partitioning and file compaction; benchmark Athena queries before adding more aggregates. |

Each enrolment links **one participant** to **one course**. That makes enrolment the link in the many-to-many relationship between people and courses. If centres can issue the same enrolment ID, use `(cet_centre_id, enrollment_id)` to distinguish their records. Confirm whether participant IDs are shared across centres before linking learners.

I'd store course prerequisites in a separate course-to-course table and check for missing references, self-links and cycles. If requirements change, keep dated versions so old registrations can be judged against the rules at the time. I'd apply the same historical treatment to meaningful changes such as eligibility, not to simple spelling corrections. Before publishing Gold, reconcile the totals back to Silver and restrict learner-level access through Lake Formation.

## 3. Prerequisite reporting

**For every required course, look for an earlier enrolment by the same learner.** The [SQL query](prerequisites.sql) expands the course's prerequisite list, then uses `NOT EXISTS` to report each required course with no qualifying match. The history index helps SQLite look up a participant, course and date together.

```mermaid
flowchart TD
    A["Start with an enrolment"] --> B["List its course's direct prerequisites"]
    B --> C{"Same learner enrolled in this required course earlier?"}
    C -->|Yes| D["This requirement is met under the sample rule"]
    C -->|No| E["Report one missing prerequisite"]
```

For example, if Course C requires A and B, and the learner only took A earlier, the report returns one row for missing B. If both are missing, it returns two rows for the same enrolment.

The sample has course dates, but not registration timestamps or completion status. **An earlier course date is a proxy, not proof of completion.** Same-day records do not count. In production, I'd compare actual completions with the requirements in force when the learner registered.

**Result:** 5 missing prerequisites across 4 enrolments and 4 participants. The other 28 accepted enrolments had no missing direct requirement under the sample rule.

To reproduce just the aggregate counts:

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

## 4. Inference at scale

**Measure where time goes first. Then decide whether to improve the endpoint or move the backfill to batch inference.** Processing 200 million descriptions in 60 continuous days works out to **about 39 records per second**. A 24-hour target would need **about 2,315 per second end to end**. That is a planning target, not a measured benchmark.

| What the measurements show | What I'd try |
|---|---|
| The endpoint is mostly idle and the script submits one request at a time. | Reuse connections, send multiple descriptions per request if the model supports it, and increase concurrency gradually. Set a cap so workers don't overwhelm the endpoint. |
| Model latency rises as CPU or GPU utilisation approaches its limit. | Benchmark batch size, instance types and replica count. Check prediction quality before changing the model or its numerical precision. |
| Responses arrive quickly, but results take time to reach storage. | Write outputs in batches and measure storage and partition throughput separately. |

I'd time reads, serialisation, requests, retries and writes on a sample with different description lengths. Then I'd compare those timings with endpoint metrics such as `ModelLatency`, `OverheadLatency`, errors and utilisation. That lets me distinguish a slow caller from a saturated model instead of assuming either is the cause.

```mermaid
flowchart TD
    A["Iceberg course descriptions"] --> B["Glue: select new or changed inputs"]
    B --> C{"Matching prediction for this model and input?"}
    C -->|No| D["Write balanced input shards to S3"]
    D --> E["SageMaker Batch Transform"]
    E --> F["Validate and reconcile the results"]
    C -->|Yes| G["Reuse the validated prediction"]
    F --> H["Merge versioned predictions into Iceberg"]
    G --> H
```

For the offline backfill, I'd pilot [SageMaker Batch Transform](https://docs.aws.amazon.com/sagemaker/latest/dg/batch-transform.html). I'd benchmark total elapsed time and cost per million successful predictions, including staging and publishing. Keep the real-time endpoint for requests that need an immediate answer.

For later runs, re-score only new, changed or failed inputs. Reuse a prediction only when the model is deterministic and all relevant inputs match, including the model and preprocessing versions. Checkpoint by shard so a single failure doesn't restart the full backfill. Before publishing, reconcile how many descriptions were expected, scored, reused or failed.
