# Senior Data Engineer Technical Assessment

**Venus Ta Kai Yan**

At SBS Transit, I worked on a data platform that used AWS Glue, Lake Formation and DataZone, and helped move datasets from Hudi to Iceberg. A lesson I bring to this assessment is that a job can run successfully and still produce data people shouldn't use. Here I chose Python and SQLite for the small sample. For production, I'd keep the same principles: preserve what arrived, explain what didn't pass validation, and measure the bottleneck before adding compute.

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

### What I found in the source

The 34 source rows cover **9 participant IDs and 5 courses**. Two participant IDs appear under different names, and one participant–course pair occurs more than once.

| Finding | Why it matters and what I did |
|---|---|
| The same participant ID appears as **Fiona W** and **Fiona Wong** in the supplied sample. | Counting names would split one learner into two. I kept both enrolment rows as submitted and flagged the name variation. I would ask the source owner which name is canonical rather than infer it from the longer spelling. |
| The source uses five date formats. Two values stand out: `2023-02-29` and `1900-06-10`. | The first is impossible because 2023 was not a leap year. The second is a valid date, but falls outside the configurable 2000–2100 sample window. I quarantined them for different reasons rather than shifting the dates or guessing a year. |
| The source repeats a participant–course pair. | A repeated pair may represent a valid second registration. I check the **enrolment ID** for replays instead of deduplicating by participant and course. |
| The brief says `enrolments`, while the supplied SQLite table is `enrollments`. | I use the actual table name in the script and the report. |

On the platform work I've done, being able to rerun a file without duplicating records was as important as getting the initial load to work. Here, a file fingerprint plus source row number handles exact replays. An identical enrolment already present from another file is logged as a duplicate; an existing enrolment ID with different values is quarantined. A legitimate correction needs a separate, traceable reprocessing path.

I also reconcile money, not just row counts. Amounts must be non-negative and valid to the cent. Subsidy plus credits cannot exceed the course fee, but can be lower if co-payment is allowed. The supplied database uses floating-point columns; I'd use fixed-precision decimals or integer cents in production.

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

### ER diagram: participants, enrolments and courses

This is the **proposed production model**, not a claim that the sample SQLite schema was redesigned.

```mermaid
erDiagram
    CET_CENTRE ||--o{ ENROLMENT : submits
    PARTICIPANT ||--o{ ENROLMENT : makes
    COURSE ||--o{ ENROLMENT : receives
    CET_CENTRE {
        string centre_id PK
    }
    PARTICIPANT {
        string participant_key PK
        string canonical_name
    }
    COURSE {
        int course_id PK
        string course_name
    }
    ENROLMENT {
        string enrolment_key PK
        string centre_id FK
        int source_enrolment_id
        string participant_key FK
        int course_id FK
        date course_date
        decimal amount
        decimal subsidy
        decimal credits_used
    }
```

Each enrolment links **one participant** to **one course**. That makes enrolment the link in the many-to-many relationship between people and courses. If centres can issue the same enrolment ID, use `(cet_centre_id, enrollment_id)` to distinguish their records. Confirm whether participant IDs are shared across centres before linking learners.

### ER diagram: course prerequisites

Both foreign keys point back to the **same** course table: one identifies the course being taken, the other the course it requires. For example, a rule that Course C requires Course B is one row in `COURSE_PREREQUISITE`.

```mermaid
erDiagram
    COURSE ||--o{ COURSE_PREREQUISITE : defines
    COURSE ||--o{ COURSE_PREREQUISITE : qualifies_for
    COURSE {
        int course_id PK
        string course_name
    }
    COURSE_PREREQUISITE {
        int course_id PK, FK
        int required_course_id PK, FK
        date effective_from PK
        date effective_to
    }
```

I'd validate missing references, self-links and cycles, and disallow overlapping effective periods for the same pair. Dated rules let old registrations be judged against the requirements in force at the time. I've worked with Type 2 history on data pipelines before, and I wouldn't apply it to everything: a real change to eligibility can alter historical reporting, whereas a spelling correction normally shouldn't create a new business event.

My experience with Glue data-quality checks and governance also shapes the Gold layer: before publishing, I'd reconcile the totals back to Silver, restrict learner-level fields through Lake Formation, and use DataZone to help users find approved datasets. After working on the Hudi-to-Iceberg migration, I'd still benchmark actual Athena queries and check file sizes before deciding what to partition or pre-aggregate.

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

My experience investigating AWS Glue resource usage taught me to separate time spent doing work from time spent waiting. Here I'd time reads, serialisation, requests, retries and writes on a sample with different description lengths. Then I'd compare those timings with endpoint metrics such as `ModelLatency`, `OverheadLatency`, errors and utilisation. That lets me distinguish a slow caller from a saturated model instead of assuming either is the cause.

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

For the offline backfill, I'd pilot [SageMaker Batch Transform](https://docs.aws.amazon.com/sagemaker/latest/dg/batch-transform.html). I'd benchmark total elapsed time and cost per million successful predictions, including staging and publishing. Keep the real-time endpoint for requests that need an immediate answer. I would start with a small benchmark: compare a tuned endpoint with Batch Transform on the same input and model version, then increase capacity only where it improves end-to-end throughput without raising cost or errors beyond the agreed limits.

For later runs, re-score only new, changed or failed inputs. Reuse a prediction only when the model is deterministic and all relevant inputs match, including the model and preprocessing versions. Checkpoint by shard so a single failure doesn't restart the full backfill. Before publishing, reconcile how many descriptions were expected, scored, reused or failed.
