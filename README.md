# Senior Data Engineer Technical Assessment

**Venus Ta Kai Yan**

At SBS Transit, I helped move datasets from Hudi to Iceberg and worked with AWS Glue, Lake Formation and DataZone. One thing I learned: a job can finish without errors and still produce data people shouldn't use.

For this sample, I chose Python and SQLite. That gave me a simple way to show what went in, what was rejected and why.

**Sample results:** 32 of 34 rows passed validation. Two were set aside. A rerun added no duplicates, and the SQL report found 5 missing prerequisites across 4 enrolments.

[1. Ingestion](#1-data-ingestion) · [2. Database design](#2-database-design) · [3. Prerequisite reporting](#3-prerequisite-reporting) · [4. Inference at scale](#4-inference-at-scale)

## 1. Data ingestion

The [Python script](ingest.py) reads the CSV, checks each row and writes valid enrolments to SQLite. It puts dates in `YYYY-MM-DD` format so the SQL can compare them.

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

The 34 rows cover **9 participant IDs and 5 courses**. These are the findings that shaped my approach:

| Finding | Why it matters and what I did |
|---|---|
| **Fiona W** and **Fiona Wong** share a participant ID. | Counting names would count Fiona twice. Two IDs had name variations. I'd ask the source owner which spelling to use. |
| The file uses five date formats. | `2023-02-29` doesn't exist. `1900-06-10` exists but is outside my sample window of 2000–2100. I set those rows aside for different reasons rather than guessing the intended dates. |
| One learner appears twice for the same course. | That may be a valid repeat registration. I check the enrolment ID for duplicates, not the learner and course pair. |
| The brief says `enrolments`, while the supplied SQLite table is `enrollments`. | I use the actual table name in the script and the report. |

On the data platform, reruns had to be as safe as the first load. Here, I record a file fingerprint and row number so the script can skip rows it has already processed. If another file repeats an existing enrolment ID, the script logs an exact copy as a duplicate and sets conflicting values aside for review.

I check the money as well as the row counts. Subsidy plus credits can't exceed the course fee. They can add up to less if the learner pays the difference. SQLite uses floating-point columns in the supplied database; in production, I'd store amounts as exact decimals or integer cents.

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

The first run accepts 32 rows and sets aside 2. The second skips all 34. SQLite's integrity check returned `ok`. Keep the working database private because its audit table contains source rows.

## 2. Database design

**One row per registration.** The same person can take a course twice, on different dates or with different fees. The model needs to keep both registrations.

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
| **Bronze** | Keep the original file in S3. Record who sent it, when it arrived and its checksum. The arrival date is separate from the course date. |
| **Silver** | Use Glue to standardise dates and money. Check IDs, course references and totals before saving clean records in Iceberg. Keep rejected rows and their reasons. |
| **Gold** | Build a reporting table with one row per registration. Link it to learner, course, centre and date details. Add summaries, such as monthly credit use, when they help answer real queries. |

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

Each enrolment connects one learner to one course. I wouldn't assume two centres use the same ID system. If enrolment IDs are only unique within a centre, I'd use the centre ID and enrolment ID together. I'd check the same thing for participant IDs before linking learners across centres.

### ER diagram: course prerequisites

The two course IDs have different jobs: one identifies the course the learner wants to take; the other identifies the course they need first. If Course C requires B, that's one row in the table below.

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

I'd reject rules that refer to missing courses, point to themselves or create a loop. I'd also date each rule and prevent versions for the same pair from overlapping. That way, an old registration is checked against the rule that applied then.

I've used Type 2 history before. I'd keep a new version when eligibility changes, but not for a spelling correction. Only one of those changes what was true at the time.

At SBS Transit, we used quality checks to decide what was ready to share. Here, I'd match Gold totals back to Silver before publishing, restrict learner details with Lake Formation, and make approved datasets discoverable in DataZone. I'd use real Athena queries to decide where partitioning, compaction or summaries would help.

## 3. Prerequisite reporting

The [SQL query](prerequisites.sql) checks each required course separately. `NOT EXISTS` means: show this requirement if we can't find an earlier enrolment for the same learner. An index on learner, course and date helps SQLite find that history.

```mermaid
flowchart TD
    A["Start with an enrolment"] --> B["List its course's direct prerequisites"]
    B --> C{"Same learner enrolled in this required course earlier?"}
    C -->|Yes| D["This requirement is met under the sample rule"]
    C -->|No| E["Report one missing prerequisite"]
```

If Course C requires A and B, and the learner has an earlier enrolment for A only, the report lists B. If neither exists, it lists both.

**An earlier course date doesn't prove completion.** It's the best signal in this sample, which has no registration timestamps or completion status. Same-day records don't count. In production, I'd check actual completions against the rules in effect at registration.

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

**First, find out where the time goes.** At 200 million descriptions in 60 days, the current rate is about **39 records per second**. Finishing in 24 hours would take about **2,315 per second** across the whole pipeline. That's a target for comparison, not a measured result.

| What the measurements show | What I'd try |
|---|---|
| The endpoint is idle while the script sends one request at a time. | Reuse connections, test sending several descriptions per request, and raise concurrency gradually. |
| The model slows down as CPU or GPU usage nears capacity. | Compare batch sizes, instance types and replica counts. Check model quality before changing how it runs. |
| Responses are fast but results take a long time to save. | Write in batches and measure how quickly storage can keep up. |

When I investigated AWS Glue usage, I learned to separate time spent working from time spent waiting. I'd do the same here: time reading, preparing requests, waiting for responses, retrying and writing results. I'd compare those timings with `ModelLatency`, `OverheadLatency` and endpoint utilisation, using both short and long descriptions.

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

For the first full run, I'd test [SageMaker Batch Transform](https://docs.aws.amazon.com/sagemaker/latest/dg/batch-transform.html) against a tuned endpoint using the same inputs and model version. I'd compare elapsed time and cost per million successful predictions, including reading and saving the data. I'd keep the real-time endpoint for requests that need an immediate answer.

Later, I'd score only new, changed or failed inputs. I'd reuse predictions only if the model is deterministic and the input, model version and preprocessing all match. I'd track progress by file so one failure doesn't restart the whole run. Before publishing, I'd check that every expected input was scored, reused or accounted for as a failure.
