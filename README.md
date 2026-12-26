# DriftGuard

**Schema-drift detection and AI triage for files that land on S3 before they are loaded into Snowflake.**

Clients send files whose layout changes without warning: a column is renamed, a number turns into text, a column disappears, a new one appears. A load that matches columns by name then *succeeds* but fills the renamed column with NULLs, so bad data reaches reports unnoticed. DriftGuard checks every file against an expected schema **before** it is loaded, fixes the changes that are safe to fix, blocks the ones that are not, and hands the rest to an AI agent that investigates and alerts a person.

---

## Contents

1. [Capabilities](#capabilities)
2. [Architecture](#architecture)
3. [How a file is processed](#how-a-file-is-processed)
4. [Drift types and outcomes](#drift-types-and-outcomes)
5. [The AI agent](#the-ai-agent)
6. [Data model](#data-model)
7. [Scheduling](#scheduling)
8. [Configuration](#configuration)
9. [Repository layout](#repository-layout)
10. [Getting started](#getting-started)
11. [Testing](#testing)
12. [Design decisions](#design-decisions)
13. [Known gaps](#known-gaps)

---

## Capabilities

| Capability | What it does |
|---|---|
| **Pre-load schema check** | Reads each incoming file's columns and types with `INFER_SCHEMA` and compares them with a registry of the expected schema. |
| **Seven drift types** | Renamed, added and removed columns; type-family change; precision widened or lost; nullability change. |
| **One decision per file** | The worst drift wins: `NO_DRIFT`, `AUTO_HEAL`, `AUTO_HEAL_AND_NOTIFY`, `NOTIFY` or `BLOCKED`. |
| **Safe auto-heal** | Adds a new column to the target table, or widens a NUMBER column's precision, and records it in the registry. Re-runnable after a crash. |
| **Controlled loading** | Loads clean files with `COPY INTO` (columns matched by name, all-or-nothing, metadata columns filled from the file). Never loads a blocked file. |
| **First-load handling** | When nothing is registered yet, the target table's own columns (`DESC TABLE`) become the baseline. |
| **Empty-file handling** | Empty, header-only and missing files go straight to a person. |
| **Re-run safe** | Events are not logged twice for the same file; Snowflake's load history prevents loading a file twice. |
| **AI triage** | An agent investigates blocked events with four tools, classifies each one, and writes its reasoning to the event table. |
| **Value-level evidence** | A sample-profiling tool compares the values behind a suspected rename, without ever returning raw values. |
| **Alerts** | An HTML email per run (severity, downstream impact, per-event reasoning) and a Slack-formatted summary. |
| **Event-driven runs** | Stream + task graph that runs both notebooks when files land, with a queue table recording the result for each file. |
| **Injection-hardened** | Column names and file names come from client files, so they are bound as parameters, validated before use in SQL, and fenced as data in the agent prompt. |

---

## Architecture

![DriftGuard architecture: ingestion, rule-based detector, data stores and AI agent](docs/architecture.png)

*Click the image to view it full size.* The same flow as a text diagram:

```mermaid
flowchart TD
    S3[("S3 bucket<br/>client files")] --> STAGE["Stage + directory table"]
    STAGE --> STREAM["Stream<br/>DRIFTGUARD_STAGE_FILES"]
    STREAM --> T1["Task: DRIFTGUARD_QUEUE_NEW_FILES<br/>every 5 min, only if the stream has data"]
    T1 --> QUEUE[("DRIFTGUARD_FILE_QUEUE")]
    QUEUE --> T2["Task: DRIFTGUARD_RUN_DETECTOR"]

    subgraph STAGE1["Stage 1: detector notebook (rule-based)"]
        direction TB
        READ["INFER_SCHEMA on the file"] --> FIRST{"Registry empty?"}
        FIRST -- yes --> BASE["Baseline from DESC TABLE of the target"]
        FIRST -- no --> FCHK
        BASE --> FCHK{"File-level checks"}
        FCHK -- "empty / no baseline" --> HUMAN1["NEEDS_HUMAN_REVIEW"]
        FCHK -- ok --> DETECT["detect_drift"]
        DETECT --> OUT{"Outcome"}
        OUT -- NO_DRIFT --> LOAD["COPY INTO target"]
        OUT -- AUTO_HEAL --> HEAL["ALTER TABLE + registry"] --> LOAD
        OUT -- "NOTIFY / AUTO_HEAL_AND_NOTIFY / BLOCKED" --> NOLOAD["Not loaded"]
    end

    T2 --> READ
    REG[("DRIFTGUARD_SCHEMA_REGISTRY<br/>expected schema")] <--> DETECT
    HEAL --> REG
    DETECT --> EVENTS[("DRIFTGUARD_DRIFT_DETECT<br/>status = DETECTED")]
    NOLOAD --> EVENTS
    LOAD --> TARGET[("Target table")]

    EVENTS --> T3["Task: DRIFTGUARD_RUN_AGENT"]

    subgraph STAGE2["Stage 2: agent notebook (AI triage)"]
        direction TB
        CLAIM["Claim: DETECTED to AGENT_CLAIMED"] --> BATCH["One AGENT_RUN call per table"]
        BATCH --> TOOLS["Tools:<br/>get_lineage, get_registry_history,<br/>peek_sample, resolve_event"]
        TOOLS --> RECON["Reconcile + confidence check"]
        RECON --> MAIL["Alert email + Slack summary"]
    end

    T3 --> CLAIM
    TOOLS -- "reads / writes" --> EVENTS
    RECON --> HUMAN2["NEEDS_HUMAN_REVIEW"]
```

**The two stages share exactly one thing:** the drift-event table. Stage 1 writes rows with `STATUS = 'DETECTED'`; stage 2 reads them. Either stage can be run on its own.

### Event status lifecycle

```mermaid
stateDiagram-v2
    [*] --> DETECTED: detector logs a drift
    [*] --> NEEDS_HUMAN_REVIEW: empty file / no baseline
    DETECTED --> AUTO_RESOLVED: detector heals it
    DETECTED --> AGENT_CLAIMED: agent run starts
    AGENT_CLAIMED --> AGENT_RESOLVED: agent classifies it
    AGENT_CLAIMED --> DETECTED: agent call failed, retried next run
    AGENT_CLAIMED --> NEEDS_HUMAN_REVIEW: agent skipped it (reconcile)
    AGENT_RESOLVED --> NEEDS_HUMAN_REVIEW: classified UNKNOWN (confidence check)
```

---

## How a file is processed

For every file (the one in `FILE_NAME` when run by hand, or every `PENDING` row in the queue table in scheduled mode):

1. **Read the file's schema.** `INFER_SCHEMA` returns column names and guessed types. `MD_*` pipeline columns are dropped, names are upper-cased, and types are grouped into families (NUMERIC, TEXT, DATE, TIMESTAMP, BOOLEAN, SEMI_STRUCTURED, BINARY). Failure → outcome `ERROR`, file skipped.
2. **Read the expected schema** from the registry table, and the target table's real columns from `DESC TABLE`.
3. **First load?** If the registry has nothing for this table and the target table is readable, its columns become the baseline (see [First load](#first-load)).
4. **Order the registry by the table's real column order,** so "neighbouring columns" can be used as evidence of a rename. If any registered column is missing from the table, positions are treated as unknown.
5. **File-level checks.** An empty or header-only file → `EMPTY_FILE`. Still no baseline → `NO_BASELINE`. Both are logged as `NEEDS_HUMAN_REVIEW` and the file is not compared or loaded.
6. **Compare columns** (`detect_drift`):
   - added / removed / common columns are found;
   - **renames** are paired: compatible type families **and** (a similar name **or** adjacent positions). Best matches pair first, each column is used once;
   - leftovers become added or removed events;
   - for columns in both: type-family fit, then numeric precision, then (optionally) nullability.
7. **Decide the outcome** from all events. The worst event wins.
8. **Log the events** that are not already logged for this exact file, with status `DETECTED`. Each event carries `stage_path`, `file_name` and `target_table` inside `DRIFT_DETAILS`.
9. **Heal**, only when the outcome allows it.
10. **Load**, only when the outcome allows it.
11. **Record the result** on the queue row (scheduled mode).

### First load

Tried in this order when nothing is registered for the table:

1. **`BASELINE_FROM_TARGET_TABLE` (default on):** if the target table exists, its columns (minus `MD_*`, with NOT NULL kept) are registered as the baseline (`REGISTERED_BY = 'DRIFTGUARD_TABLE_BASELINE'`), and the file is checked against them like any later file. The table's types were chosen by a person, so they are the real contract.
2. **`AUTO_REGISTER_BASELINE` (default off):** with no usable table, register the *file's own* columns and load it. Off by default because the types would be only what `INFER_SCHEMA` guessed from one file.
3. **Otherwise** → `NO_BASELINE`, logged for a person.

### Auto-heal

Only two changes are ever made to a table, because they are the only ones that leave existing data and queries working:

- **`COLUMN_ADDED`:** `ALTER TABLE … ADD COLUMN`, then a registry row.
- **`PRECISION_WIDENED`:** `ALTER COLUMN … SET DATA TYPE NUMBER(p,s)` when the table column is too narrow and has the same scale; the old registry row is retired (kept, inactive) and a new one added.

Safeguards:

- Names and types must be plain (letters, digits, `_`, `$`); anything else stays `DETECTED` for the agent.
- The registry change and the event update commit **together in one transaction**.
- Safe to re-run: an already-added column is not added again; one failing column does not stop the others.
- If any change cannot be healed, the file is **not loaded** (a by-name load would leave that column empty).
- Never runs for a `BLOCKED` file.

### Loading

`COPY INTO` with `MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE` (column order does not matter, healed columns load into their new table columns) and `ON_ERROR = ABORT_STATEMENT` (all or nothing). `MD_FILENAME`, `MD_FILE_TIMESTAMP` and `MD_INSERT_TIMESTAMP` are filled from the file's metadata, each only if the table has that column. Snowflake's load history makes a repeated load a no-op (`ALREADY_LOADED`). Set `LOAD_FILES = False` for a dry run.

---

## Drift types and outcomes

### Drift types

| Drift type | Rule | Severity | Blocks load? | Auto-healed? |
|---|---|---|---|---|
| `COLUMN_RENAMED` | Removed + added column, compatible types, similar name (or abbreviation, e.g. `ACCT_NAME` for `ACCOUNTNAME`) or adjacent positions | HIGH | **yes** | no |
| `TYPE_FAMILY_CHANGED` | File values will not load into the registered type. Anything loads into TEXT; TEXT read for a DATE/TIMESTAMP/BOOLEAN column and DATE↔TIMESTAMP are accepted | HIGH | **yes** | no |
| `PRECISION_LOSS` | More decimal places than registered (values would be rounded), or more than 38 digits needed | HIGH | **yes** | no |
| `PRECISION_WIDENED` | More whole-number digits than registered. Smaller values are *not* drift, because `INFER_SCHEMA` sizes types to the data | LOW | no | **yes** |
| `COLUMN_ADDED` | In the file, not registered, not paired as a rename | LOW | no | **yes** |
| `COLUMN_REMOVED` | Registered, not in the file, not paired as a rename | MEDIUM | no (but not loaded) | no |
| `NULLABILITY_CHANGED` | A registered NOT NULL column has empty values. Only with `CHECK_NULLABILITY = True` (default off) | MEDIUM | no (but not loaded) | no |

### Outcomes

| Outcome | When | Healed | Loaded | Events go to |
|---|---|---|---|---|
| `NO_DRIFT` | no events | – | yes | – |
| `AUTO_HEAL` | only added / widened | yes | yes, if every change healed | resolved by the detector |
| `AUTO_HEAL_AND_NOTIFY` | healable + removed/nullability | healable ones | **no** | agent, for the rest |
| `NOTIFY` | only removed/nullability | no | **no** | agent |
| `BLOCKED` | any rename, type change or precision loss | no | **no** | agent |
| `EMPTY_FILE` | no columns, or no data rows | no | no | person |
| `NO_BASELINE` | nothing registered and no usable table | no | no | person |
| `BASELINE_REGISTERED` | first load, file's columns registered | – | yes | – |
| `ERROR` | `INFER_SCHEMA` failed | no | no | – (printed; queue row `ERROR`) |

---

## The AI agent

The agent notebook processes whatever the detector left as `DETECTED`.

**Per run**

1. **Claim** all `DETECTED` events (`AGENT_CLAIMED`), then fetch them (including rows an earlier run left claimed, so they are retried).
2. **Install the four tools** (`CREATE OR REPLACE PROCEDURE`, safe to repeat).
3. **Batch by target table**, at most `MAX_EVENTS_PER_AGENT_CALL` (25) events per call, so each call has its own time and token budget (120 s / 32k tokens).
4. **Call `SNOWFLAKE.CORTEX.AGENT_RUN`** once per batch. A failed call returns only its events to `DETECTED`; the other batches still run, and the cell then fails so the problem is visible.
5. **Reconcile:** events still `AGENT_CLAIMED` (skipped, or out of budget) → `NEEDS_HUMAN_REVIEW`.
6. **Confidence check:** events classified `UNKNOWN` → `NEEDS_HUMAN_REVIEW`.
7. **Re-read** the events, so the alert shows the agent's real classification, then **send the email** and print a Slack-formatted summary.

**Tools** (stored procedures the model may call)

| Tool | Called | Does |
|---|---|---|
| `DRIFTGUARD_GET_LINEAGE` | once per table | Reads `SNOWFLAKE.ACCOUNT_USAGE.OBJECT_DEPENDENCIES` for objects that depend on the table: the blast radius |
| `DRIFTGUARD_GET_REGISTRY_HISTORY` | once per table | Last 50 registry rows for the client and table: has this kind of change happened before? |
| `DRIFTGUARD_PEEK_SAMPLE` | once per rename, type change or precision-loss event | Profiles the event's column in the file and in the target table (counts, empties, lengths, numeric/date shares, decimal places, value *shapes* such as `Aa Aa` or `9-9-9`); for a rename also reports how many file values already exist in the old column. **Never returns raw values.** Takes only an event id; file, table and columns come from the event row; refuses events outside the current run |
| `DRIFTGUARD_RESOLVE_EVENT` | once per event | Writes the verdict. Labels are trimmed and upper-cased; an invalid classification becomes `UNKNOWN`, an invalid severity `HIGH`. Updates only rows still `AGENT_CLAIMED` |

**Decision playbook** (given to the agent)

| Evidence | Classification | Severity |
|---|---|---|
| Removed + added column of similar type, overlap ≥ 0.5 or matching value shapes | `RENAME` | HIGH |
| Rename with ~0 overlap *and* different shapes | `UNKNOWN` (a person decides) | HIGH |
| Number column now holding words such as `N/A` | `SEMANTIC_SHIFT` | HIGH |
| `PRECISION_WIDENED` | `PRECISION_BUMP` | LOW |
| `PRECISION_LOSS` | `PRECISION_BUMP` | HIGH |
| New column that looks legitimate | `LEGITIMATE_NEW_COLUMN` | LOW |
| Column removed intentionally | `LEGITIMATE_REMOVAL` | MEDIUM |
| `NULLABILITY_CHANGED` | `SEMANTIC_SHIFT` | MEDIUM |
| Unsure | `UNKNOWN` | HIGH |

**Prompt-injection defence:** every field that came from a client file is cut to one printable line of at most 200 characters, passed as one JSON object per event, and declared data-only in both the user prompt and the agent's instructions.

---

## Data model

The repository contains **no DDL** for the registry or event tables. The columns below are the ones the code reads and writes; create the tables to match.

**`DRIFTGUARD_SCHEMA_REGISTRY`** (expected schema, one row per column)

`CLIENT_NAME`, `TABLE_NAME`, `COLUMN_NAME`, `DATA_TYPE`, `COLUMN_TYPE_FAMILY`, `IS_NULLABLE`, `IS_ACTIVE`, `REGISTERED_BY` (`DRIFTGUARD_BASELINE`, `DRIFTGUARD_TABLE_BASELINE`, `DRIFTGUARD_AUTO_HEAL`, …), `REGISTERED_AT`

**`DRIFTGUARD_DRIFT_DETECT`** (event log and the hand-off between the stages)

`EVENT_ID`, `LOAD_ID`, `CLIENT_NAME`, `TABLE_NAME`, `DRIFT_TYPE`, `COLUMN_NAME`, `INCOMING_VALUE`, `REGISTERED_VALUE`, `DRIFT_DETAILS` (VARIANT: includes `stage_path`, `file_name`, `target_table`), `STATUS`, `CLASSIFICATION`, `SEVERITY`, `DETECTED_AT`, `RESOLVED_AT`, `RESOLVED_BY`, `NOTIFICATION_SENT_TO` (VARIANT)

**`DRIFTGUARD_FILE_QUEUE`** (created by `setup/driftguard_scheduling.sql`)

`QUEUE_ID`, `RELATIVE_PATH`, `FILE_SIZE`, `LAST_MODIFIED`, `QUEUED_AT`, `STATUS` (`PENDING`, `DONE`, `ERROR`, `IGNORED`), `OUTCOME`, `LOAD_STATUS`, `MESSAGE`, `PROCESSED_AT`

The **target table** is the table cleared files are loaded into. It may carry pipeline columns (`MD_FILENAME`, `MD_INSERT_TIMESTAMP`, …); these are never compared against files.

---

## Scheduling

`setup/driftguard_scheduling.sql` (for an admin; read it before running) creates:

| Object | Role |
|---|---|
| Directory table on the stage | Snowflake's own list of the stage's files |
| Stream `DRIFTGUARD_STAGE_FILES` | Reports each new file once |
| Queue table `DRIFTGUARD_FILE_QUEUE` | Files waiting, and what happened to each |
| Task `DRIFTGUARD_QUEUE_NEW_FILES` | Every 5 minutes, **only when the stream has data**, copies new `.csv` paths into the queue |
| Task `DRIFTGUARD_RUN_DETECTOR` | Runs the detector notebook with the argument `use_file_queue` |
| Task `DRIFTGUARD_RUN_AGENT` | Runs the agent notebook |

In queue mode each file is matched to the `TABLES_TO_CHECK` entry whose `stage_path` is its folder. Files in unconfigured folders, and files whose names contain anything other than letters, digits, `.`, `_` and `-`, are marked `IGNORED`. If the detector fails part-way, its queue rows stay `PENDING` and are retried. A blocked file is `DONE` with outcome `BLOCKED` and is not retried automatically. To retry any file, set its queue row back to `PENDING`.

---

## Configuration

Detector notebook, configuration cell:

| Setting | Default | Meaning |
|---|---|---|
| `TABLES_TO_CHECK` | one example entry | Client, table, stage folder, file and target table to check. Add one entry per table |
| `BASELINE_FROM_TARGET_TABLE` | `True` | On a first load, use the target table's columns as the baseline |
| `AUTO_REGISTER_BASELINE` | `False` | With no usable table, register the file's own columns instead of stopping |
| `CHECK_NULLABILITY` | `False` | Flag NOT NULL columns that have empty values. Relies on `INFER_SCHEMA` reporting `NULLABLE` from the file's data, so it is opt-in |
| `LOAD_FILES` | `True` | `False` = dry run: detect and heal, do not load |
| `LOAD_FILE_FORMAT` | placeholder | Must have `PARSE_HEADER = TRUE` (matching by name) |
| `LOAD_METADATA_COLUMNS` | 3 columns | Target columns filled from the file's metadata |
| `FILE_QUEUE_TABLE`, `FILE_QUEUE_STAGE` | placeholders | Queue table and stage for scheduled mode |

Agent notebook, configuration cell: `DRIFT_TABLE`, `UDF_SCHEMA`, `ORCHESTRATION_MODEL`, `NOTIFICATION_EMAIL`, `NOTIFICATION_INTEGRATION`, `MAX_EVENTS_PER_AGENT_CALL`. The agent's warehouse is named in the request body (`tool_resources`).

All database, schema, stage, warehouse, integration and table names in this repository are **placeholders** (`MY_DB`, `MY_SCHEMA`, `UTILS_SCHEMA`, `S3_STAGE`, `CSV_WITH_HEADER_FORMAT`, `MY_WH`, `EMAIL_NOTIFICATION_INTEGRATION`, `SAMPLE_ACCOUNTS`, `alerts@example.com`). Replace them before running anything.

---

## Repository layout

| Path | What it is |
|---|---|
| `drift_detection_layer.ipynb` | Stage 1: the detector (12 cells) |
| `AI_reasoning_agent.ipynb` | Stage 2: the agent (14 cells) |
| `setup/driftguard_scheduling.sql` | Directory table, stream, queue table and task graph |
| `docs/architecture.png` | Architecture diagram shown above |
| `tests/test_drift_detection.py` | The detector's functions one at a time: drift rules, outcomes, healing SQL, loading SQL, queue matching |
| `tests/test_detector_end_to_end.py` | The whole detector notebook against a fake Snowflake session |
| `tests/test_agent.py` | Agent prompt, batching, run cell, reconcile and email (needs `pandas`) |
| `tests/test_agent_sql.py` | The agent's label clean-up and Slack ordering SQL, run in SQLite |
| `tests/test_peek_sample.py` | The sample-profiling procedure's body, against a fake session |
| `tests/test_notebook_structure.py` | Every tool has a procedure; each SQL cell's result variable matches its name |

---

## Getting started

Prerequisites: a Snowflake account with Notebooks, Snowpark, Cortex `AGENT_RUN`, a warehouse, a stage over the S3 bucket, a CSV file format with `PARSE_HEADER = TRUE`, and an email notification integration.

1. **Create the registry and event tables** (see [Data model](#data-model)).
2. **Replace the placeholder names** in both notebooks' configuration cells and in the setup script.
3. **Upload the two notebooks** to Snowflake.
4. **Dry run by hand:** set `LOAD_FILES = False`, point `FILE_NAME` at a test file, and run the detector. Check the printed outcome and the rows it logged.
5. **Run the agent notebook** and check the email and the verification query at the end.
6. **Turn on loading** (`LOAD_FILES = True`) once the outcomes look right.
7. **Schedule it:** have an admin review and run `setup/driftguard_scheduling.sql`.

---

## Testing

```
python -m unittest discover -s tests -v
```

The tests run every notebook cell against fake Snowflake sessions, so **no Snowflake account is needed**. The agent tests need `pandas` and are skipped without it. No model is called and no email is sent.

Coverage includes: all drift types and outcomes, multiple renames, first loads, empty files, re-runs, a half-finished auto-heal, queue mode, hostile column and file names (quotes, `$$`, line breaks, injection text), the sample-profiling tool (including that no raw value reaches the result), and the agent request, batching and email.

---

## Design decisions

**Why a rename blocks instead of auto-healing.** A rename is detected by guessing from names, types and positions. The load matches by name, so the old column would load as NULL and the new data would be dropped while the load reports success. Mapping the new name onto the old column is the right fix *only if the guess is correct*; a wrong guess puts one column's values into another and corrupts history. A late file costs less than wrong values in a report, so the file waits for confirmation.

**Why an added column is healed.** Adding a column changes nothing that already exists. If the guess was wrong, the worst case is an unused column.

**Why DriftGuard cannot change a column's scale.** Snowflake's `ALTER COLUMN … SET DATA TYPE` can raise a NUMBER column's *precision* in place (`NUMBER(18,2)` → `NUMBER(22,2)`) but cannot change its *scale* (`NUMBER(18,2)` → `NUMBER(18,4)`). Precision only changes the allowed range; scale changes how every stored value is represented. So more decimal places is `PRECISION_LOSS` and blocks: loading `123.4567` into a two-decimal column would silently store `123.46`. The fix is a manual migration: add a column with the new scale, copy the values across, drop the old column, rename the new one, then repair views that select it (column order also changes). Too risky to automate.

**Why `NOTIFY` files are not loaded.** A removed column would load as empty without anyone noticing.

**Why the target table is the first-load baseline.** Its types were chosen by a person. Types inferred from one file are only a guess at the contract.

**Why the agent never sees raw values.** The files are client data. The sample tool returns counts, shapes and an overlap count, which is enough to tell a rename from two unrelated columns.

**Why events are logged per file and de-duplicated.** Each file is its own load decision, but re-running the same file must not log it twice. Events are matched on drift type, column, incoming and registered values within one file.

---

## Known gaps

- **Blocked files are never released automatically.** Nothing reloads a file once its event is resolved, and a confirmed rename is not mapped onto the old column.
- **`NOTIFY` and `AUTO_HEAL_AND_NOTIFY` files are never loaded,** even after review.
- **Slack and PagerDuty are not posted to.** The Slack summary is printed only; the "channel" recorded on a resolved event is a label.
- **The confidence check is weak:** it only catches an `UNKNOWN` label, not a score.
- **One email recipient,** hard-coded in the agent notebook.
- **Concurrent runs are not protected:** two agent runs started together can claim the same events.
- **Text lengths** (`VARCHAR(n)`) are not compared, because `INFER_SCHEMA` reports CSV text as `TEXT`.
- **A rename to a completely different name** is only found when column positions are known.
- **Lineage lags:** `ACCOUNT_USAGE.OBJECT_DEPENDENCIES` is delayed by up to a few hours and only sees Snowflake objects.
- **Events logged before file names were recorded** can be logged once more on their first re-run.
