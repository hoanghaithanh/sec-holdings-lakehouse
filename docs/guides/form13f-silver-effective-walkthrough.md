# How Silver resolves 13F amendments (M2 slice S3)

A walkthrough of `silver.form13f_filing_effective`, the table that says how each filing takes
part in the "final" report of its filer and quarter. Written for someone new to Dagster, Spark
and Delta Lake. Read [How Silver filings and quarantine work](form13f-silver-filing-walkthrough.md)
first: this slice reads the filing table built there and reuses its change set. Rules:
[M2 spec](../specs/m2-silver.md) (`silver.form13f_filing_effective`, AC11, SDQ8); design:
[ADR-004](../adr/004-amendment-resolution-in-silver.md); how to run it:
[runbook](../runbooks/form13f-silver.md).

## The big picture

A fund manager files a 13F report every quarter. Sometimes it gets the report wrong or leaves
something out, and files an **amendment** (`13F-HR/A`) later, sometimes years later. Each
amendment says what kind it is:

- `RESTATEMENT`: "forget my earlier report, this one is the full list";
- `NEW HOLDINGS`: "add these lines to my earlier report".

Every filing, original or amendment, is its own accession number, and each lands in whichever
SEC data set covers its filing date. Nothing in the data says "this amendment amends accession
X". So if Gold asked "what did filer F hold at the end of 2022 Q2?", it would have to work out
which of F's filings for that quarter count. This slice does that once, in Silver, and stores
the answer as one row per filing:

| `effective_role` | Meaning | Its holdings count? |
|---|---|---|
| `BASE` | the latest original or restatement of the filer and quarter | yes |
| `ADDITION` | a `NEW HOLDINGS` amendment filed after the BASE | yes, on top of the BASE |
| `SUPERSEDED` | replaced by the BASE (an older original, older restatement, or `NEW HOLDINGS` filed before a restatement) | no |
| `NOT_HOLDINGS` | a notice (`13F-NT`, `13F-NT/A`): "my holdings are in someone else's report" | no holdings at all |
| `UNCLASSIFIED` | a `13F-HR/A` without a usable amendment type | no (counted, so someone looks) |

Gold then gets the effective holdings with one join:

```sql
SELECT h.*
FROM silver.form13f_holding h
JOIN silver.form13f_filing_effective e ON e.accession_number = h.accession_number
WHERE h.period_of_report = DATE '2022-06-30'
  AND e.effective_role IN ('BASE', 'ADDITION')
```

A small example, one filer and one quarter:

```mermaid
flowchart LR
  A1["A1 13F-HR<br/>filed 2022-08-10"] -->|replaced by| A3
  A2["A2 13F-HR/A NEW HOLDINGS<br/>filed 2022-09-01"] -->|replaced by| A3
  A3["A3 13F-HR/A RESTATEMENT<br/>filed 2022-10-31<br/><b>BASE</b>"]
  A4["A4 13F-HR/A NEW HOLDINGS<br/>filed 2023-02-01<br/><b>ADDITION</b>"] -->|adds to| A3
```

A1 and A2 are `SUPERSEDED` by A3. The final report is A3's lines plus A4's lines.

## The building blocks

```mermaid
classDiagram
    direction TB
    class silver_form13f {
        <<Dagster multi-asset, slices S1 and S2>>
        partitions: one per SEC data set
        writes: filing, holding, quarantine
    }
    class silver_form13f_filing_effective {
        <<Dagster asset, this slice>>
        not partitioned
        pool: delta_writes
        deps: silver/form13f_filing
        checks: SDQ1, SDQ2, SDQ8, SDQ8 counts
    }
    class silver_effective {
        <<module sources/form13f/silver_effective.py>>
        kind_of(submission_type, amendment_type)
        order_key()
        group_key()
        with_order(filings)
        resolve_roles(filings) DataFrame
        effective_set_problems(effective, filings) dict
        effective_warn_counts(effective, quarantine) dict
    }
    class delta_tables {
        <<module delta_tables.py>>
        ensure_table(path, schema, partition_by or None)
        change_set(new, old, keys, compare)
        merge_change_set(path, changes, keys, None)
    }
    class form13f_silver_job {
        <<Dagster job>>
        filing, holding, quarantine, effective
    }
    silver_form13f_filing_effective ..> silver_form13f : runs after
    silver_form13f_filing_effective --> silver_effective : rules and checks
    silver_form13f_filing_effective --> delta_tables : writes
    form13f_silver_job o-- silver_form13f
    form13f_silver_job o-- silver_form13f_filing_effective
```

The split is the same as in S1 and S2: the **rule** lives in pure DataFrame functions that take
a DataFrame and return one (no reading or writing), so tests can feed them a few hand-made rows;
the **asset** does the I/O.

## Key terms in two minutes

- **Group**: all filings with the same `(cik, period_of_report)`, that is one filer and one
  quarter. Roles are given per group.
- **Base candidate**: a filing that is a full report: an original `13F-HR`, or a `13F-HR/A`
  `RESTATEMENT`.
- **Addition candidate**: a `13F-HR/A` `NEW HOLDINGS`.
- **Order key**: `(filing_date, amendment_no or 0, accession_number)`. "Later" always means
  "greater order key". The accession number is last so that no two filings ever tie.
- **Window function**: a Spark function that computes something over a group of rows but keeps
  every row (unlike `groupBy`, which collapses the group to one row). We use
  `max(...) over (partition by cik, period_of_report)`.
- **Unpartitioned asset in a partitioned job**: the Silver job runs one data set at a time
  (a Dagster partition), but the effective asset has no partitions. Dagster runs it once at the
  end of each partition run.

## One run

```mermaid
flowchart TD
    start([form13f_silver_job for data set X]) --> multi[silver_form13f: filings, holdings, quarantine of X]
    multi -->|failed| stop([effective step skipped:<br/>table keeps its last good state])
    multi -->|succeeded| exists{silver/form13f_filing exists?}
    exists -->|no| err([SilverFilingMissingError])
    exists -->|yes| read[read the WHOLE filing table<br/>one row per filing, small]
    read --> roles[resolve_roles: kind, order key, BASE per group, role]
    roles --> diff[change_set against the current effective table:<br/>insert / update / delete, unchanged rows dropped]
    diff --> merge{any change?}
    merge -->|yes| write[MERGE on accession_number]
    merge -->|no| checks
    write --> checks[SDQ1 rows, SDQ2 keys, SDQ8 rules, SDQ8 counts]
    checks -->|a block check failed| fail([run fails, error names the check])
    checks -->|all block checks pass| done([materialization + check results])
```

Why read the whole filing table and not only data set X? Because one group spans many data
sets: a 2026 restatement of a 2022 report lives in a 2026 data set, but it changes the role of
a 2022 filing. The filing table is small (one row per filing, hundreds of thousands in total),
so recomputing everything costs seconds and nothing has to remember which groups were touched.

## Who talks to whom

```mermaid
sequenceDiagram
    participant D as Dagster run (data set X)
    participant M as silver_form13f
    participant E as silver_form13f_filing_effective
    participant R as silver_effective (rules)
    participant F as Delta silver/form13f_filing
    participant T as Delta silver/form13f_filing_effective
    participant Q as Delta silver/form13f_quarantine
    D->>M: run for partition X
    M->>F: MERGE the filings of X
    M-->>D: materializations + checks
    D->>E: run (no partition)
    E->>F: read all filings
    E->>R: resolve_roles(filings)
    R-->>E: one row per filing with its role
    E->>T: read current rows
    E->>E: change_set(new, current)
    E->>T: MERGE only changed rows
    E->>T: read back
    E->>R: effective_set_problems, effective_warn_counts
    E->>Q: read quarantined restatements (Q13 count)
    E-->>D: materialization + SDQ1, SDQ2, SDQ8, SDQ8 counts
```

## Walking through the code

### 1. Constants and the schema (`sources/form13f/silver_schemas.py`)

The role names (`BASE`, `ADDITION`, ...) and the submission and amendment types are named
constants, so the rule and the checks can't drift apart by a typo. `EFFECTIVE_COLUMNS` declares
the table: the copied filing fields (`cik`, `period_of_report`, `filing_date`,
`submission_type`, `amendment_no`, `amendment_type`), the role columns, and the usual
`_dataset`, `_source_line`, `_silver_processed_at`, `_silver_run_id`. As with every Silver table,
the table is created from this schema before the first write, so a column change is always a
reviewed PR.

### 2. What kind of filing is it? (`kind_of`)

```python
F.when(submission_type == "13F-HR", "BASE_CANDIDATE")
 .when(amended & (amendment_type == "RESTATEMENT"), "BASE_CANDIDATE")
 .when(amended & (amendment_type == "NEW HOLDINGS"), "ADDITION_CANDIDATE")
 .when(submission_type.isin("13F-NT", "13F-NT/A"), "NOT_HOLDINGS")
 .otherwise("UNCLASSIFIED")
```

`F.when(...).when(...).otherwise(...)` is Spark's `CASE WHEN`: the first true branch wins. A
notice amendment can say `RESTATEMENT` or `NEW HOLDINGS` too, but it is checked by submission
type, so it is always `NOT_HOLDINGS`. That is decision Q7: a notice never empties an earlier
report.

### 3. Ordering and the BASE of each group (`order_key`, `with_order`)

```python
ord = struct(filing_date, coalesce(amendment_no, 0), accession_number)
base_ord = max(when(kind == "BASE_CANDIDATE", ord)).over(Window.partitionBy(cik, period))
```

Spark compares two structs field by field, like comparing tuples in Python. So `max` of the
order keys of the base candidates is the order key of the latest base candidate: the BASE.
`when(...)` without `otherwise` is null for other rows, and `max` ignores nulls. A group with no
base candidate gets a null `base_ord`.

`group_key()` uses `coalesce(cik, accession_number)` instead of `cik`: a filing with no CIK (SDQ10
counts those) becomes its own group instead of joining every other CIK-less filing of the
quarter.

### 4. Roles (`resolve_roles`)

With `ord` and `base_ord` on every row, each role is a plain comparison:

| Kind | Test | Role |
|---|---|---|
| base candidate | `ord == base_ord` | `BASE` |
| base candidate | otherwise (it is earlier) | `SUPERSEDED` |
| addition candidate | `base_ord` is null | `ADDITION`, `base_missing = true` |
| addition candidate | `ord > base_ord` | `ADDITION` |
| addition candidate | otherwise | `SUPERSEDED` |
| other | | `NOT_HOLDINGS` or `UNCLASSIFIED` |

The BASE's accession number is simply `base_ord.accession_number`, the last field of the
struct, so no self-join is needed. A BASE points at itself in `base_accession_number`, which
keeps the Gold join simple ("all rows whose base is A3").

### 5. Writing only what changed (asset `silver_form13f_filing_effective`)

The asset calls the same `change_set` as the filing and holding tables: compare new and current
rows on `accession_number`, keep inserts, updates (any business column differs) and deletes
(filings that left Silver). Then `merge_change_set(..., partition_column=None)` applies them in
one Delta `MERGE`. Before this slice, `merge_change_set` always added the partition literals
that make Delta skip folders; with `None` it matches on the key alone, which is fine for a small
unpartitioned table. `ensure_table` got the same `None` option.

Why not just overwrite the table? An overwrite gives the same content but stamps every row with
the new run id every time. The `MERGE` keeps `_silver_run_id` on rows that did not change, which
is what AC7 ("re-running changes nothing") checks.

### 6. Checks after writing

| Check | Level | What it counts |
|---|---|---|
| SDQ1 `sdq1_has_rows` | block | the table has rows |
| SDQ2 `sdq2_key_unique` | block | null or repeated `accession_number` |
| SDQ8 `sdq8_effective_set` | block | groups with two BASEs; groups with an original or restatement but no BASE; ADDITIONs not after their BASE (or pointing at a row that is not a BASE of the same group); SUPERSEDED rows not before the BASE that replaced them (same test); accessions in the filing table but not here, and the other way round |
| SDQ8 counts `sdq8_effective_counts` | warn | rows per role, `base_missing`, groups with no base candidate (Q9), refiled originals, notice restatements after the BASE (Q7), same-day base candidates, amendments without `amendment_no`, quarantined restatements (Q13) |

`effective_set_problems` re-derives the rules from the stored rows instead of trusting
`resolve_roles`, so a bug in the rule shows up as a failed check. "Exactly one BASE" only applies
to groups that have a base candidate: a group with only a `NEW HOLDINGS` amendment (its
original is older than the first data set) has no BASE by design (Q9).

The Q13 count reads the quarantine: a restatement with, say, a bad date is quarantined, so the
older original wrongly stays BASE. The check parses the restatement's CIK and period out of its
`raw_row` JSON (`get_json_object`) and counts those whose group has a BASE in Silver.

### 7. Wiring (`jobs.py`, `definitions.py`)

`form13f_silver_job` now selects the three multi-asset outputs plus the effective asset. Dagster
orders the steps by the dependency on `silver/form13f_filing`, and skips the effective step when
the multi-asset fails, so a failed run never recomputes roles from a half-updated filing table.
Both steps use the `delta_writes` pool, so there is still one Delta writer at a time.

## Safety nets

- **Order independence (AC8).** The roles depend only on the filing table. Each run ends with an
  effective step, and the pool runs one step at a time, so the last step of a backfill sees the
  final filing table whatever order the data sets ran in. A test shuffles the input rows and gets
  the same roles.
- **Idempotent.** Running twice on the same filing table changes 0 rows the second time (test).
- **Deterministic ties.** The accession number ends the order key, so the same input always
  gives the same BASE, even for two amendments on one day with no amendment number.
- **Never an error on odd data.** A missing original gives `base_missing`, an unknown amendment
  type gives `UNCLASSIFIED`; both are counted, neither fails the run.
- **No unbounded collect.** Every check is an aggregation that returns one row; the change-set
  op count is at most three rows.

## Tests

`tests/test_form13f_silver_effective.py`. Except for the first job test, the asset tests write
`silver.form13f_filing` straight from a few rows (`write_filings`) and run only the effective
asset: a run of the filing multi-asset costs about 30 seconds, and the effective step reads
nothing else.


| Test | What it proves |
|---|---|
| `test_restatement_replaces_the_original` | original + restatement: SUPERSEDED + BASE, with the links |
| `test_new_holdings_add_to_the_original` | original + NEW HOLDINGS: BASE + ADDITION |
| `test_new_holdings_before_a_restatement_are_superseded` | the four-filing example above |
| `test_same_day_amendments_are_ordered_by_number_then_accession` | the tie-breaks |
| `test_an_addition_with_no_base_is_flagged` | `base_missing` |
| `test_unclassified_amendments_and_notices_take_no_part` | UNCLASSIFIED, NOT_HOLDINGS, Q7 |
| `test_a_second_original_replaces_the_first` | a refiled `13F-HR` |
| `test_groups_are_per_filer_and_period` | groups, and CIK-less filings stand alone |
| `test_roles_do_not_depend_on_row_order` | shuffled input, same roles |
| `test_sdq8_passes_on_resolved_roles`, `test_sdq8_catches_a_broken_table` | SDQ8 passes on good data and finds each kind of broken row |
| `test_sdq8_counts` | every warn count, including Q7 and Q13 |
| `test_job_runs_both_steps_and_writes_roles` | the only test through the whole job: Bronze, filing multi-asset, then the effective step in one partitioned run |
| `test_writes_declared_table_and_a_rerun_changes_nothing` | declared schema, not partitioned, rerun = 0 changes with run ids kept |
| `test_a_later_restatement_supersedes_and_a_dropped_filing_leaves` | a new restatement flips an old row (new run id only there), a dropped filing is deleted |
| `test_the_result_depends_only_on_the_final_filing_table` | AC8: reaching the same filing table in steps or at once gives the same roles |
| `test_effective_alone_needs_the_filing_table` | clear failure before any Silver run |
| `test_effective_declares_its_checks`, `test_the_silver_job_runs_the_effective_step` | AC16 and the job wiring |

`tests/test_form13f_silver_asset.py::test_real_amendment_roles` runs the asset on the three
real samples: the restatement `0001085146-22-003667` is BASE (its original is not in the sample),
and the notice amendment `0000950123-13-003781` is NOT_HOLDINGS.

## Glossary

- **13F-HR / 13F-HR/A**: a holdings report / an amendment to one.
- **13F-NT / 13F-NT/A**: a notice that another manager reports the holdings / an amendment to it.
- **RESTATEMENT / NEW HOLDINGS**: an amendment that replaces / adds to the earlier report.
- **Accession number**: SEC's unique id of one filing.
- **CIK**: SEC's id of the filer.
- **Group**: the filings of one CIK for one period of report.
- **BASE, ADDITION, SUPERSEDED**: see the first table above.
- **Window function**: computes over a group of rows while keeping every row.
- **Change set**: the rows to insert, update or delete to turn the current table into the new one.
- **MERGE**: a Delta command that applies inserts, updates and deletes in one atomic commit.
- **Pool `delta_writes`**: a Dagster concurrency limit of 1, so only one step writes Delta at a time.
