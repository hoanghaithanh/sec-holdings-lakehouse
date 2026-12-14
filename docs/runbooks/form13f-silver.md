# Refreshing the Silver 13F tables

How to build Silver for one data set, run the full Silver backfill, rerun a data set, and what to
do after a Bronze re-land or a blocked run. Background: [M2 spec](../specs/m2-silver.md),
[ADR-005](../adr/005-silver-keys-layout-and-write-strategy.md),
[walkthrough](../guides/form13f-silver-filing-walkthrough.md).

As of slice S3, one job, `form13f_silver_job`, refreshes three tables for one data set (one
partition, the same keys as Bronze), then recomputes a fourth one for all data sets:

- `silver/form13f_filing`: one typed row per filing, Delta-partitioned by `period_of_report`;
- `silver/form13f_holding`: one typed row per holding line, with `value_usd` in dollars,
  Delta-partitioned by `period_of_report`;
- `silver/form13f_quarantine`: the Bronze rows that failed a rule, partitioned by `_dataset`;
- `silver/form13f_filing_effective`: one row per filing with its amendment role (`BASE`,
  `ADDITION`, `SUPERSEDED`, `NOT_HOLDINGS`, `UNCLASSIFIED`), not partitioned. It is rebuilt from
  the whole filing table at the end of every run ([ADR-004](../adr/004-amendment-resolution-in-silver.md),
  [walkthrough](../guides/form13f-silver-effective-walkthrough.md)).

A Silver run reads Bronze only: it makes no SEC request and works with `SEC_USER_AGENT` unset.

## Before the first run

- The Bronze data set is loaded and its run was green (`form13f_bronze_job`,
  [Bronze runbook](form13f-bronze.md)). Silver reads SUBMISSION, COVERPAGE, SUMMARYPAGE and
  INFOTABLE. A Silver run refuses a data set whose Bronze tables come
  from different Bronze runs ("half loaded").
- No Bronze backfill is running. Bronze and Silver share the pool `delta_writes` (limit 1), so
  they would only queue behind each other, but a Silver run during a Bronze backfill can read a
  data set that is about to change.
- In the Dagster UI, **Deployment → Concurrency** lists the pool `delta_writes` with limit 1.

On UAT, run the commands below from `~/sec-lakehouse` with the `dc` shortcut from the
[Bronze runbook](form13f-bronze.md#commands-used-below). On ThanhPC use plain `docker compose`.

## Refresh one data set

UI: **Jobs → form13f_silver_job → Partitions**, pick the data set, **Materialize**.

CLI:

```bash
dc exec dagster-daemon dagster job backfill -w /opt/dagster/home/workspace.yaml \
  -j form13f_silver_job --partitions 2022q4 --noprompt
```

Check: the run is green, and `silver/form13f_filing` and `silver/form13f_holding` each show
`inserted`, `updated`, `deleted`, `quarantined` and `superseded` in their metadata. A rerun with
nothing changed in Bronze shows `0, 0, 0` for both and writes no new filing or holding version.
`silver/form13f_filing_effective` shows the same three counts for the whole table; its
`after_dataset` names the data set of the run. A new data set can update old rows there: a 2026
restatement of a 2022 report turns the 2022 original into `SUPERSEDED`.

## Full backfill

```bash
dc exec dagster-daemon dagster job backfill -w /opt/dagster/home/workspace.yaml \
  -j form13f_silver_job --all --noprompt
```

The order of the data sets does not matter: each accession ends up with the copy from the
latest data set that holds it, whichever ran first (ADR-005). The effective table runs after
every data set (54 short extra steps); the last one sees the final filing table, so its roles
do not depend on the order either (ADR-004).

## Rerun one data set

Same command as "Refresh one data set". Safe at any time: it only rewrites rows that differ from
Bronze, and leaves other data sets' rows (and their `_silver_run_id`) alone.

## After a Bronze re-land

If a data set was re-landed in Bronze ([Bronze runbook](form13f-bronze.md)), its Silver rows are
stale until Silver runs again for it. Rerun Silver for that data set, then read the filing
asset's metadata:

- `handed_back_to`: data sets that also hold an accession this data set dropped. Rerun Silver for
  each one listed, so the earlier copy comes back. `none (gone from Bronze)` needs nothing.
- `taken_over_from`: data sets whose rows this run replaced with newer copies. Rerun those too if
  their quarantine rows matter (their old quarantine rows for those accessions stay until then).

## A run that fails SDQ1 (no Silver rows for the data set)

SDQ1 runs after writing. It fails when every filing of the data set was quarantined or is owned
by a later data set. Read SDQ3's metadata (`quarantined`, `superseded`): if every row is
superseded, the data set was fully republished in a later zip and the failure is expected; note
it in the acceptance report. Otherwise treat it like an SDQ6 block below.

## A run blocked by SDQ6 (too many quarantined filings or holding lines)

SDQ6 blocks a data set when more than 1% of its filings, or of its holding lines, would be
quarantined, and nothing is written. The error lists the top reason codes. A quarantined filing
takes all its lines with it (`NO_FILING`), so if `NO_FILING` leads the list, start from the
filings: one bad filing with thousands of lines is enough.

1. Look at the reason codes and `reason_detail` in the failed run's SDQ6 metadata and logs.
2. If the rule is wrong, fix it in a PR. If the data really is bad and should load anyway, add
   the data set to `QUARANTINE_BLOCK_RATIO_OVERRIDES` in
   `src/sec_lakehouse/sources/form13f/silver_schemas.py`, with the reason, in a PR.
3. After it is merged and deployed, rerun the data set.

To look at quarantined rows of one data set, in a Spark shell or notebook:

```python
quarantine = spark.read.format("delta").load("<LAKEHOUSE_ROOT>/silver/form13f_quarantine")
rows = quarantine.where("_dataset = '2022q4'")
rows.select("source_table", "reason_codes", "reason_detail").show(20, truncate=False)
```

The quarantine's `reasons` metadata counts rows per table and code (`infotable:BAD_INTEGER`,
`submission:BAD_DATE`). Holding lines have `source_table = 'infotable'` and their raw line in
`raw_row`.

## A run that fails SDQ8 (effective table)

SDQ8 runs after the effective table is written and blocks the run when a filer and period has two
`BASE` rows, or has an original or restatement but no `BASE`, when an `ADDITION` is not after its
`BASE`, or when the table and `silver/form13f_filing` hold different accessions. The roles are a
pure function of the filing table, so a failure points at a bug in the rule, not at the data:
read the counts in the check's metadata, fix the code in a PR, and rerun any one data set. The
filing, holding and quarantine tables written by the same run are fine; only the effective table
needs the rerun.

To recompute only the effective table (for example after such a fix), materialize
`silver/form13f_filing_effective` on its own in the UI (**Assets → silver/form13f_filing_effective
→ Materialize**). It needs no partition.

## Warn counts worth a look

- SDQ11 (`differing_keys`): accessions or holding lines that another data set also holds with
  different content. The latest data set wins either way; a high count is worth a note in the
  acceptance report.
- SDQ13 (`cusip_format_not_ok`): holding lines whose CUSIP is not 9 letters or digits, kept as
  filed. Real 2013 data has CUSIPs that lost their leading zeros (`1282102` for `001282102`).
- SDQ9 (`sdq9_unit_sanity` on the holding table): the data set's median price per share
  (`value_usd / shares_or_principal` over `SH` lines) should be between $1 and $1,000.
  - `median_outside_band = 1` means the unit rule itself looks wrong for the data set (every line
    x 1000 too big or too small). Stop and report it before you backfill further.
  - `thousands_filings_above_band`: filings before 2023-01-03 whose own median is above $1,000,
    which is what a filer that already used dollars (an early adopter) looks like.
  - `dollars_filings_below_band`: filings from 2023-01-03 whose own median is below $1, which is
    what a filer that still used thousands looks like. The 2026 sample has two
    (`0001906967-26-000006`, `0002107460-26-000003`).
  - `examples` lists up to 5 accessions. A fund that only holds penny stocks, or only Berkshire A
    shares, trips the per-filing counts too, so open a few before drawing conclusions. The unit
    rule stays by filing date; a real pattern goes to Thanh, never into a silent patch.
- SDQ12 (`sdq12_table_totals` on the filing table): per filing, the holding line count should
  equal the summary page's `table_entry_total`, and the sum of `value_reported` should be within
  the larger of 1% and 1 unit per line (for rounding) of `table_value_total_reported`.
  `unit_mix_suspects` counts filings whose sum is about 1000 x (or 1/1000 of) the total, which
  means the lines and the total were filed in different units: open the `examples`. Filings without a
  summary page (notices), with `is_confidential_omitted`, or with a quarantined line are skipped
  and counted. The test samples keep 20 lines per filing, so every compared sample filing
  mismatches; on real data a mismatch rate above a few percent is worth tuning
  `TABLE_VALUE_TOLERANCE` or a closer look at `examples`.
- SDQ8 counts on `silver/form13f_filing_effective` (the whole table, not one data set):
  - `base_missing`: `NEW HOLDINGS` amendments whose filer and period have no original or
    restatement in Silver, usually because the original predates 2013 Q2 or was filed under
    another CIK (M3).
  - `groups_without_base_candidate`: filers and periods with amendments but no original or
    restatement.
  - `notice_restatements_after_base` (Q7): a `13F-NT/A` `RESTATEMENT` after the `BASE`. Silver
    keeps the report; backlog item "13F-NT/A RESTATEMENT semantics" looks at these.
  - `quarantined_restatements_in_a_group` (Q13): a quarantined restatement whose filer and period
    have a `BASE`, which may be the older report the restatement replaced. Fix the quarantine
    reason, then rerun the data set.
  - Profile only: `groups_with_several_originals` (refiled `13F-HR`),
    `same_day_base_candidates` (amendment number or accession decided the `BASE`),
    `amendments_without_amendment_no`, and the row count per role.
