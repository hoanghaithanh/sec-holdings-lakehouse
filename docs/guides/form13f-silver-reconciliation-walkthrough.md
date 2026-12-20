# How Silver checks the dollar unit and the filing totals (M2 slice S4)

A walkthrough of the two warn checks that slice S4 adds to the `silver_form13f` asset, written
for someone new to Dagster and Spark. Read
[How Silver holdings work](form13f-silver-holding-walkthrough.md) first: these checks read the
holding and filing tables that slices S1 and S2 write. Rules: [M2 spec](../specs/m2-silver.md)
("Data quality rules", SDQ9 and SDQ12; "Value-unit normalization"); how to read their numbers:
[runbook](../runbooks/form13f-silver.md), "Warn counts worth a look".

## The big picture

Silver already proves that its own arithmetic is right: SDQ5 checks that `value_usd` is
`value_reported` x 1000 before 2023-01-03 and x 1 after. What SDQ5 cannot see is whether the
**filer** followed the rule. Two new checks look at the data itself:

1. **SDQ9, unit sanity** (holding table). Divide each line's dollar value by its share count and
   you get a price per share. Real share prices sit roughly between $1 and $1,000. If a data set's
   median price is $0.03 or $50,000, the unit rule is wrong for that data set. If one filing's
   median is that far off, that filer probably used the other unit.
2. **SDQ12, table totals** (filing table). Every 13F has a summary page that says "my table has
   N lines worth V in total". Silver checks that the holding lines it kept really add up to N
   lines and about V.

Both checks only **warn**. They never stop a run: real data has odd but legitimate filings (a
fund of penny stocks, a filer that holds only Berkshire A shares), and the thresholds are first
guesses that the real backfill will tune. Each check keeps up to 5 example accession numbers, so
a person can open the filings behind a number.

The checks already found something real: two filers in the 2026 sample still reported `value`
in thousands, more than three years after the switch to dollars. Apple at 36,331 shares with a
value of 10,512 is $0.29 a share in dollars, or $289 in thousands.

## The building blocks

```mermaid
classDiagram
    direction TB
    class silver_form13f {
        <<Dagster multi-asset>>
        partitions: one per SEC data set
        checks after writing
    }
    class form13f_silver_checks_py {
        <<module>>
        SILVER_CHECKS: adds SDQ9, SDQ12
        unit_sanity(holdings) (failures, metrics)
        table_totals(filings, holdings, quarantine) (failures, metrics)
        silver_check_result(...)
    }
    class silver_schemas_py {
        <<module, constants>>
        PRICE_PER_SHARE_BAND = (1, 1000)
        TABLE_VALUE_TOLERANCE = 0.01
        UNIT_MIX_RATIO = (500, 2000)
        EXAMPLE_LIMIT = 5
    }
    silver_form13f --> form13f_silver_checks_py : after the writes
    form13f_silver_checks_py ..> silver_schemas_py : thresholds
```

The two functions are plain Spark: they take DataFrames and return a number of failures plus a
dictionary of metrics. The asset passes the result to `silver_check_result`, which turns it into
a Dagster `AssetCheckResult` with the metrics as metadata. That split is why most tests can call
the functions on tiny in-memory frames without running Dagster.

## One run

```mermaid
flowchart TD
    W[Writes done: holdings, filings, quarantine] --> R[Read back the data set's rows]
    R --> H[my_holdings: holding rows with _dataset = data set]
    R --> F[filing rows with _dataset = data set]
    R --> Q[quarantine rows of the data set]
    H --> S9[unit_sanity]
    S9 --> S9a[median price of all SH lines]
    S9 --> S9b[median price per filing]
    S9a --> C9{median in 1 to 1000?}
    S9b --> E9{THOUSANDS filing above 1000? DOLLARS filing below 1?}
    C9 --> R9[SDQ9 result on silver/form13f_holding]
    E9 --> R9
    F --> S12[table_totals]
    Q --> S12
    H2[holding rows of the touched periods] --> S12
    S12 --> K{skip: no summary page, confidential, quarantined line}
    K -- compared --> M{line count = table_entry_total? value sum within max of 1% and rounding?}
    M --> R12[SDQ12 result on silver/form13f_filing]
```

## Walking through the code

### 1. The thresholds (`sources/form13f/silver_schemas.py`)

`PRICE_PER_SHARE_BAND = (1.0, 1000.0)` and `TABLE_VALUE_TOLERANCE = 0.01` are the spec's first
guesses. `EXAMPLE_LIMIT = 5` caps the example accessions. They live with the other rule constants
(`DOLLARS_FROM`, `QUARANTINE_BLOCK_RATIO`), so tuning them is a one-line, reviewed change.

### 2. SDQ9: `unit_sanity(holdings)`

1. Keep only `SH` lines with a positive share count. `PRN` lines count dollars of principal, not
   shares, so a "price" for them means nothing; a line with 0 shares has no price.
2. `price = value_usd / shares_or_principal`, as a double.
3. One aggregation gives the line count and the data set median (`percentile_approx`, Spark's
   built-in approximate percentile, cheap on millions of rows).
4. A second aggregation groups by filing and takes each filing's median, then counts:
   - `thousands_filings_above_band`: filed before 2023-01-03 (`THOUSANDS`) with a median above
     $1,000. Silver multiplied by 1000, so a filer that already wrote dollars looks 1000 x too
     expensive.
   - `dollars_filings_below_band`: filed from 2023-01-03 (`DOLLARS`) with a median below $1. A
     filer that still wrote thousands looks 1000 x too cheap.
5. `failures` = (1 if the data set median is outside the band) + both counts. Any failure turns
   the check yellow (warn).

Why the median? A single mispriced line (a warrant, a typo) should not move the answer. Half the
lines of a data set would have to be wrong before its median leaves the band.

### 3. SDQ12: `table_totals(filings, holdings, quarantine)`

1. Group the holding lines of the data set's filings by accession: line count and the sum of
   `value_reported`. Both sides of the comparison are in the filing's own unit, so no conversion
   is needed.
2. Left join that onto the filings, so a holdings report with no lines at all still shows up
   (with 0 lines), and mark filings that have a line in quarantine.
3. Skip, and count, filings that cannot add up:
   - no summary page (`table_entry_total` and `table_value_total_reported` both null: notices);
   - `is_confidential_omitted = true`: the filer left lines out on purpose;
   - a quarantined line: Silver dropped it, so the sum is short by design.
4. For the rest:
   - `entry_count_mismatch`: line count differs from `table_entry_total` (exact).
   - `value_total_mismatch`: `|sum - total| > max(1% of total, number of lines)`. Each line and
     the total are rounded on their own, so a sum of 300 rounded lines can be off by up to about
     one unit per line.
5. `failures` = filings with either mismatch.
6. `unit_mix_suspects` (a metric, not an extra failure) counts compared filings whose sum is
   between 500 and 2000 times the total, or the inverse. Those lines and that total were filed in
   different units: the spec leaves open whether `tablevaluetotal` always follows the same unit
   rule as `value`, and this count answers it on real data.

## Who talks to whom

```mermaid
sequenceDiagram
    participant A as silver_form13f
    participant D as Delta tables
    participant C as form13f_silver_checks
    participant G as Dagster
    A->>D: MERGE holdings, MERGE filings, replace quarantine
    A->>D: read back filings, holdings (pruned to touched periods), quarantine
    A->>C: unit_sanity(my_holdings)
    C-->>A: failures, metrics (one row each aggregation)
    A->>C: table_totals(filings of data set, holdings, quarantine)
    C-->>A: failures, metrics
    A->>G: yield SDQ9 and SDQ12 AssetCheckResults (severity WARN)
```

## Safety nets

- **Warn only.** Neither check is blocking (`blocking=False` in the spec), so a strange filer
  never stops a backfill. A test asserts the flags (AC16).
- **No unbounded collect.** Every metric comes from an aggregation that returns one row; the
  example list is sorted and sliced to 5 inside Spark before it reaches the driver.
- **Independent of the cleaning code.** SDQ9 looks at prices, not at how `value_usd` was
  computed, so it catches a wrong rule even if SDQ5 (which checks the arithmetic) passes.
- **Reads what it needs.** The holdings read is the one the other post-write checks already use,
  pruned to the periods the run touched.

## Tests

`tests/test_form13f_silver_reconciliation.py` calls the two functions on in-memory frames:

| Test | What it proves |
|---|---|
| `test_sdq9_passes_on_normal_prices_in_either_unit` | the real AMD (2022, thousands) and MSFT (2026, dollars) lines are sane |
| `test_sdq9_counts_filings_in_the_wrong_unit` | an early adopter and a late filer are each counted and named |
| `test_sdq9_flags_a_data_set_whose_median_is_off` | every line x 1000: the data set median leaves the band |
| `test_sdq9_ignores_principal_amounts_and_zero_shares` | `PRN` and 0-share lines take no part |
| `test_sdq9_on_no_share_lines` | no `SH` line: passes, no median |
| `test_sdq9_keeps_a_handful_of_examples` | the example list stops at `EXAMPLE_LIMIT` |
| `test_sdq12_passes_when_lines_add_up` | exact match, and an empty report with total 0 |
| `test_sdq12_allows_rounding_and_one_percent` | both tolerances, at their edge |
| `test_sdq12_counts_count_and_value_mismatches` | count, value, both, and a report with no lines |
| `test_sdq12_skips_filings_that_cannot_add_up` | notices, confidential omissions, quarantined lines |
| `test_sdq12_compares_in_the_filing_unit` | thousands against thousands, no conversion |
| `test_sdq12_counts_lines_and_total_in_different_units` | a sum 1000 x the total, and 1/1000 of it, are named as unit mixes |

In `tests/test_form13f_silver_asset.py` (no extra asset runs, it reuses lakes the file builds):

- `test_real_unit_sanity_and_table_totals`: on the three real samples, every data set median is
  between $1 and $1,000 (AC10 on the samples: $35, $85 and $91), no early adopter, the two 2026
  filers that still used thousands are named, and SDQ12 reaches every filing with a summary page.
- `test_holding_rules_cleaning_and_reason_codes`: SDQ12 skips the four filings that lost a line to
  quarantine and compares the one clean filing.
- `test_every_silver_table_declares_its_checks`: both checks exist and are not blocking.

## Glossary

- **Median**: the middle value once sorted; half the values are below it.
- **`percentile_approx`**: Spark's built-in approximate percentile; with 0.5 it is the median.
- **`SH` / `PRN`**: a share count / a principal amount in dollars (bonds).
- **Summary page**: the part of a 13F with `tableentrytotal` (number of lines) and
  `tablevaluetotal` (their total value).
- **Confidential omission**: holdings the SEC let the filer leave out for a while.
- **Early adopter / late filer**: a filer that used dollars before 2023-01-03 / still used
  thousands after it.
- **Warn check**: a Dagster asset check with severity WARN; it records a number and turns
  yellow, but the run goes on.
