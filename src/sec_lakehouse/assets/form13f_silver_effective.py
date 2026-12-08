"""Silver slice S3: `silver.form13f_filing_effective`, the amendment roles (M2 spec, ADR-004).

An unpartitioned asset downstream of `silver/form13f_filing`. It is part of
`form13f_silver_job`, so every Silver run for one data set ends by recomputing the roles of
every filing from the whole filing table:

1. Read `silver.form13f_filing` (small: one row per filing) and give each filing its role.
2. Compare with the table and `MERGE` only the rows that changed: insert new filings, update
   changed roles, delete filings that left Silver. Unchanged rows keep their run id (AC7).
3. Checks after writing: SDQ1, SDQ2, SDQ8 (block) and the SDQ8 counts (warn).

The roles depend on the filing table alone, so the step is idempotent, and the last run of a
backfill gives the same table whatever order the data sets ran in (ADR-004, AC8).
"""

# No `from __future__ import annotations` here: Dagster inspects the context annotation at runtime.
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any

from dagster import (
    AssetCheckResult,
    AssetExecutionContext,
    AssetKey,
    MaterializeResult,
    MetadataValue,
    asset,
)

from sec_lakehouse.assets.form13f_silver import (
    SILVER_KEYS,
    SilverQualityError,
    blocking_failures,
)
from sec_lakehouse.assets.form13f_silver_checks import (
    EFFECTIVE_TABLE,
    FILING_TABLE,
    key_problems,
    silver_check_result,
    silver_check_specs,
)
from sec_lakehouse.delta_tables import (
    DELETE,
    INSERT,
    OP,
    UPDATE,
    change_set,
    ensure_table,
    merge_change_set,
)
from sec_lakehouse.resources import LakehouseStorage, SparkResource
from sec_lakehouse.sources.form13f.silver_effective import (
    EFFECTIVE_OUTPUT,
    effective_set_problems,
    effective_warn_counts,
    resolve_roles,
)
from sec_lakehouse.sources.form13f.silver_schemas import (
    EFFECTIVE_KEYS,
    EFFECTIVE_NAME,
    FILING,
    QUARANTINE,
    effective_schema,
)

EFFECTIVE_KEY = AssetKey(["silver", EFFECTIVE_NAME])

# The SDQ8 counts that point at a possible problem; the rest only profile the data.
_WARN_ON = (
    "base_missing",
    "groups_without_base_candidate",
    "notice_restatements_after_base",
    "quarantined_restatements_in_a_group",
)


class SilverFilingMissingError(RuntimeError):
    """`silver.form13f_filing` does not exist yet."""


@asset(
    key=EFFECTIVE_KEY,
    deps=[SILVER_KEYS[FILING_TABLE]],
    check_specs=silver_check_specs({EFFECTIVE_TABLE: EFFECTIVE_KEY}),
    group_name="form13f_silver",
    description="One row per 13F filing with its role in the effective report of its filer and "
    "period (BASE, ADDITION, SUPERSEDED, NOT_HOLDINGS, UNCLASSIFIED). Recomputed from "
    "silver/form13f_filing on every Silver run; not partitioned.",
    compute_kind="spark",
    # One Delta writer at a time across Bronze and Silver (ADR-002, ADR-005).
    pool="delta_writes",
)
def silver_form13f_filing_effective(
    context: AssetExecutionContext, spark: SparkResource, storage: LakehouseStorage
) -> Iterator[MaterializeResult[None] | AssetCheckResult]:
    """Recompute the amendment roles of every filing; re-runnable (ADR-004)."""
    from delta.tables import DeltaTable
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    run_id = context.run.run_id
    # Unpartitioned, but usually run inside a partitioned Silver run: record which data set.
    trigger = context.run.tags.get("dagster/partition", "none")
    processed_at = datetime.now(UTC)
    session: Any = spark.get_session()

    filing_path = storage.table_path("silver", FILING.name)
    if not DeltaTable.isDeltaTable(session, filing_path):
        raise SilverFilingMissingError(
            f"{filing_path} does not exist: run form13f_silver_job for a data set first"
        )
    effective_path = storage.table_path("silver", EFFECTIVE_NAME)
    # Created by the same Silver run that created the filing table.
    quarantine_path = storage.table_path("silver", QUARANTINE.name)
    ensure_table(session, effective_path, effective_schema(), None)

    filings = session.read.format("delta").load(filing_path)
    current = session.read.format("delta").load(effective_path).select(*EFFECTIVE_OUTPUT)
    roles = resolve_roles(filings)
    changes = (
        change_set(roles, current, EFFECTIVE_KEYS, EFFECTIVE_OUTPUT)
        .withColumn("_silver_processed_at", F.lit(processed_at).cast("timestamp"))
        .withColumn("_silver_run_id", F.lit(run_id))
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    try:
        ops = {r[OP]: int(r["count"]) for r in changes.groupBy(OP).count().collect()}  # <= 3
        if ops:
            merge_change_set(session, effective_path, changes, EFFECTIVE_KEYS, None)
    finally:
        changes.unpersist()

    # Small, and read by about ten check queries: keep it in memory for them.
    effective = (
        session.read.format("delta").load(effective_path).persist(StorageLevel.MEMORY_AND_DISK)
    )
    quarantine = session.read.format("delta").load(quarantine_path)
    try:
        rows = effective.count()
        keys = key_problems(effective, EFFECTIVE_KEYS)
        problems = effective_set_problems(effective, filings)
        counts = effective_warn_counts(effective, quarantine)
    finally:
        effective.unpersist()
    context.log.info(
        "filing_effective after %s: inserted %d, updated %d, deleted %d; %s",
        trigger,
        ops.get(INSERT, 0),
        ops.get(UPDATE, 0),
        ops.get(DELETE, 0),
        ", ".join(f"{k} {v}" for k, v in counts.items()),
    )

    results = [
        silver_check_result(
            "SDQ1",
            EFFECTIVE_KEY,
            trigger,
            int(rows == 0),
            table=EFFECTIVE_TABLE,
            metrics={"rows": rows},
        ),
        silver_check_result(
            "SDQ2",
            EFFECTIVE_KEY,
            trigger,
            sum(keys.values()),
            table=EFFECTIVE_TABLE,
            metrics=keys,
        ),
        silver_check_result(
            "SDQ8",
            EFFECTIVE_KEY,
            trigger,
            sum(problems.values()),
            table=EFFECTIVE_TABLE,
            metrics=problems,
        ),
        silver_check_result(
            "SDQ8_COUNTS",
            EFFECTIVE_KEY,
            trigger,
            sum(counts[name] for name in _WARN_ON),
            table=EFFECTIVE_TABLE,
            metrics=counts,
        ),
    ]
    yield MaterializeResult(
        asset_key=EFFECTIVE_KEY,
        metadata={
            "path": MetadataValue.path(effective_path),
            "row_count": MetadataValue.int(rows),
            "inserted": MetadataValue.int(ops.get(INSERT, 0)),
            "updated": MetadataValue.int(ops.get(UPDATE, 0)),
            "deleted": MetadataValue.int(ops.get(DELETE, 0)),
            "after_dataset": MetadataValue.text(trigger),
        },
    )
    yield from results
    failed = blocking_failures(results)
    if failed:
        raise SilverQualityError(
            f"filing_effective: blocking checks failed after writing: {', '.join(failed)}. "
            "Fix the cause and rerun form13f_silver_job."
        )
