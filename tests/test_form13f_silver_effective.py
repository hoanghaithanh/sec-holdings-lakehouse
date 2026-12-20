"""Amendment roles in `silver.form13f_filing_effective` (slice S3, ADR-004).

Most cases test `resolve_roles` on small in-memory filing frames, which is fast. The asset tests
write `silver.form13f_filing` directly and run only the effective asset, because a run of the
filing multi-asset costs about 30 seconds; one test runs both through Bronze, as the job does.
The real samples are covered in `test_form13f_silver_asset.py`, which already loads them.
"""

from __future__ import annotations

import random
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pytest
from dagster import materialize
from test_form13f_silver_asset import (
    accession,
    bronze_rows,
    checks,
    filing,
    land_bronze,
    materialized,
    read,
)

from sec_lakehouse.assets.form13f_silver import silver_form13f
from sec_lakehouse.assets.form13f_silver_effective import silver_form13f_filing_effective
from sec_lakehouse.delta_tables import ensure_table
from sec_lakehouse.resources import LakehouseStorage, SparkResource
from sec_lakehouse.sources.form13f.silver_effective import (
    EFFECTIVE_OUTPUT,
    effective_set_problems,
    effective_warn_counts,
    resolve_roles,
)
from sec_lakehouse.sources.form13f.silver_schemas import (
    EFFECTIVE_COLUMNS,
    FILING,
    QUARANTINE,
    RUN_COLUMNS,
    filing_schema,
    quarantine_schema,
)

FILING_INPUT = (
    "accession_number string, cik string, period_of_report date, filing_date date, "
    "submission_type string, amendment_no int, amendment_type string, _dataset string, "
    "_source_line bigint"
)
Q1 = date(2024, 3, 31)
NOW = datetime(2024, 9, 1, tzinfo=UTC)


def f(
    acc: str,
    filed: date,
    kind: str = "13F-HR",
    amendment_type: str | None = None,
    no: int | None = None,
    cik: str | None = "0000000001",
    period: date = Q1,
) -> tuple[Any, ...]:
    return (acc, cik, period, filed, kind, no, amendment_type, "2024q2", 2)


def restatement(acc: str, filed: date, no: int | None = 1, **kw: Any) -> tuple[Any, ...]:
    return f(acc, filed, "13F-HR/A", "RESTATEMENT", no, **kw)


def new_holdings(acc: str, filed: date, no: int | None = 1, **kw: Any) -> tuple[Any, ...]:
    return f(acc, filed, "13F-HR/A", "NEW HOLDINGS", no, **kw)


def session(spark: SparkResource) -> Any:
    # A fresh resource: each Dagster run's teardown stops the session it used.
    return spark.model_copy().get_session()


def roles(spark: SparkResource, rows: list[tuple[Any, ...]]) -> dict[str, Any]:
    df = session(spark).createDataFrame(rows, FILING_INPUT)
    return {r["accession_number"]: r for r in resolve_roles(df).collect()}


def role_of(result: dict[str, Any]) -> dict[str, str]:
    return {acc: r["effective_role"] for acc, r in result.items()}


# --- the rule ----------------------------------------------------------------------------------


def test_restatement_replaces_the_original(spark_resource: SparkResource) -> None:
    out = roles(
        spark_resource,
        [f("A1", date(2024, 5, 10)), restatement("A2", date(2024, 6, 1))],
    )
    assert role_of(out) == {"A1": "SUPERSEDED", "A2": "BASE"}
    assert out["A1"]["superseded_by_accession_number"] == "A2"
    assert out["A1"]["base_accession_number"] is None
    assert out["A2"]["base_accession_number"] == "A2"  # a BASE points at itself
    assert out["A2"]["superseded_by_accession_number"] is None
    assert not any(r["base_missing"] for r in out.values())


def test_new_holdings_add_to_the_original(spark_resource: SparkResource) -> None:
    out = roles(
        spark_resource,
        [f("A1", date(2024, 5, 10)), new_holdings("A2", date(2024, 6, 1))],
    )
    assert role_of(out) == {"A1": "BASE", "A2": "ADDITION"}
    assert out["A2"]["base_accession_number"] == "A1"
    assert out["A2"]["base_missing"] is False


def test_new_holdings_before_a_restatement_are_superseded(spark_resource: SparkResource) -> None:
    out = roles(
        spark_resource,
        [
            f("A1", date(2024, 5, 10)),
            new_holdings("A2", date(2024, 6, 1), no=1),
            restatement("A3", date(2024, 7, 1), no=2),
            new_holdings("A4", date(2024, 8, 1), no=3),
        ],
    )
    assert role_of(out) == {"A1": "SUPERSEDED", "A2": "SUPERSEDED", "A3": "BASE", "A4": "ADDITION"}
    assert out["A1"]["superseded_by_accession_number"] == "A3"
    assert out["A2"]["superseded_by_accession_number"] == "A3"
    assert out["A4"]["base_accession_number"] == "A3"


def test_same_day_amendments_are_ordered_by_number_then_accession(
    spark_resource: SparkResource,
) -> None:
    day = date(2024, 6, 1)
    out = roles(
        spark_resource,
        [
            f("A1", date(2024, 5, 10)),
            restatement("A9", day, no=1),  # number 1 comes first, even with a larger accession
            restatement("A5", day, no=2),
        ],
    )
    assert role_of(out) == {"A1": "SUPERSEDED", "A9": "SUPERSEDED", "A5": "BASE"}

    # Same day and same number (or none): the accession number decides.
    out = roles(
        spark_resource,
        [restatement("A5", day, no=None), restatement("A6", day, no=None)],
    )
    assert role_of(out) == {"A5": "SUPERSEDED", "A6": "BASE"}


def test_an_addition_with_no_base_is_flagged(spark_resource: SparkResource) -> None:
    # The original predates the first data set (2013q2), so Silver only has the amendment.
    out = roles(spark_resource, [new_holdings("A2", date(2013, 6, 1), period=date(2012, 12, 31))])
    assert role_of(out) == {"A2": "ADDITION"}
    assert out["A2"]["base_missing"] is True
    assert out["A2"]["base_accession_number"] is None


def test_unclassified_amendments_and_notices_take_no_part(spark_resource: SparkResource) -> None:
    out = roles(
        spark_resource,
        [
            f("A1", date(2024, 5, 10)),
            f("A2", date(2024, 6, 1), "13F-HR/A", None, 1),  # no usable amendment type
            f("A3", date(2024, 7, 1), "13F-NT/A", "RESTATEMENT", 2),  # Q7: never empties
            f("A4", date(2024, 5, 1), "13F-NT"),
            f("B1", date(2024, 5, 1), "13F-NT/A", "NEW HOLDINGS", 1, cik="0000000002"),
        ],
    )
    assert role_of(out) == {
        "A1": "BASE",
        "A2": "UNCLASSIFIED",
        "A3": "NOT_HOLDINGS",
        "A4": "NOT_HOLDINGS",
        "B1": "NOT_HOLDINGS",
    }
    for acc in ("A2", "A3", "A4", "B1"):
        assert out[acc]["base_accession_number"] is None
        assert out[acc]["superseded_by_accession_number"] is None
        assert out[acc]["base_missing"] is False


def test_a_second_original_replaces_the_first(spark_resource: SparkResource) -> None:
    out = roles(spark_resource, [f("A1", date(2024, 5, 10)), f("A2", date(2024, 5, 20))])
    assert role_of(out) == {"A1": "SUPERSEDED", "A2": "BASE"}


def test_groups_are_per_filer_and_period(spark_resource: SparkResource) -> None:
    out = roles(
        spark_resource,
        [
            f("A1", date(2024, 5, 10)),
            f("A2", date(2024, 8, 10), period=date(2024, 6, 30)),
            f("B1", date(2024, 5, 12), cik="0000000002"),
            f("N1", date(2024, 5, 1), cik=None),  # a filing with no CIK stands alone
            f("N2", date(2024, 5, 2), cik=None),
        ],
    )
    assert set(role_of(out).values()) == {"BASE"}


def test_roles_do_not_depend_on_row_order(spark_resource: SparkResource) -> None:
    rows = [
        f("A1", date(2024, 5, 10)),
        new_holdings("A2", date(2024, 6, 1), no=1),
        restatement("A3", date(2024, 6, 1), no=2),
        new_holdings("A4", date(2024, 8, 1), no=3),
        f("B1", date(2024, 5, 12), cik="0000000002"),
        new_holdings("B2", date(2024, 5, 30), cik="0000000002"),
    ]
    first = roles(spark_resource, rows)
    for seed in (1, 2, 3):
        shuffled = rows[:]
        random.Random(seed).shuffle(shuffled)
        assert roles(spark_resource, shuffled) == first


# --- SDQ8 --------------------------------------------------------------------------------------


def effective_frame(spark: SparkResource, rows: list[tuple[Any, ...]]) -> Any:
    df = session(spark).createDataFrame(rows, FILING_INPUT)
    return resolve_roles(df), df


def test_sdq8_passes_on_resolved_roles(spark_resource: SparkResource) -> None:
    effective, filings = effective_frame(
        spark_resource,
        [
            f("A1", date(2024, 5, 10)),
            new_holdings("A2", date(2024, 6, 1)),
            new_holdings("C1", date(2024, 6, 1), cik="0000000003"),  # base missing
        ],
    )
    problems = effective_set_problems(effective, filings)
    assert problems == {
        "groups_with_several_bases": 0,
        "groups_without_base": 0,
        "additions_not_after_base": 0,
        "superseded_not_before_base": 0,
        "missing_filings": 0,
        "extra_filings": 0,
    }


def test_sdq8_catches_a_broken_table(spark_resource: SparkResource) -> None:
    from pyspark.sql import functions as F

    effective, filings = effective_frame(
        spark_resource,
        [
            f("A1", date(2024, 5, 10)),
            new_holdings("A2", date(2024, 6, 1)),
            f("B1", date(2024, 5, 10), cik="0000000002"),
            restatement("B2", date(2024, 6, 1), cik="0000000002"),
            f("C1", date(2024, 5, 10), cik="0000000003"),
            f("D1", date(2024, 5, 10), cik="0000000004"),
            restatement("D2", date(2024, 6, 1), cik="0000000004"),
        ],
    )
    role = F.col("effective_role")
    acc = F.col("accession_number")
    broken = (
        effective.withColumn(  # two BASEs for B, no BASE for C
            "effective_role",
            F.when(acc.isin("B1", "B2"), F.lit("BASE"))
            .when(acc == "C1", F.lit("SUPERSEDED"))
            .otherwise(role),
        )
        # A2 points at itself: an addition that is not after its base
        .withColumn(
            "base_accession_number",
            F.when(acc == "A2", F.lit("A2")).otherwise(F.col("base_accession_number")),
        )
        .withColumn("effective_role", F.when(acc == "A2", F.lit("ADDITION")).otherwise(role))
        # D2 (the later restatement) marked as superseded by D1: wrong way round
        .withColumn(
            "effective_role",
            F.when(acc == "D2", F.lit("SUPERSEDED"))
            .when(acc == "D1", F.lit("BASE"))
            .otherwise(F.col("effective_role")),
        )
        .withColumn(
            "superseded_by_accession_number",
            F.when(acc == "D2", F.lit("D1")).otherwise(F.col("superseded_by_accession_number")),
        )
        .where(acc != "C1")
        .unionByName(
            effective.where(acc == "C1").withColumn("effective_role", F.lit("UNCLASSIFIED"))
        )
    )
    extra = (
        effective.where(acc == "A1")
        .withColumn("accession_number", F.lit("Z9"))
        .withColumn("cik", F.lit("0000000009"))
        .withColumn("base_accession_number", F.lit("Z9"))
    )
    problems = effective_set_problems(broken.unionByName(extra), filings.where(acc != "A1"))
    assert problems["groups_with_several_bases"] == 1  # B
    assert problems["groups_without_base"] == 1  # C has an original but no BASE
    assert problems["additions_not_after_base"] == 1  # A2
    assert problems["superseded_not_before_base"] == 1  # D2
    assert problems["missing_filings"] == 0
    assert problems["extra_filings"] == 2  # A1 (left the filing table) and Z9


def test_sdq8_counts(spark_resource: SparkResource) -> None:
    effective, _ = effective_frame(
        spark_resource,
        [
            f("A1", date(2024, 5, 10)),
            f("A2", date(2024, 5, 10), no=None),  # a second original, same day
            f("A3", date(2024, 7, 1), "13F-NT/A", "RESTATEMENT", 1),  # Q7
            f("A4", date(2024, 7, 2), "13F-HR/A", None, None),  # unclassified, no number
            new_holdings("C1", date(2024, 6, 1), cik="0000000003"),  # base missing
            f("D1", date(2024, 5, 10), cik="0000000004"),
        ],
    )
    raw = (
        '{"submission": {"submissiontype": "13f-hr/a ", "cik": "0000000004", '
        '"periodofreport": "31-MAR-2024"}, "coverpage": {"amendmenttype": "restatement"}}'
    )
    other = raw.replace("0000000004", "0000000009")
    quarantine = session(spark_resource).createDataFrame(
        [
            ("submission", "2024q3", 2, "X1", ["BAD_DATE"], None, raw, NOW, "r"),
            ("submission", "2024q3", 3, "X2", ["BAD_DATE"], None, other, NOW, "r"),
            ("infotable", "2024q3", 4, "X3", ["NO_FILING"], None, raw, NOW, "r"),
        ],
        quarantine_schema(),
    )
    counts = effective_warn_counts(effective, quarantine)
    assert counts == {
        "role_base": 2,  # A2 (accession breaks the tie) and D1
        "role_addition": 1,
        "role_superseded": 1,
        "role_not_holdings": 1,
        "role_unclassified": 1,
        "base_missing": 1,
        "groups_without_base_candidate": 1,  # C
        "groups_with_several_originals": 1,  # A
        "notice_restatements_after_base": 1,  # A3
        "same_day_base_candidates": 1,  # A1 and A2
        "amendments_without_amendment_no": 1,  # A4
        "quarantined_restatements": 2,  # X1, X2 (X3 is a holding line)
        "quarantined_restatements_in_a_group": 1,  # X1: D has a BASE, which may be stale
    }


# --- the asset ---------------------------------------------------------------------------------


@pytest.fixture
def storage(tmp_path: Path) -> LakehouseStorage:
    return LakehouseStorage(root_uri=str(tmp_path / "lake"))


def write_filings(
    spark: SparkResource, storage: LakehouseStorage, rows: list[tuple[Any, ...]]
) -> None:
    """Make `silver.form13f_filing` hold exactly `rows` (the other columns null).

    Much faster than running the filing multi-asset, and the effective asset reads nothing
    else. Also creates the empty quarantine table that a Silver run would have created.
    """
    from pyspark.sql import functions as F

    s = session(spark)
    df = s.createDataFrame(rows, FILING_INPUT)
    schema = filing_schema()
    full = df.select(
        *(
            (F.col(c.name) if c.name in df.columns else F.lit(None)).cast(c.dataType).alias(c.name)
            for c in schema.fields
            if c.name not in RUN_COLUMNS
        ),
        F.lit(NOW).cast("timestamp").alias("_silver_processed_at"),
        F.lit("filing-run").alias("_silver_run_id"),
    )
    path = storage.table_path("silver", FILING.name)
    ensure_table(s, path, schema, FILING.partition_by)
    full.write.format("delta").mode("overwrite").save(path)
    ensure_table(
        s,
        storage.table_path("silver", QUARANTINE.name),
        quarantine_schema(),
        QUARANTINE.partition_by,
    )


def run_effective(storage: LakehouseStorage, spark: SparkResource, ok: bool = True) -> Any:
    result = materialize(
        [silver_form13f_filing_effective],
        resources={"spark": spark, "storage": storage},
        raise_on_error=False,
    )
    assert result.success is ok
    return result


def effective_rows(spark: SparkResource, storage: LakehouseStorage) -> dict[str, Any]:
    return {
        r["accession_number"]: r for r in read(spark, storage, "form13f_filing_effective").collect()
    }


def changes(result: Any) -> tuple[int, int, int]:
    meta = materialized(result)["form13f_filing_effective"]
    return meta["inserted"].value, meta["updated"].value, meta["deleted"].value


AMENDED = {"submissiontype": "13F-HR/A", "isamendment": "Y"}


def test_job_runs_both_steps_and_writes_roles(
    storage: LakehouseStorage, spark_resource: SparkResource
) -> None:
    """The one test through the whole Silver job: Bronze to filing to effective, one run."""
    land_bronze(
        storage,
        spark_resource,
        "2013q2",
        bronze_rows(
            [
                filing(1),
                filing(
                    2,
                    filing_date="20-MAY-2013",
                    amendmenttype="NEW HOLDINGS",
                    amendmentno="1",
                    **AMENDED,
                ),
                filing(3, cik="0000000003", submissiontype="13F-NT"),
            ]
        ),
    )
    result = materialize(
        [silver_form13f, silver_form13f_filing_effective],
        partition_key="2013q2",
        resources={"spark": spark_resource, "storage": storage},
    )
    rows = effective_rows(spark_resource, storage)
    assert {acc: r["effective_role"] for acc, r in rows.items()} == {
        accession(1): "BASE",
        accession(2): "ADDITION",
        accession(3): "NOT_HOLDINGS",
    }
    assert rows[accession(2)]["base_accession_number"] == accession(1)
    assert rows[accession(2)]["amendment_no"] == 1
    assert rows[accession(1)]["_dataset"] == "2013q2"
    assert rows[accession(1)]["_silver_run_id"] == result.run_id
    evaluations = checks(result)
    for name in ("sdq1_has_rows", "sdq2_key_unique", "sdq8_effective_set"):
        assert evaluations[("form13f_filing_effective", name)].passed, name
    assert evaluations[("form13f_filing_effective", "sdq8_effective_counts")].passed
    assert changes(result) == (3, 0, 0)
    assert materialized(result)["form13f_filing_effective"]["after_dataset"].value == "2013q2"


def test_writes_declared_table_and_a_rerun_changes_nothing(
    storage: LakehouseStorage, spark_resource: SparkResource
) -> None:
    write_filings(
        spark_resource,
        storage,
        [f("A1", date(2024, 5, 10)), new_holdings("A2", date(2024, 6, 1))],
    )
    first = run_effective(storage, spark_resource)
    assert changes(first) == (2, 0, 0)
    df = read(spark_resource, storage, "form13f_filing_effective")
    assert [(c.name, c.dataType.simpleString()) for c in df.schema.fields] == [
        (name, kind) for name, kind, _ in EFFECTIVE_COLUMNS
    ]  # AC6
    path = storage.table_path("silver", "form13f_filing_effective")
    detail = session(spark_resource).sql(f"DESCRIBE DETAIL delta.`{path}`").first()
    assert detail["partitionColumns"] == []  # not partitioned (ADR-004)

    second = run_effective(storage, spark_resource)
    assert changes(second) == (0, 0, 0)
    assert {r["_silver_run_id"] for r in effective_rows(spark_resource, storage).values()} == {
        first.run_id
    }


def test_a_later_restatement_supersedes_and_a_dropped_filing_leaves(
    storage: LakehouseStorage, spark_resource: SparkResource
) -> None:
    a1 = f("A1", date(2024, 5, 10))
    b1 = f("B1", date(2024, 5, 10), cik="2")
    c1 = f("C1", date(2024, 5, 10), cik="3")
    write_filings(spark_resource, storage, [a1, b1, c1])
    first = run_effective(storage, spark_resource).run_id

    # A later data set brings a restatement of A's report.
    write_filings(spark_resource, storage, [a1, b1, c1, restatement("A2", date(2024, 8, 15))])
    second = run_effective(storage, spark_resource)
    rows = effective_rows(spark_resource, storage)
    assert rows["A1"]["effective_role"] == "SUPERSEDED"
    assert rows["A1"]["superseded_by_accession_number"] == "A2"
    assert rows["A1"]["_silver_run_id"] == second.run_id  # changed: new run id
    assert rows["A2"]["effective_role"] == "BASE"
    assert rows["B1"]["_silver_run_id"] == first  # unchanged rows keep theirs
    assert changes(second) == (1, 1, 0)

    # C1 leaves Silver (a re-land dropped it), so it leaves the effective table.
    write_filings(spark_resource, storage, [a1, b1, restatement("A2", date(2024, 8, 15))])
    third = run_effective(storage, spark_resource)
    assert set(effective_rows(spark_resource, storage)) == {"A1", "A2", "B1"}
    assert changes(third) == (0, 0, 1)
    assert checks(third)[("form13f_filing_effective", "sdq8_effective_set")].passed


def test_the_result_depends_only_on_the_final_filing_table(
    tmp_path: Path, spark_resource: SparkResource
) -> None:
    """AC8: whatever states the filing table went through, the last run gives the same roles."""
    final = [
        f("A1", date(2024, 5, 10)),
        restatement("A2", date(2024, 8, 15)),
        f("B1", date(2024, 5, 10), cik="2"),
        new_holdings("B2", date(2024, 8, 16), cik="2"),
    ]
    direct = LakehouseStorage(root_uri=str(tmp_path / "direct"))
    write_filings(spark_resource, direct, final)
    run_effective(direct, spark_resource)

    stepwise = LakehouseStorage(root_uri=str(tmp_path / "stepwise"))
    write_filings(spark_resource, stepwise, [final[1], final[3]])  # later data set first
    run_effective(stepwise, spark_resource)
    write_filings(spark_resource, stepwise, final)
    run_effective(stepwise, spark_resource)

    def business(storage: LakehouseStorage) -> dict[str, tuple[Any, ...]]:
        return {
            acc: tuple(r[c] for c in EFFECTIVE_OUTPUT)
            for acc, r in effective_rows(spark_resource, storage).items()
        }

    assert business(stepwise) == business(direct)
    assert business(direct)["B2"][EFFECTIVE_OUTPUT.index("effective_role")] == "ADDITION"


def test_effective_alone_needs_the_filing_table(
    storage: LakehouseStorage, spark_resource: SparkResource
) -> None:
    run_effective(storage, spark_resource, ok=False)


@pytest.mark.parametrize(
    ("name", "blocking"),
    [
        ("sdq1_has_rows", True),
        ("sdq2_key_unique", True),
        ("sdq8_effective_set", True),
        ("sdq8_effective_counts", False),
    ],
)
def test_effective_declares_its_checks(name: str, blocking: bool) -> None:
    """AC16: row count, key and SDQ8, with the spec's blocking flags."""
    specs = {spec.name: spec.blocking for spec in silver_form13f_filing_effective.check_specs}
    assert set(specs) == {
        "sdq1_has_rows",
        "sdq2_key_unique",
        "sdq8_effective_set",
        "sdq8_effective_counts",
    }
    assert specs[name] is blocking


def test_the_silver_job_runs_the_effective_step() -> None:
    from sec_lakehouse.definitions import defs

    job = defs.resolve_job_def("form13f_silver_job")
    keys = {key.path[-1] for key in job.asset_layer.executable_asset_keys}
    assert "form13f_filing_effective" in keys
