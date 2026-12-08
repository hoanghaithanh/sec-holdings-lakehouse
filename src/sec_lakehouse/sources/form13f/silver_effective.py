"""Silver filing rows to the effective-report roles of `silver.form13f_filing_effective` (ADR-004).

A filer can amend a 13F report: a `RESTATEMENT` replaces the whole earlier report, a
`NEW HOLDINGS` amendment adds lines to it. The data sets never say which filing an amendment
amends, so the filings of one `(cik, period_of_report)` are ordered by
`(filing_date, amendment_no or 0, accession_number)` and:

- the latest original `13F-HR` or `RESTATEMENT` is the `BASE`;
- each `NEW HOLDINGS` amendment after the BASE is an `ADDITION` (`base_missing` when the group
  has no BASE, e.g. the original predates the first data set);
- every other holdings-bearing filing is `SUPERSEDED` by the BASE;
- notices are `NOT_HOLDINGS` (Q7: they never empty a report), and a `13F-HR/A` with no usable
  `amendment_type` is `UNCLASSIFIED`.

Pure DataFrame functions, no I/O, built-in Spark functions only. The asset in
`sec_lakehouse.assets.form13f_silver_effective` reads and writes the tables.
"""

from __future__ import annotations

from typing import Any

from sec_lakehouse.sources.form13f.silver_schemas import (
    ADDITION,
    AMENDED_REPORT,
    BASE,
    EFFECTIVE_COLUMNS,
    NEW_HOLDINGS,
    NOT_HOLDINGS,
    NOTICE_TYPES,
    ORIGINAL_REPORT,
    RESTATEMENT,
    RUN_COLUMNS,
    SUPERSEDED,
    UNCLASSIFIED,
    column_names,
)

# Silver columns written by this module, without the run columns the writer adds.
EFFECTIVE_OUTPUT = [c for c in column_names(EFFECTIVE_COLUMNS) if c not in RUN_COLUMNS]

# Kinds before the roles are given (ADR-004, "Classification").
BASE_CANDIDATE = "BASE_CANDIDATE"
ADDITION_CANDIDATE = "ADDITION_CANDIDATE"


def kind_of(submission_type: Any, amendment_type: Any) -> Any:
    """The ADR-004 classification of one filing, as a column."""
    from pyspark.sql import functions as F

    amended = submission_type == AMENDED_REPORT
    return (
        F.when(submission_type == ORIGINAL_REPORT, F.lit(BASE_CANDIDATE))
        .when(amended & (amendment_type == RESTATEMENT), F.lit(BASE_CANDIDATE))
        .when(amended & (amendment_type == NEW_HOLDINGS), F.lit(ADDITION_CANDIDATE))
        .when(submission_type.isin(*NOTICE_TYPES), F.lit(NOT_HOLDINGS))
        # A 13F-HR/A with a null amendment_type. Other submission types never reach Silver.
        .otherwise(F.lit(UNCLASSIFIED))
    )


def order_key() -> Any:
    """`struct(filing_date, amendment_no or 0, accession_number)`.

    Spark compares structs field by field, so this is the spec's ordering, and the accession
    number as the last field makes it a total order: the same input always gives the same roles.
    """
    from pyspark.sql import functions as F

    return F.struct(
        F.col("filing_date").alias("filing_date"),
        F.coalesce(F.col("amendment_no"), F.lit(0)).alias("amendment_no"),
        F.col("accession_number").alias("accession_number"),
    )


def group_key() -> Any:
    """The group a filing belongs to: its `(cik, period_of_report)`.

    A filing with no CIK (counted by SDQ10) gets a group of its own instead of joining every
    other CIK-less filing of the period.
    """
    from pyspark.sql import functions as F

    return [F.coalesce(F.col("cik"), F.col("accession_number")), F.col("period_of_report")]


def with_order(filings: Any) -> Any:
    """Filing rows plus `_kind`, `_ord` and `_base_ord` (the BASE's `_ord`, null if none)."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    group = Window.partitionBy(*group_key())
    return (
        filings.withColumn("_kind", kind_of(F.col("submission_type"), F.col("amendment_type")))
        .withColumn("_ord", order_key())
        .withColumn(
            "_base_ord",
            F.max(F.when(F.col("_kind") == BASE_CANDIDATE, F.col("_ord"))).over(group),
        )
    )


def resolve_roles(filings: Any) -> Any:
    """`silver.form13f_filing` rows to `silver.form13f_filing_effective` rows (EFFECTIVE_OUTPUT).

    One output row per input row. Reads the whole filing table: it is small (one row per
    filing), and one group spans many data sets.
    """
    from pyspark.sql import functions as F

    df = with_order(filings)
    kind, ord_, base_ord = F.col("_kind"), F.col("_ord"), F.col("_base_ord")
    base_accession = base_ord.getField("accession_number")
    has_base = base_ord.isNotNull()

    role = (
        F.when((kind == BASE_CANDIDATE) & (ord_ == base_ord), F.lit(BASE))
        .when(kind == BASE_CANDIDATE, F.lit(SUPERSEDED))  # an earlier original or restatement
        .when((kind == ADDITION_CANDIDATE) & ~has_base, F.lit(ADDITION))
        .when((kind == ADDITION_CANDIDATE) & (ord_ > base_ord), F.lit(ADDITION))
        .when(kind == ADDITION_CANDIDATE, F.lit(SUPERSEDED))  # filed before a restatement
        .otherwise(kind)  # NOT_HOLDINGS, UNCLASSIFIED
    )
    return (
        df.withColumn("effective_role", role)
        .withColumn(
            "base_accession_number",
            F.when(F.col("effective_role").isin(BASE, ADDITION) & has_base, base_accession),
        )
        .withColumn(
            "superseded_by_accession_number",
            F.when(F.col("effective_role") == SUPERSEDED, base_accession),
        )
        .withColumn("base_missing", (F.col("effective_role") == ADDITION) & ~has_base)
        .select(*EFFECTIVE_OUTPUT)
    )


# --- SDQ8 ------------------------------------------------------------------------------------


def effective_set_problems(effective: Any, filings: Any) -> dict[str, int]:
    """SDQ8 block counts on the written table (ADR-004, "Asset checks"; Q9).

    - `groups_with_several_bases`: more than one BASE in a `(cik, period_of_report)`;
    - `groups_without_base`: a group that has a base candidate (an original or a restatement)
      but no BASE;
    - `additions_not_after_base`: an ADDITION whose order is not after its BASE's, or whose
      BASE is not a BASE of the same group;
    - `superseded_not_before_base`: a SUPERSEDED row whose order is not before the filing that
      replaced it, or that is not replaced by a BASE of the same group;
    - `missing_filings`, `extra_filings`: accessions of `silver.form13f_filing` not in the
      table, and the other way round.
    """
    from pyspark.sql import functions as F

    kind = kind_of(F.col("submission_type"), F.col("amendment_type"))
    groups = effective.groupBy(*group_key()).agg(
        F.sum(F.when(F.col("effective_role") == BASE, 1).otherwise(0)).alias("bases"),
        F.max(F.when(kind == BASE_CANDIDATE, 1).otherwise(0)).alias("has_candidate"),
    )
    g = groups.agg(
        F.sum(F.when(F.col("bases") > 1, 1).otherwise(0)).alias("several"),
        F.sum(F.when((F.col("has_candidate") == 1) & (F.col("bases") == 0), 1).otherwise(0)).alias(
            "without"
        ),
    ).first()

    bases = effective.where(F.col("effective_role") == BASE).select(
        F.col("accession_number").alias("base_accession_number"),
        F.col("cik").alias("_base_cik"),
        F.col("period_of_report").alias("_base_period"),
        order_key().alias("_base_ord"),
    )

    def linked_to_base(rows: Any, link: str) -> Any:
        """`rows` joined to the BASE that `link` names (base columns null when there is none)."""
        return rows.join(bases.withColumnRenamed("base_accession_number", link), link, "left")

    def not_in_base_group() -> Any:
        return (
            F.col("_base_ord").isNull()
            | ~F.col("cik").eqNullSafe(F.col("_base_cik"))
            | (F.col("period_of_report") != F.col("_base_period"))
        )

    additions = effective.where(
        (F.col("effective_role") == ADDITION) & F.col("base_accession_number").isNotNull()
    )
    misplaced = (
        linked_to_base(additions, "base_accession_number")
        .where(not_in_base_group() | (order_key() <= F.col("_base_ord")))
        .count()
    )
    superseded = effective.where(F.col("effective_role") == SUPERSEDED)
    stale = (
        linked_to_base(superseded, "superseded_by_accession_number")
        .where(not_in_base_group() | (order_key() >= F.col("_base_ord")))
        .count()
    )
    keys = ["accession_number"]
    missing = filings.select(*keys).join(effective.select(*keys), keys, "left_anti").count()
    extra = effective.select(*keys).join(filings.select(*keys), keys, "left_anti").count()
    return {
        "groups_with_several_bases": int(g["several"] or 0),
        "groups_without_base": int(g["without"] or 0),
        "additions_not_after_base": int(misplaced),
        "superseded_not_before_base": int(stale),
        "missing_filings": int(missing),
        "extra_filings": int(extra),
    }


def effective_warn_counts(effective: Any, quarantine: Any) -> dict[str, int]:
    """SDQ8 warn counts (ADR-004, Q9, Q10, Q13), and the S3 profile of the ordering inputs.

    - rows per role, `base_missing` rows;
    - `groups_without_base_candidate`: groups with holdings-bearing filings (additions or
      unclassified amendments) but no original or restatement (Q9);
    - `groups_with_several_originals`: more than one `13F-HR` for one period (a refile);
    - `notice_restatements_after_base` (Q7): a `13F-NT/A` `RESTATEMENT` ordered after the
      BASE of its group, which Q7 says does not empty the report;
    - `same_day_base_candidates`: groups whose BASE shares its filing date with another base
      candidate, so `amendment_no` or the accession number picked it;
    - `amendments_without_amendment_no`: amendments ordered as `amendment_no = 0`;
    - `quarantined_restatements` and `quarantined_restatements_in_a_group` (Q13): restatements
      held in quarantine, and those whose filer and period have a Silver BASE, which may be an
      older report that the restatement should have replaced.
    """
    from pyspark.sql import functions as F

    from sec_lakehouse.sources.form13f.silver_filing import parse_date

    df = with_order(effective)
    role, kind = F.col("effective_role"), F.col("_kind")
    is_base = role == BASE

    def count(condition: Any) -> Any:
        return F.sum(F.when(condition, 1).otherwise(0))

    group = df.groupBy(*group_key()).agg(
        F.max(F.when(kind == BASE_CANDIDATE, 1).otherwise(0)).alias("has_candidate"),
        F.max(F.when(kind.isin(ADDITION_CANDIDATE, UNCLASSIFIED), 1).otherwise(0)).alias(
            "holdings_without_candidate"
        ),
        count(F.col("submission_type") == ORIGINAL_REPORT).alias("originals"),
        count(
            (F.col("submission_type") == "13F-NT/A")
            & (F.col("amendment_type") == RESTATEMENT)
            & (F.col("_ord") > F.col("_base_ord"))
        ).alias("notice_restatements"),
        count(
            (kind == BASE_CANDIDATE)
            & (F.col("filing_date") == F.col("_base_ord").getField("filing_date"))
        ).alias("same_day_candidates"),
    )
    g = group.agg(
        count((F.col("has_candidate") == 0) & (F.col("holdings_without_candidate") == 1)).alias(
            "no_candidate"
        ),
        count(F.col("originals") > 1).alias("several_originals"),
        count(F.col("notice_restatements") > 0).alias("notice_restatements"),
        count(F.col("same_day_candidates") > 1).alias("same_day"),
    ).first()
    rows = df.agg(
        *(count(role == r).alias(r) for r in (BASE, ADDITION, SUPERSEDED, NOT_HOLDINGS)),
        count(role == UNCLASSIFIED).alias(UNCLASSIFIED),
        count(F.col("base_missing")).alias("base_missing"),
        count(F.col("submission_type").endswith("/A") & F.col("amendment_no").isNull()).alias(
            "no_amendment_no"
        ),
    ).first()

    # Q13. The raw row is JSON of the Bronze strings; Silver cleaning trims and upper-cases.
    raw = F.col("raw_row")
    restatements = quarantine.where(
        (F.col("source_table") == "submission")
        & (F.upper(F.trim(F.get_json_object(raw, "$.submission.submissiontype"))) == AMENDED_REPORT)
        & (F.upper(F.trim(F.get_json_object(raw, "$.coverpage.amendmenttype"))) == RESTATEMENT)
    ).select(
        F.trim(F.get_json_object(raw, "$.submission.cik")).alias("cik"),
        parse_date(F.get_json_object(raw, "$.submission.periodofreport")).alias("period_of_report"),
    )
    groups_with_base = effective.where(is_base).select("cik", "period_of_report")
    q = restatements.agg(F.count(F.lit(1)).alias("all")).first()
    in_group = restatements.join(groups_with_base, ["cik", "period_of_report"], "left_semi")

    return {
        **{f"role_{r.lower()}": int(rows[r] or 0) for r in (BASE, ADDITION, SUPERSEDED)},
        "role_not_holdings": int(rows[NOT_HOLDINGS] or 0),
        "role_unclassified": int(rows[UNCLASSIFIED] or 0),
        "base_missing": int(rows["base_missing"] or 0),
        "groups_without_base_candidate": int(g["no_candidate"] or 0),
        "groups_with_several_originals": int(g["several_originals"] or 0),
        "notice_restatements_after_base": int(g["notice_restatements"] or 0),
        "same_day_base_candidates": int(g["same_day"] or 0),
        "amendments_without_amendment_no": int(rows["no_amendment_no"] or 0),
        "quarantined_restatements": int(q["all"] or 0),
        "quarantined_restatements_in_a_group": int(in_group.count()),
    }
