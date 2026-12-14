"""Declared schemas and rule constants of the Silver 13F tables (M2 spec, ADR-005).

Silver tables are created from these schemas before their first write, and Silver never turns on
`mergeSchema` or `overwriteSchema`, so a column change is always a reviewed PR. Delta refuses any
write whose columns or types differ from the table.

The schemas are built lazily (`filing_schema()`, ...) so importing this module does not import
PySpark; the Dagster code location loads without starting Spark.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql.types import StructType

# --- rules -----------------------------------------------------------------------------------

ORIGINAL_REPORT = "13F-HR"
AMENDED_REPORT = "13F-HR/A"
NOTICE_TYPES = ("13F-NT", "13F-NT/A")
SUBMISSION_TYPES = (ORIGINAL_REPORT, AMENDED_REPORT, *NOTICE_TYPES)
RESTATEMENT = "RESTATEMENT"
NEW_HOLDINGS = "NEW HOLDINGS"
AMENDMENT_TYPES = (RESTATEMENT, NEW_HOLDINGS)

# Roles in silver.form13f_filing_effective (ADR-004, "Roles").
BASE = "BASE"
ADDITION = "ADDITION"
SUPERSEDED = "SUPERSEDED"
NOT_HOLDINGS = "NOT_HOLDINGS"
UNCLASSIFIED = "UNCLASSIFIED"
EFFECTIVE_ROLES = (BASE, ADDITION, SUPERSEDED, NOT_HOLDINGS, UNCLASSIFIED)

# "Starting on January 3, 2023, market value is reported rounded to the nearest dollar.
# Previously, market value was reported in thousands." (SEC readme). Applied by filing date.
DOLLARS_FROM = date(2023, 1, 3)
# The first data set (2013q2) starts in May 2013; an earlier filing date fails SDQ4.
EARLIEST_FILING_DATE = date(2013, 5, 1)

# A CUSIP is 9 letters or digits (`N00985106`, a CINS, is valid). Other shapes are kept and
# flagged in `cusip_format_ok`; check digits are M3 work.
CUSIP_SHAPE = r"^[A-Z0-9]{9}$"

# Quarantine reason codes, in the fixed order they appear in `reason_codes`.
BAD_DATE = "BAD_DATE"
BAD_PERIOD = "BAD_PERIOD"
BAD_SUBMISSION_TYPE = "BAD_SUBMISSION_TYPE"
BAD_INTEGER = "BAD_INTEGER"
NO_FILING = "NO_FILING"
REASON_CODES = (BAD_DATE, BAD_PERIOD, BAD_SUBMISSION_TYPE, BAD_INTEGER, NO_FILING)

# SDQ6 (Q4 B): block a data set when more than this share of its rows is quarantined.
QUARANTINE_BLOCK_RATIO = 0.01
# Reviewed per-data-set exceptions (Q11): {"<data set key>": 0.03}. Change only in a PR that
# explains the quarantined rows, so the one-command backfill never needs a manual step.
QUARANTINE_BLOCK_RATIO_OVERRIDES: dict[str, float] = {}

# SDQ9 (unit sanity): the median price per share, value_usd / shares, of a data set's `SH` lines
# is expected inside this band, in dollars. A filing whose own median is above it while filed in
# THOUSANDS looks like an early adopter of dollars (x 1000 too big); one below it while filed in
# DOLLARS looks like it still reports thousands. First guesses from the spec, tuned on real data.
PRICE_PER_SHARE_BAND = (1.0, 1000.0)
# SDQ12 (reconciliation): a filing's holdings must sum to its summary page `tablevaluetotal`
# within the larger of this share of the total and 1 unit per line (rounding). First guess,
# tuned on real data. The line count must equal `tableentrytotal` exactly.
TABLE_VALUE_TOLERANCE = 0.01
# SDQ12 also counts filings whose line sum is this many times the total (or its inverse): the
# lines and the total were filed in different units.
UNIT_MIX_RATIO = (500.0, 2000.0)
# How many example accession numbers a warn check records, for tuning on real data.
EXAMPLE_LIMIT = 5


# --- tables ----------------------------------------------------------------------------------


@dataclass(frozen=True)
class SilverTable:
    name: str  # silver/<name>
    keys: tuple[str, ...]
    partition_by: str


FILING = SilverTable("form13f_filing", ("accession_number",), "period_of_report")
HOLDING = SilverTable("form13f_holding", ("accession_number", "infotable_sk"), "period_of_report")
QUARANTINE = SilverTable(
    "form13f_quarantine", ("source_table", "_dataset", "_source_line"), "_dataset"
)
# Small (one row per filing) and recomputed whole every run, so not partitioned (ADR-004).
EFFECTIVE_NAME = "form13f_filing_effective"
EFFECTIVE_KEYS = ("accession_number",)

# Written on every insert or update, and ignored when comparing old and new rows (ADR-005).
RUN_COLUMNS = ("_silver_processed_at", "_silver_run_id")

# (column, Spark SQL type, nullable). Order is the table's column order.
FILING_COLUMNS: tuple[tuple[str, str, bool], ...] = (
    ("accession_number", "string", False),
    ("cik", "string", True),
    ("submission_type", "string", True),
    ("filing_date", "date", False),
    ("period_of_report", "date", False),
    ("report_calendar_or_quarter", "date", True),
    ("report_type", "string", True),
    ("is_amendment", "boolean", True),
    ("amendment_no", "int", True),
    ("amendment_type", "string", True),
    ("conf_denied_expired", "boolean", True),
    ("date_denied_expired", "date", True),
    ("date_reported", "date", True),
    ("reason_for_non_confidentiality", "string", True),
    ("is_confidential_omitted", "boolean", True),
    ("filing_manager_name", "string", True),
    ("filing_manager_street1", "string", True),
    ("filing_manager_street2", "string", True),
    ("filing_manager_city", "string", True),
    ("filing_manager_state_or_country", "string", True),
    ("filing_manager_zip_code", "string", True),
    ("form13f_file_number", "string", True),
    ("crd_number", "string", True),
    ("sec_file_number", "string", True),
    ("provide_info_for_instruction5", "boolean", True),
    ("additional_information", "string", True),
    ("other_included_managers_count", "int", True),
    ("table_entry_total", "int", True),
    ("table_value_total_reported", "decimal(20,0)", True),
    ("table_value_total_usd", "decimal(20,0)", True),
    ("value_unit", "string", True),
    ("_dataset", "string", False),
    ("_source_line", "bigint", False),
    ("_silver_processed_at", "timestamp", False),
    ("_silver_run_id", "string", False),
)

HOLDING_COLUMNS: tuple[tuple[str, str, bool], ...] = (
    ("accession_number", "string", False),
    ("infotable_sk", "bigint", False),
    # Copied from the Silver filing row, so Gold needs no join for the common filters.
    ("cik", "string", True),
    ("filing_date", "date", False),
    ("period_of_report", "date", False),
    ("submission_type", "string", True),
    ("amendment_type", "string", True),
    ("issuer_name", "string", True),
    ("title_of_class", "string", True),
    ("cusip", "string", True),
    ("cusip_format_ok", "boolean", False),
    ("figi", "string", True),
    ("value_reported", "decimal(20,0)", False),
    ("value_unit", "string", False),
    ("value_usd", "decimal(20,0)", False),
    ("shares_or_principal", "decimal(20,0)", False),
    ("shares_or_principal_type", "string", True),
    ("put_call", "string", True),
    ("investment_discretion", "string", True),
    ("other_manager_refs_raw", "string", True),
    ("voting_auth_sole", "decimal(20,0)", True),
    ("voting_auth_shared", "decimal(20,0)", True),
    ("voting_auth_none", "decimal(20,0)", True),
    ("_dataset", "string", False),
    ("_source_line", "bigint", False),
    ("_silver_processed_at", "timestamp", False),
    ("_silver_run_id", "string", False),
)

QUARANTINE_COLUMNS: tuple[tuple[str, str, bool], ...] = (
    ("source_table", "string", False),
    ("_dataset", "string", False),
    ("_source_line", "bigint", False),
    ("accession_number", "string", True),
    ("reason_codes", "array<string>", False),
    ("reason_detail", "string", True),
    ("raw_row", "string", False),
    ("_silver_processed_at", "timestamp", False),
    ("_silver_run_id", "string", False),
)

EFFECTIVE_COLUMNS: tuple[tuple[str, str, bool], ...] = (
    ("accession_number", "string", False),
    # Copied from the Silver filing row.
    ("cik", "string", True),
    ("period_of_report", "date", False),
    ("filing_date", "date", False),
    ("submission_type", "string", True),
    ("amendment_no", "int", True),
    ("amendment_type", "string", True),
    # How the filing takes part in the effective report of its (cik, period_of_report).
    ("effective_role", "string", False),
    ("base_accession_number", "string", True),
    ("superseded_by_accession_number", "string", True),
    ("base_missing", "boolean", False),
    ("_dataset", "string", False),
    ("_source_line", "bigint", False),
    ("_silver_processed_at", "timestamp", False),
    ("_silver_run_id", "string", False),
)


def column_names(columns: tuple[tuple[str, str, bool], ...]) -> list[str]:
    return [name for name, _, _ in columns]


def _struct(columns: tuple[tuple[str, str, bool], ...]) -> StructType:
    from pyspark.sql import types as T

    spark_types = {
        "string": T.StringType(),
        "date": T.DateType(),
        "boolean": T.BooleanType(),
        "int": T.IntegerType(),
        "bigint": T.LongType(),
        "timestamp": T.TimestampType(),
        "decimal(20,0)": T.DecimalType(20, 0),
        "array<string>": T.ArrayType(T.StringType(), containsNull=False),
    }
    return T.StructType(
        [T.StructField(name, spark_types[kind], nullable) for name, kind, nullable in columns]
    )


def filing_schema() -> StructType:
    return _struct(FILING_COLUMNS)


def holding_schema() -> StructType:
    return _struct(HOLDING_COLUMNS)


def quarantine_schema() -> StructType:
    return _struct(QUARANTINE_COLUMNS)


def effective_schema() -> StructType:
    return _struct(EFFECTIVE_COLUMNS)
