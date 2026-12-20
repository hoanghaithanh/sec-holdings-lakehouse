"""SDQ9 unit sanity and SDQ12 table totals (slice S4, M2 spec "Data quality rules").

The rules are tested on small in-memory frames, which is fast. The asset runs them after every
write; `test_form13f_silver_asset.py` checks their results on the real samples and on one
hand-made data set, so no extra asset run is needed here.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Any

import pytest

from sec_lakehouse.assets.form13f_silver_checks import table_totals, unit_sanity
from sec_lakehouse.resources import SparkResource
from sec_lakehouse.sources.form13f import silver_schemas

HOLDING_INPUT = (
    "accession_number string, value_unit string, value_reported decimal(20,0), "
    "value_usd decimal(20,0), shares_or_principal decimal(20,0), "
    "shares_or_principal_type string"
)
FILING_INPUT = (
    "accession_number string, table_entry_total int, "
    "table_value_total_reported decimal(20,0), is_confidential_omitted boolean"
)
QUARANTINE_INPUT = "source_table string, accession_number string"


def session(spark: SparkResource) -> Any:
    return spark.model_copy().get_session()


def holding(
    acc: str, value: int, shares: int, unit: str = "DOLLARS", kind: str = "SH"
) -> tuple[Any, ...]:
    """A holding line; `value` is as filed, so `value_usd` follows the unit."""
    usd = value * 1000 if unit == "THOUSANDS" else value
    return (acc, unit, Decimal(value), Decimal(usd), Decimal(shares), kind)


def holdings(spark: SparkResource, rows: list[tuple[Any, ...]]) -> Any:
    return session(spark).createDataFrame(rows, HOLDING_INPUT)


# --- SDQ9 --------------------------------------------------------------------------------------


def test_sdq9_passes_on_normal_prices_in_either_unit(spark_resource: SparkResource) -> None:
    failures, metrics = unit_sanity(
        holdings(
            spark_resource,
            [
                holding("A", 6336, 100_000, "THOUSANDS"),  # the real 2022q4 AMD line, $63
                holding("A", 50, 1_000, "THOUSANDS"),  # $50
                holding("B", 5_304_131, 14_219),  # the real 2026 MSFT line, $373
                holding("B", 2_000, 100),  # $20
            ],
        ),
    )
    assert failures == 0
    assert metrics["sh_lines"] == 4
    assert metrics["median_outside_band"] == 0
    assert 20 <= float(metrics["median_price_per_share"]) <= 373
    assert metrics["examples"] == "none"


def test_sdq9_counts_filings_in_the_wrong_unit(spark_resource: SparkResource) -> None:
    failures, metrics = unit_sanity(
        holdings(
            spark_resource,
            [
                holding("GOOD", 5_000, 100),  # $50
                holding("GOOD", 3_000, 100),  # $30
                # Filed dollars before 2023: x 1000 makes $63,360 a share.
                holding("EARLY", 6_336_000, 100_000, "THOUSANDS"),
                # Still filed thousands after 2023: $0.37 a share.
                holding("LATE", 5_304, 14_219),
            ],
        ),
    )
    assert metrics["thousands_filings_above_band"] == 1
    assert metrics["dollars_filings_below_band"] == 1
    assert metrics["examples"] == "EARLY, LATE"
    assert metrics["median_outside_band"] == 0  # two good lines of four keep the median sane
    assert failures == 2


def test_sdq9_flags_a_data_set_whose_median_is_off(spark_resource: SparkResource) -> None:
    # Every line x 1000: the whole unit rule is wrong, not one filer.
    rows = [holding(f"F{i}", 50_000 + i, 1, "THOUSANDS") for i in range(5)]
    failures, metrics = unit_sanity(holdings(spark_resource, rows))
    assert metrics["median_outside_band"] == 1
    assert metrics["thousands_filings_above_band"] == 5
    assert failures == 6
    assert metrics["examples"] == "F0, F1, F2, F3, F4"


def test_sdq9_ignores_principal_amounts_and_zero_shares(spark_resource: SparkResource) -> None:
    failures, metrics = unit_sanity(
        holdings(
            spark_resource,
            [
                holding("BOND", 1_000_000, 1, kind="PRN"),  # dollars of principal, not shares
                holding("ZERO", 500, 0),  # no shares: no price
                holding("OK", 500, 10),
            ],
        ),
    )
    assert failures == 0
    assert metrics["sh_lines"] == 1
    assert metrics["median_price_per_share"] == 50.0


def test_sdq9_on_no_share_lines(spark_resource: SparkResource) -> None:
    failures, metrics = unit_sanity(holdings(spark_resource, [holding("BOND", 10, 1, kind="PRN")]))
    assert failures == 0
    assert metrics["sh_lines"] == 0
    assert "median_price_per_share" not in metrics


def test_sdq9_keeps_a_handful_of_examples(
    spark_resource: SparkResource, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(silver_schemas, "EXAMPLE_LIMIT", 2)
    rows = [holding(f"F{i}", 1, 100) for i in range(4)]  # $0.01 a share in dollars
    _, metrics = unit_sanity(holdings(spark_resource, rows))
    assert metrics["dollars_filings_below_band"] == 4
    assert metrics["examples"] == "F0, F1"


# --- SDQ12 -------------------------------------------------------------------------------------


def totals(
    spark: SparkResource,
    filing_rows: list[tuple[Any, ...]],
    holding_rows: list[tuple[Any, ...]],
    quarantine_rows: list[tuple[Any, ...]] | None = None,
) -> tuple[int, dict[str, Any]]:
    s = session(spark)
    return table_totals(
        s.createDataFrame(filing_rows, FILING_INPUT),
        s.createDataFrame(holding_rows, HOLDING_INPUT),
        s.createDataFrame(quarantine_rows or [], QUARANTINE_INPUT),
    )


def summary(
    acc: str, entries: int | None, total: int | None, confidential: bool | None = None
) -> tuple[Any, ...]:
    return (acc, entries, None if total is None else Decimal(total), confidential)


def test_sdq12_passes_when_lines_add_up(spark_resource: SparkResource) -> None:
    failures, metrics = totals(
        spark_resource,
        [summary("A", 2, 1_500), summary("EMPTY", 0, 0)],
        [holding("A", 1_000, 10), holding("A", 500, 10)],
    )
    assert failures == 0
    assert metrics["compared"] == 2
    assert metrics["mismatched_filings"] == 0


def test_sdq12_allows_rounding_and_one_percent(spark_resource: SparkResource) -> None:
    lines = [holding("ROUND", 100, 1) for _ in range(3)]  # 300 filed
    failures, _ = totals(
        spark_resource,
        [
            summary("ROUND", 3, 303),  # off by 3 = 1 unit per line
            summary("PCT", 1, 1_000_000),  # off by 1% exactly
        ],
        [*lines, holding("PCT", 990_000, 1)],
    )
    assert failures == 0


def test_sdq12_counts_count_and_value_mismatches(spark_resource: SparkResource) -> None:
    failures, metrics = totals(
        spark_resource,
        [
            summary("COUNT", 3, 200),  # 2 lines, not 3
            summary("VALUE", 1, 1_000),  # 500 filed: half missing
            summary("BOTH", 5, 10_000),
            summary("NOLINES", 2, 400),  # a holdings report with no lines at all
            summary("OK", 1, 100),
        ],
        [
            holding("COUNT", 100, 1),
            holding("COUNT", 100, 1),
            holding("VALUE", 500, 1),
            holding("BOTH", 1, 1),
            holding("OK", 100, 1),
        ],
    )
    assert metrics["entry_count_mismatch"] == 3  # COUNT, BOTH, NOLINES
    assert metrics["value_total_mismatch"] == 3  # VALUE, BOTH, NOLINES
    assert failures == metrics["mismatched_filings"] == 4
    assert metrics["unit_mix_suspects"] == 0  # off, but not by a factor of 1000
    assert metrics["examples"] == "BOTH, COUNT, NOLINES, VALUE"


def test_sdq12_skips_filings_that_cannot_add_up(spark_resource: SparkResource) -> None:
    failures, metrics = totals(
        spark_resource,
        [
            summary("NOTICE", None, None),  # no summary page
            summary("SECRET", 10, 9_999, confidential=True),  # lines omitted on purpose
            summary("LOST", 2, 200),  # one of its lines is in quarantine
            summary("OPEN", 1, 100, confidential=False),
        ],
        [holding("LOST", 100, 1), holding("OPEN", 100, 1), holding("OTHER", 1, 1)],
        [("infotable", "LOST"), ("submission", "OPEN"), ("infotable", None)],
    )
    assert failures == 0
    assert metrics["filings"] == 4
    assert (
        metrics["skipped_no_summary"],
        metrics["skipped_confidential"],
        metrics["skipped_quarantined_lines"],
        metrics["compared"],
    ) == (1, 1, 1, 1)


def test_sdq12_compares_in_the_filing_unit(spark_resource: SparkResource) -> None:
    # A 2022 filing: lines and total both in thousands, so they match as filed.
    failures, _ = totals(
        spark_resource,
        [summary("K", 2, 6_386)],
        [holding("K", 6_336, 100_000, "THOUSANDS"), holding("K", 50, 1_000, "THOUSANDS")],
    )
    assert failures == 0


def test_sdq12_counts_lines_and_total_in_different_units(spark_resource: SparkResource) -> None:
    failures, metrics = totals(
        spark_resource,
        [
            summary("LINES_IN_DOLLARS", 2, 6_386),  # total in thousands
            summary("TOTAL_IN_DOLLARS", 1, 5_304_131),  # lines in thousands
        ],
        [
            holding("LINES_IN_DOLLARS", 6_336_000, 100_000),
            holding("LINES_IN_DOLLARS", 50_000, 1_000),
            holding("TOTAL_IN_DOLLARS", 5_304, 14_219),
        ],
    )
    assert metrics["unit_mix_suspects"] == 2
    assert failures == metrics["value_total_mismatch"] == 2
