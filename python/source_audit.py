import csv
import json
import hashlib
import re

from pathlib import Path
from decimal import Decimal, InvalidOperation
from datetime import datetime, timezone

import pandas as pd


ROOT = Path(__file__).resolve().parents[1]

OUTPUT = ROOT / "output"
REPORTS = OUTPUT / "reports"

SOURCE = ROOT / "data/sales_transactions.csv"

REPORTS.mkdir(parents=True, exist_ok=True)


EXPECTED_SHA256 = (
    "dba43ace7cac40937d03ac1af7824938"
    "d3b273004f77ff58a650c62cb8f88ce8"
)

EXPECTED_COLUMNS = [
    "event_id",
    "order_id",
    "event_timestamp",
    "customer_id",
    "product_id",
    "product_category",
    "region",
    "sales_channel",
    "quantity",
    "unit_price_inr",
    "discount_amount_inr",
    "payment_method",
    "payment_status",
    "order_value_inr"
]

DOMAINS = {
    "region": [
        "North", "South", "East", "West", "Central"
    ],
    "product_category": [
        "Electronics", "Apparel",
        "Home and Kitchen", "Beauty", "Grocery"
    ],
    "sales_channel": [
        "Website", "Mobile App", "Physical Store"
    ],
    "payment_method": [
        "UPI", "Card", "Net Banking", "Wallet"
    ],
    "payment_status": [
        "Successful", "Failed"
    ]
}

MONEY_COLUMNS = [
    "unit_price_inr",
    "discount_amount_inr",
    "order_value_inr"
]


def sha256(path):

    return hashlib.sha256(
        path.read_bytes()
    ).hexdigest()


def read_json(path):

    return json.loads(
        path.read_text(encoding="utf-8-sig")
    )


def save_json(path, data):

    path.write_text(
        json.dumps(data, indent=2, default=str),
        encoding="utf-8"
    )


def to_paise(value):

    number = Decimal(str(value))

    if not number.is_finite():
        raise ValueError("Non-finite monetary value")

    paise = number * 100

    if paise != paise.to_integral_value():
        raise ValueError("More than two decimal places")

    return int(paise)


def run_audit():

    checks = []

    def check(name, condition, details=None):

        status = "PASS" if bool(condition) else "FAIL"

        checks.append({
            "check": name,
            "status": status,
            "details": details
        })

        print(
            f"{len(checks):02d}. "
            f"{name:<48} | {status}"
        )


    print("\n===== CONSOLIDATED SOURCE DATA AUDIT =====")

    # 1. Verify frozen environment evidence

    environment = read_json(
        OUTPUT / "environment_qa_report.json"
    )

    manifest = read_json(
        OUTPUT / "dependency_manifest.json"
    )

    check(
        "Environment QA",
        environment["overall_status"] == "PASS"
    )

    check(
        "Dependency manifest integrity",
        sha256(OUTPUT / "dependency_manifest.json")
        == environment["dependency_manifest_sha256"]
    )

    check(
        "Direct dependency file integrity",
        sha256(ROOT / "requirements.txt")
        == manifest["windows_python"][
            "requirements_sha256"
        ]
    )

    check(
        "Complete dependency lock integrity",
        sha256(ROOT / "requirements-lock.txt")
        == manifest["windows_python"][
            "requirements_lock_sha256"
        ]
    )


    # 2. Load source without changing its contents

    source_hash = sha256(SOURCE)

    check(
        "Original source fingerprint",
        source_hash == EXPECTED_SHA256
    )

    check(
        "Exactly one source CSV",
        list((ROOT / "data").rglob("*.csv"))
        == [SOURCE]
    )

    df = pd.read_csv(
        SOURCE,
        dtype=str,
        keep_default_na=False
    )

    check(
        "Dataset dimensions",
        df.shape == (15000, 14),
        list(df.shape)
    )

    check(
        "Exact source schema",
        df.columns.tolist() == EXPECTED_COLUMNS
    )

    if df.columns.tolist() != EXPECTED_COLUMNS:

        raise RuntimeError(
            "Source schema mismatch."
        )


    # 3. Missing data and duplicate audit

    blank_cells = int(
        df.apply(
            lambda col: col.str.strip().eq("")
        ).sum().sum()
    )

    duplicate_rows = int(df.duplicated().sum())

    duplicate_events = int(
        df["event_id"].duplicated().sum()
    )

    duplicate_orders = int(
        df["order_id"].duplicated().sum()
    )

    check("Missing or blank values", blank_cells == 0)

    check("Exact duplicate rows", duplicate_rows == 0)

    check("Duplicate event IDs", duplicate_events == 0)

    check("Duplicate order IDs", duplicate_orders == 0)


    # 4. Identifier format checks

    id_patterns = {
        "event_id": r"EVT-\d{6}",
        "order_id": r"ORD-\d{6}",
        "customer_id": r"CUS-\d{5}",
        "product_id": r"PRD-[1-5]-\d{3}"
    }

    for column, pattern in id_patterns.items():

        valid = df[column].str.fullmatch(pattern)

        check(
            f"Valid {column} format",
            valid.all(),
            {"invalid": int((~valid).sum())}
        )


    # 5. Categorical validation

    for column, allowed in DOMAINS.items():

        invalid = ~df[column].isin(allowed)

        check(
            f"Allowed {column} values",
            not invalid.any(),
            {
                "invalid_count": int(invalid.sum()),
                "observed_values": sorted(
                    df[column].unique().tolist()
                )
            }
        )


    # 6. Timestamp validation

    timestamps = pd.to_datetime(
        df["event_timestamp"],
        utc=True,
        errors="coerce"
    )

    check(
        "Valid event timestamps",
        timestamps.notna().all()
    )

    check(
        "Explicit UTC timestamp convention",
        df["event_timestamp"].str.endswith("Z").all()
    )

    check(
        "Expected historical period",
        (
            timestamps.ge(
                pd.Timestamp("2026-10-01T00:00:00Z")
            )
            & timestamps.lt(
                pd.Timestamp("2026-10-06T00:00:00Z")
            )
        ).all()
    )

    check(
        "Chronological source order",
        timestamps.is_monotonic_increasing
    )


    # 7. Quantity and currency checks

    quantity_valid = df["quantity"].str.fullmatch(
        r"[1-9]\d*"
    )

    check(
        "Positive integer quantity",
        quantity_valid.all()
    )

    paise_columns = {}

    for column in MONEY_COLUMNS:

        values = []
        invalid_count = 0

        for value in df[column]:

            try:

                values.append(to_paise(value))

            except (
                InvalidOperation,
                ValueError,
                OverflowError
            ):

                values.append(None)
                invalid_count += 1

        paise_columns[column] = values

        check(
            f"Exact currency precision: {column}",
            invalid_count == 0,
            {"invalid_count": invalid_count}
        )


    valid_numeric = (
        quantity_valid.all()
        and all(
            value is not None
            for values in paise_columns.values()
            for value in values
        )
    )

    if not valid_numeric:

        save_json(
            OUTPUT / "data_quality_report.json",
            {
                "checks": checks,
                "overall_status": "FAIL"
            }
        )

        raise RuntimeError(
            "Invalid numerical source values."
        )


    # 8. Convert to integer financial representation

    analytical = df.copy()

    analytical["quantity"] = (
        df["quantity"].astype("int64")
    )

    analytical["event_time"] = timestamps

    analytical["unit_price_paise"] = (
        paise_columns["unit_price_inr"]
    )

    analytical["discount_paise"] = (
        paise_columns["discount_amount_inr"]
    )

    analytical["order_value_paise"] = (
        paise_columns["order_value_inr"]
    )

    gross = (
        analytical["quantity"]
        * analytical["unit_price_paise"]
    )

    discount = analytical["discount_paise"]

    value = analytical["order_value_paise"]

    check(
        "Positive unit prices",
        analytical["unit_price_paise"].gt(0).all()
    )

    check(
        "Nonnegative discounts",
        discount.ge(0).all()
    )

    check(
        "Discount does not exceed gross value",
        discount.le(gross).all()
    )

    check(
        "Nonnegative net order value",
        value.ge(0).all()
    )

    mismatch_count = int(
        ((gross - discount) != value).sum()
    )

    check(
        "Exact order value arithmetic",
        mismatch_count == 0,
        {"mismatches": mismatch_count}
    )


    # 9. Product-category relationship

    category_codes = {
        "Electronics": "1",
        "Apparel": "2",
        "Home and Kitchen": "3",
        "Beauty": "4",
        "Grocery": "5"
    }

    actual_codes = (
        df["product_id"].str.split("-").str[1]
    )

    expected_codes = (
        df["product_category"].map(category_codes)
    )

    check(
        "Product and category consistency",
        actual_codes.eq(expected_codes).all()
    )

    check(
        "Source file remains unchanged",
        sha256(SOURCE) == source_hash
    )


    # 10. Final audit gate

    failed = [
        item for item in checks
        if item["status"] == "FAIL"
    ]

    report = {
        "source": "data/sales_transactions.csv",
        "source_sha256": source_hash,
        "rows": len(df),
        "columns": len(df.columns),
        "missing_cells": blank_cells,
        "duplicate_rows": duplicate_rows,
        "duplicate_event_ids": duplicate_events,
        "duplicate_order_ids": duplicate_orders,
        "order_value_mismatches": mismatch_count,
        "checks": checks,
        "checks_passed": len(checks) - len(failed),
        "checks_failed": len(failed),
        "overall_status": (
            "PASS" if not failed else "FAIL"
        )
    }

    save_json(
        OUTPUT / "data_quality_report.json",
        report
    )

    print("\nAudit checks:", len(checks))
    print("Checks passed:", report["checks_passed"])
    print("Checks failed:", len(failed))

    if failed:

        raise RuntimeError(
            "Source audit failed. "
            "Dataset freeze has been prevented."
        )


    # 11. Freeze the validated source

    freeze = {
        "source": "data/sales_transactions.csv",
        "source_sha256": source_hash,
        "frozen_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),
        "data_origin": "Synthetic",
        "generation_seed": 15015,
        "row_grain": "One unique order transaction",
        "source_rows": len(df),
        "validated_rows": len(analytical),
        "removed_rows": 0,
        "imputed_cells": 0,
        "source_modified": False,
        "columns": EXPECTED_COLUMNS,
        "allowed_domains": DOMAINS,
        "event_time_timezone": "UTC",
        "business_timezone": "Asia/Kolkata",
        "first_event_utc": str(timestamps.min()),
        "last_event_utc": str(timestamps.max()),
        "financial_precision": "Integer paise",
        "anomaly_injection": (
            "Performed during controlled replay, "
            "not in the frozen source"
        ),
        "audit_report_sha256": sha256(
            OUTPUT / "data_quality_report.json"
        ),
        "overall_status": "PASS"
    }

    save_json(
        OUTPUT / "dataset_freeze_manifest.json",
        freeze
    )

    print("\n===== DATASET FREEZE =====")

    print("Original rows:", len(df))
    print("Validated rows:", len(analytical))
    print("Removed rows:", 0)
    print("Imputed cells:", 0)
    print("SHA-256:", source_hash)
    print("Dataset freeze | PASS")

    return analytical


def calculate_metrics(frame):

    orders = len(frame)

    successful = frame[
        frame["payment_status"].eq("Successful")
    ]

    failed = frame[
        frame["payment_status"].eq("Failed")
    ]

    successful_paise = int(
        successful["order_value_paise"].sum()
    )

    failed_paise = int(
        failed["order_value_paise"].sum()
    )

    total_paise = int(
        frame["order_value_paise"].sum()
    )

    assert total_paise == (
        successful_paise + failed_paise
    )

    assert orders == len(successful) + len(failed)

    return {
        "valid_orders": orders,
        "successful_orders": len(successful),
        "failed_orders": len(failed),
        "ordered_quantity": int(
            frame["quantity"].sum()
        ),
        "total_order_value_paise": total_paise,
        "successful_value_paise": successful_paise,
        "failed_value_paise": failed_paise,
        "total_order_value_inr": total_paise / 100,
        "successful_value_inr": successful_paise / 100,
        "failed_value_inr": failed_paise / 100,
        "average_successful_order_value_inr": (
            successful_paise / (100 * len(successful))
            if len(successful) else None
        ),
        "payment_success_rate_pct": (
            len(successful) / orders * 100
            if orders else None
        ),
        "payment_failure_rate_pct": (
            len(failed) / orders * 100
            if orders else None
        )
    }


def build_baseline(df):

    print("\n===== SOURCE BUSINESS KPI BASELINE =====")

    metrics = calculate_metrics(df)

    summary = pd.DataFrame(
        list(metrics.items()),
        columns=["metric", "value"]
    )

    # String formatting avoids displaying large
    # integer paise totals in scientific notation.

    for name, value in metrics.items():

        if isinstance(value, float):

            print(f"{name:<42} : {value:,.2f}")

        else:

            print(f"{name:<42} : {value}")


    summary.to_csv(
        REPORTS / "source_baseline_kpis.csv",
        index=False
    )

    save_json(
        REPORTS / "source_baseline_kpis.json",
        metrics
    )


    # Segment-level business metrics

    dimensions = [
        "region",
        "product_category",
        "sales_channel",
        "payment_method"
    ]

    for dimension in dimensions:

        records = []

        for name, group in df.groupby(dimension):

            result = calculate_metrics(group)

            result[dimension] = name

            result["successful_value_share_pct"] = (
                result["successful_value_paise"]
                / metrics["successful_value_paise"]
                * 100
            )

            result["failed_order_share_pct"] = (
                result["failed_orders"]
                / metrics["failed_orders"]
                * 100
            )

            records.append(result)

        segment = pd.DataFrame(records)

        segment = segment.sort_values(
            "successful_value_paise",
            ascending=False
        )

        for column in [
            "valid_orders",
            "successful_orders",
            "failed_orders",
            "ordered_quantity",
            "total_order_value_paise",
            "successful_value_paise",
            "failed_value_paise"
        ]:

            assert int(segment[column].sum()) == (
                metrics[column]
            )

        segment.to_csv(
            REPORTS / f"source_baseline_{dimension}.csv",
            index=False,
            float_format="%.6f"
        )

        print(f"\n===== {dimension.upper()} PERFORMANCE =====")

        print(
            segment[
                [
                    dimension,
                    "valid_orders",
                    "successful_orders",
                    "failed_orders",
                    "successful_value_inr",
                    "average_successful_order_value_inr",
                    "payment_failure_rate_pct"
                ]
            ].round(2).to_string(index=False)
        )


    # Independent Python CSV + Decimal verification

    with SOURCE.open(
        encoding="utf-8",
        newline=""
    ) as handle:

        records = list(csv.DictReader(handle))

    success_records = [
        row for row in records
        if row["payment_status"] == "Successful"
    ]

    fail_records = [
        row for row in records
        if row["payment_status"] == "Failed"
    ]

    independent_success = sum(
        Decimal(row["order_value_inr"])
        for row in success_records
    )

    independent_failed = sum(
        Decimal(row["order_value_inr"])
        for row in fail_records
    )

    assert len(records) == metrics["valid_orders"]

    assert len(success_records) == (
        metrics["successful_orders"]
    )

    assert len(fail_records) == (
        metrics["failed_orders"]
    )

    assert int(independent_success * 100) == (
        metrics["successful_value_paise"]
    )

    assert int(independent_failed * 100) == (
        metrics["failed_value_paise"]
    )

    assert sum(
        int(row["quantity"])
        for row in records
    ) == metrics["ordered_quantity"]

    assert sha256(SOURCE) == EXPECTED_SHA256

    print("\n===== BASELINE VERIFICATION =====")

    print("Segment reconciliation | PASS")
    print("Independent order counts | PASS")
    print("Independent successful value | PASS")
    print("Independent failed value | PASS")
    print("Independent ordered quantity | PASS")
    print("Frozen source integrity | PASS")

    print("\n===== PHASE 2 BATCH A: PASS =====")


if __name__ == "__main__":

    source_df = run_audit()

    build_baseline(source_df)