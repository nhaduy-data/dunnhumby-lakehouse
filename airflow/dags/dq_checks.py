"""Data Quality Gates cho Dunnhumby Lakehouse (TV4).

Giao diện chuẩn theo Hợp đồng dữ liệu:
    dq_checks.run(spark, layer: str, week: int) -> dict

Nếu bất kỳ rule nào thất bại, in báo cáo chi tiết và raise ValueError
để dừng DAG ngay lập tức trước tầng Gold.
"""
from __future__ import annotations

from typing import Any


def _scalar(spark, sql: str) -> Any:
    return spark.sql(sql).collect()[0][0]


def _check_bronze(spark, week: int) -> list[dict[str, Any]]:
    cnt = int(
        _scalar(
            spark,
            f"SELECT COUNT(*) FROM lake.bronze.transactions WHERE CAST(week_no AS INT) = {week}",
        )
    )
    results = [
        {
            "rule": "bronze_has_rows",
            "passed": cnt > 0,
            "detail": f"bronze_cnt={cnt} (yêu cầu > 0)",
        }
    ]
    if week >= 16:
        results.append(
            {
                "rule": "bronze_row_range",
                "passed": 20000 <= cnt <= 40000,
                "detail": f"bronze_cnt={cnt} (yêu cầu 20000..40000 cho tuần >= 16)",
            }
        )
    else:
        results.append(
            {
                "rule": "bronze_row_range",
                "passed": True,
                "detail": f"bỏ qua cho tuần {week} (< 16), bronze_cnt={cnt}",
            }
        )

    if 9 <= week <= 101:
        causal_cnt = int(
            _scalar(
                spark,
                f"SELECT COUNT(*) FROM lake.bronze.causal WHERE CAST(week_no AS INT) = {week}",
            )
        )
        results.append(
            {
                "rule": "bronze_causal_row_range",
                "passed": 300000 <= causal_cnt <= 600000,
                "detail": f"bronze_causal_cnt={causal_cnt} (yêu cầu 300000..600000 cho tuần 9..101)",
            }
        )
    else:
        results.append(
            {
                "rule": "bronze_causal_row_range",
                "passed": True,
                "detail": f"bỏ qua cho tuần {week} (causal chỉ có tuần 9..101)",
            }
        )
    return results


def _check_silver(spark, week: int) -> list[dict[str, Any]]:
    bronze_cnt = int(
        _scalar(
            spark,
            f"SELECT COUNT(*) FROM lake.bronze.transactions WHERE CAST(week_no AS INT) = {week}",
        )
    )
    silver_cnt = int(
        _scalar(
            spark,
            f"SELECT COUNT(*) FROM lake.silver.transactions WHERE week_no = {week}",
        )
    )
    quarantine_cnt = int(
        _scalar(
            spark,
            f"SELECT COUNT(*) FROM lake.silver.transactions_quarantine WHERE week_no = {week}",
        )
    )

    dup_cnt = int(
        _scalar(
            spark,
            f"""
            SELECT COUNT(*) FROM (
                SELECT basket_id, product_id
                FROM lake.silver.transactions
                WHERE week_no = {week}
                GROUP BY basket_id, product_id
                HAVING COUNT(*) > 1
            ) t
            """,
        )
    )

    orphan_cnt = int(
        _scalar(
            spark,
            f"""
            SELECT COUNT(*)
            FROM lake.silver.transactions t
            LEFT ANTI JOIN lake.silver.products p
                ON t.product_id = p.product_id
            WHERE t.week_no = {week}
            """,
        )
    )

    neg_cnt = int(
        _scalar(
            spark,
            f"""
            SELECT COUNT(*)
            FROM lake.silver.transactions
            WHERE week_no = {week}
              AND (quantity < 0 OR sales_value < 0)
            """,
        )
    )

    results = [
        {
            "rule": "silver_reconciliation",
            "passed": bronze_cnt == (silver_cnt + quarantine_cnt),
            "detail": (
                f"bronze={bronze_cnt}, silver={silver_cnt}, quarantine={quarantine_cnt} "
                f"(silver+quarantine={silver_cnt + quarantine_cnt})"
            ),
        },
        {
            "rule": "silver_pk_unique",
            "passed": dup_cnt == 0,
            "detail": f"dup_cnt={dup_cnt} (yêu cầu == 0)",
        },
        {
            "rule": "silver_fk_product",
            "passed": orphan_cnt == 0,
            "detail": f"orphan_cnt={orphan_cnt} (yêu cầu == 0)",
        },
        {
            "rule": "silver_non_negative",
            "passed": neg_cnt == 0,
            "detail": f"neg_cnt={neg_cnt} (yêu cầu == 0; giữ nguyên giá trị 0)",
        },
    ]

    if 9 <= week <= 101:
        causal_dup_cnt = int(
            _scalar(
                spark,
                f"""
                SELECT COUNT(*) FROM (
                    SELECT product_id, store_id
                    FROM lake.silver.causal
                    WHERE week_no = {week}
                    GROUP BY product_id, store_id
                    HAVING COUNT(*) > 1
                ) t
                """,
            )
        )
        bronze_causal_distinct = int(
            _scalar(
                spark,
                f"""
                SELECT COUNT(*) FROM (
                    SELECT DISTINCT product_id, store_id
                    FROM lake.bronze.causal
                    WHERE CAST(week_no AS INT) = {week}
                ) t
                """,
            )
        )
        silver_causal_cnt = int(
            _scalar(
                spark,
                f"SELECT COUNT(*) FROM lake.silver.causal WHERE week_no = {week}",
            )
        )
        quar_causal_cnt = int(
            _scalar(
                spark,
                f"SELECT COUNT(*) FROM lake.silver.causal_quarantine WHERE week_no = {week}",
            )
        )
        results.extend(
            [
                {
                    "rule": "silver_causal_pk_unique",
                    "passed": causal_dup_cnt == 0,
                    "detail": f"causal_dup_cnt={causal_dup_cnt} (yêu cầu == 0)",
                },
                {
                    "rule": "silver_causal_reconciliation",
                    "passed": bronze_causal_distinct == (silver_causal_cnt + quar_causal_cnt),
                    "detail": (
                        f"bronze_distinct={bronze_causal_distinct}, silver={silver_causal_cnt}, "
                        f"quarantine={quar_causal_cnt} (silver+quarantine={silver_causal_cnt + quar_causal_cnt})"
                    ),
                },
            ]
        )
    else:
        results.extend(
            [
                {
                    "rule": "silver_causal_pk_unique",
                    "passed": True,
                    "detail": f"bỏ qua cho tuần {week} (causal chỉ có tuần 9..101)",
                },
                {
                    "rule": "silver_causal_reconciliation",
                    "passed": True,
                    "detail": f"bỏ qua cho tuần {week} (causal chỉ có tuần 9..101)",
                },
            ]
        )

    return results


def _check_gold(spark, week: int) -> list[dict[str, Any]]:
    gold_rev = float(
        _scalar(
            spark,
            f"SELECT ROUND(COALESCE(SUM(sales_value), 0.0), 2) FROM lake.gold.fact_sales WHERE week_no = {week}",
        )
    )
    silver_rev = float(
        _scalar(
            spark,
            f"SELECT ROUND(COALESCE(SUM(sales_value), 0.0), 2) FROM lake.silver.transactions WHERE week_no = {week}",
        )
    )
    diff = abs(gold_rev - silver_rev)

    promo_lines = int(
        _scalar(
            spark,
            f"SELECT COALESCE(SUM(line_count), 0) FROM lake.gold.mart_promo_sales WHERE week_no = {week}",
        )
    )
    fact_lines = int(
        _scalar(
            spark,
            f"SELECT COUNT(*) FROM lake.gold.fact_sales WHERE week_no = {week}",
        )
    )

    return [
        {
            "rule": "gold_revenue_match",
            "passed": diff < 0.01,
            "detail": f"gold_rev={gold_rev:.2f}, silver_rev={silver_rev:.2f}, diff={diff:.4f} (yêu cầu < 0.01)",
        },
        {
            "rule": "gold_promo_line_count_match",
            "passed": promo_lines == fact_lines,
            "detail": f"mart_promo_sales_lines={promo_lines}, fact_sales_lines={fact_lines} (yêu cầu bằng nhau)",
        },
    ]


def run(spark, layer: str, week: int) -> dict[str, Any]:
    """Chạy bộ kiểm tra chất lượng cho 1 lớp ('bronze', 'silver', hoặc 'gold') tại tuần `week`."""
    layer_norm = layer.strip().lower()
    week_int = int(week)

    dispatch = {
        "bronze": _check_bronze,
        "silver": _check_silver,
        "gold": _check_gold,
    }
    if layer_norm not in dispatch:
        raise ValueError(f"Layer không hợp lệ: '{layer}'. Chỉ chấp nhận: bronze, silver, gold.")

    checks = dispatch[layer_norm](spark, week_int)
    failed = [c for c in checks if not c["passed"]]

    print(f"=== DQ REPORT | layer={layer_norm} | week={week_int} ===")
    for c in checks:
        status = "PASS" if c["passed"] else "FAIL"
        print(f"  [{status}] {c['rule']}: {c['detail']}")

    report = {
        "layer": layer_norm,
        "week": week_int,
        "passed": len(failed) == 0,
        "checks": checks,
        "failed_rules": [c["rule"] for c in failed],
    }

    if failed:
        summary = "; ".join(f"{c['rule']} ({c['detail']})" for c in failed)
        raise ValueError(f"DQ FAILED [layer={layer_norm}, week={week_int}]: {summary}")

    return report
