"""Dedicated Unit Tests for Member 4 – Business Analytics, Window Functions & A4 Cache."""
from __future__ import annotations

import datetime
import tempfile
import unittest
from decimal import Decimal

from pyspark.sql.types import (
    DateType,
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from src.common import create_spark, rows_to_df
from src.member4_analytics import run_analytics_stage


def _sample_integrated_schema() -> StructType:
    return StructType([
        StructField("order_id", StringType(), True),
        StructField("order_line_id", StringType(), True),
        StructField("order_date", DateType(), True),
        StructField("order_month", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("customer_name", StringType(), True),
        StructField("customer_city", StringType(), True),
        StructField("customer_segment", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("product_name", StringType(), True),
        StructField("category", StringType(), True),
        StructField("brand", StringType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("unit_price", DecimalType(18, 2), True),
        StructField("gross_amount", DecimalType(18, 2), True),
        StructField("discount_amount", DecimalType(18, 2), True),
        StructField("net_sales", DecimalType(18, 2), True),
        StructField("channel", StringType(), True),
        StructField("order_city", StringType(), True),
        StructField("customer_match_status", StringType(), True),
        StructField("product_match_status", StringType(), True),
        StructField("payment_record_count", IntegerType(), True),
        StructField("payment_amount_total", DecimalType(18, 2), True),
        StructField("first_payment_date", DateType(), True),
        StructField("last_payment_date", DateType(), True),
        StructField("payment_statuses", StringType(), True),
        StructField("invalid_payment_amount_records", IntegerType(), True),
        StructField("invalid_payment_date_records", IntegerType(), True),
        StructField("delivery_record_count", IntegerType(), True),
        StructField("dispatch_date", DateType(), True),
        StructField("delivery_date", DateType(), True),
        StructField("delivery_statuses", StringType(), True),
        StructField("courier_partners", StringType(), True),
        StructField("delivery_duration_days", IntegerType(), True),
        StructField("invalid_delivery_date_records", IntegerType(), True),
        StructField("inverted_delivery_date_records", IntegerType(), True),
    ])


class Member4AnalyticsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = create_spark("QuickCart-Test-M4", master="local[2]", shuffle_partitions=1)
        cls.tmp = tempfile.TemporaryDirectory()
        d1 = datetime.date(2025, 1, 5)
        d2 = datetime.date(2025, 1, 10)
        d3 = datetime.date(2025, 2, 12)
        rows = [
            ("O1", "OL1", d1, "2025-01", "C1", "Alice", "Bengaluru", "Consumer", "P1", "Laptop", "Electronics", "Nova",
             2, Decimal("1000.00"), Decimal("2000.00"), Decimal("100.00"), Decimal("1900.00"), "WEB", "Bengaluru",
             "MATCHED", "MATCHED", 1, Decimal("1900.00"), d1, d1, "PAID", 0, 0,
             1, d1, datetime.date(2025, 1, 8), "DELIVERED", "QuickShip", 3, 0, 0),
            ("O2", "OL2", d2, "2025-01", "C1", "Alice", "Bengaluru", "Consumer", "P2", "Mouse", "Electronics", "Nova",
             1, Decimal("500.00"), Decimal("500.00"), Decimal("50.00"), Decimal("450.00"), "MOBILE", "Bengaluru",
             "MATCHED", "MATCHED", 2, Decimal("450.00"), d2, d2, "PAID,PENDING", 0, 0,
             1, d2, datetime.date(2025, 1, 17), "DELIVERED", "BlueDart", 5, 0, 0),
            ("O3", "OL3", d2, "2025-01", "C2", "Bob", "Bengaluru", "Corporate", "P3", "Shirt", "Fashion", "Aster",
             3, Decimal("400.00"), Decimal("1200.00"), Decimal("200.00"), Decimal("1000.00"), "WEB", "Bengaluru",
             "MATCHED", "MATCHED", 0, None, None, None, "MISSING", 0, 0,
             1, d2, datetime.date(2025, 1, 11), "RETURNED", "BlueDart", -1, 0, 1),
            ("O4", "OL4", d3, "2025-02", "C3", "Cara", "Mumbai", "Consumer", "P1", "Laptop", "Electronics", "Nova",
             1, Decimal("1000.00"), Decimal("1000.00"), Decimal("0.00"), Decimal("1000.00"), "MARKETPLACE", "Mumbai",
             "MATCHED", "MATCHED", 1, Decimal("1000.00"), d3, d3, "PAID", 0, 0,
             0, None, None, "MISSING", None, None, 0, 0),
        ]
        df = rows_to_df(cls.spark, rows, _sample_integrated_schema())
        cls.outputs = run_analytics_stage(cls.spark, df, report_dir=cls.tmp.name, log_dir=cls.tmp.name)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.tmp.cleanup()

    def test_gross_discount_and_net_sales_calculation(self):
        row = self.outputs["net_sales_formula_check"].first()
        self.assertEqual(row["total_rows"], 4)
        self.assertAlmostEqual(float(row["total_gross_amount"]), 4700.00, places=2)
        self.assertAlmostEqual(float(row["total_discount_amount"]), 350.00, places=2)
        self.assertAlmostEqual(float(row["total_net_sales"]), 4350.00, places=2)
        self.assertEqual(row["formula_mismatch_rows"], 0)

    def test_daily_and_monthly_sales_aggregation(self):
        daily = {str(r["order_date"]): float(r["net_sales"]) for r in self.outputs["daily_sales"].collect()}
        self.assertAlmostEqual(daily["2025-01-05"], 1900.00, places=2)
        self.assertAlmostEqual(daily["2025-01-10"], 1450.00, places=2)
        self.assertAlmostEqual(daily["2025-02-12"], 1000.00, places=2)

        monthly = {r["order_month"]: float(r["net_sales"]) for r in self.outputs["monthly_sales"].collect()}
        self.assertAlmostEqual(monthly["2025-01"], 3350.00, places=2)
        self.assertAlmostEqual(monthly["2025-02"], 1000.00, places=2)

    def test_category_and_channel_revenue(self):
        cat = {r["category"]: float(r["net_sales"]) for r in self.outputs["category_performance"].collect()}
        self.assertAlmostEqual(cat["Electronics"], 3350.00, places=2)
        self.assertAlmostEqual(cat["Fashion"], 1000.00, places=2)

        ch = {r["channel"]: float(r["net_sales"]) for r in self.outputs["channel_performance"].collect()}
        self.assertAlmostEqual(ch["WEB"], 2900.00, places=2)
        self.assertAlmostEqual(ch["MARKETPLACE"], 1000.00, places=2)
        self.assertAlmostEqual(ch["MOBILE"], 450.00, places=2)

    def test_top_product_ranking_within_category(self):
        prods = self.outputs["top_10_products"].collect()
        elec = [r for r in prods if r["category"] == "Electronics"]
        self.assertEqual(elec[0]["product_id"], "P1")
        self.assertEqual(elec[0]["category_rank"], 1)
        self.assertAlmostEqual(float(elec[0]["net_sales"]), 2900.00, places=2)
        self.assertEqual(elec[1]["product_id"], "P2")
        self.assertEqual(elec[1]["category_rank"], 2)

    def test_top_customer_ranking_within_city(self):
        custs = self.outputs["top_10_customers"].collect()
        blr = [r for r in custs if r["customer_city"] == "Bengaluru"]
        self.assertEqual(blr[0]["customer_id"], "C1")
        self.assertEqual(blr[0]["city_rank"], 1)
        self.assertAlmostEqual(float(blr[0]["total_spend"]), 2350.00, places=2)
        self.assertEqual(blr[1]["customer_id"], "C2")
        self.assertEqual(blr[1]["city_rank"], 2)

    def test_latest_order_and_repeat_customer_calculation(self):
        life = {r["customer_id"]: r for r in self.outputs["customer_lifetime_spend"].collect()}
        self.assertEqual(life["C1"]["order_count"], 2)
        self.assertTrue(life["C1"]["is_repeat_customer"])
        self.assertEqual(str(life["C1"]["latest_order_date"]), "2025-01-10")
        self.assertEqual(life["C1"]["latest_order_id"], "O2")
        self.assertFalse(life["C2"]["is_repeat_customer"])
        self.assertFalse(life["C3"]["is_repeat_customer"])

    def test_running_daily_revenue(self):
        run = [float(r["running_net_sales"]) for r in self.outputs["daily_running_revenue"].collect()]
        self.assertEqual(run, [1900.00, 3350.00, 4350.00])

    def test_payment_status_and_exceptions_summary(self):
        ps = {r["payment_status"]: r["order_count"] for r in self.outputs["payment_status_summary"].collect()}
        self.assertEqual(ps["PAID"], 3)
        self.assertEqual(ps["PENDING"], 1)
        self.assertEqual(ps["MISSING"], 1)

        exc = self.outputs["payment_exceptions_summary"].first()
        self.assertEqual(exc["orders_missing_payment"], 1)
        self.assertEqual(exc["orders_with_multiple_payments"], 1)
        self.assertAlmostEqual(float(exc["net_sales_missing_payment"]), 1000.00, places=2)

    def test_delivery_metrics_exclude_inverted_dates_from_valid_average(self):
        dm = self.outputs["delivery_duration_metrics"].first()
        self.assertEqual(dm["orders_with_valid_delivery_duration"], 2)
        self.assertAlmostEqual(float(dm["average_delivery_days"]), 4.00, places=2)
        self.assertEqual(dm["orders_with_negative_inverted_duration"], 1)
        self.assertEqual(dm["orders_with_null_delivery_duration"], 1)

    def test_cache_comparison_structure_and_in_memory_plan(self):
        cc = {r["execution_mode"]: r for r in self.outputs["cache_comparison"].collect()}
        self.assertIn("uncached_4_actions", cc)
        self.assertIn("cached_total_incl_materialization", cc)
        self.assertEqual(cc["results_match"]["observation"], "True")
        self.assertEqual(cc["plan_uses_in_memory_table_scan"]["observation"], "True")


if __name__ == "__main__":
    unittest.main()
