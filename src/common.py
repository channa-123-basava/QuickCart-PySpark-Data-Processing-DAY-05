from __future__ import annotations

import datetime
import os
import sys
from decimal import Decimal
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DecimalType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructType,
)


def project_root() -> Path:
    return Path(__file__).resolve().parents[1]


def ensure_dir(path: str | Path) -> Path:
    p = Path(path)
    p.mkdir(parents=True, exist_ok=True)
    return p


def create_spark(
    app_name: str = "QuickCart-Day05-PySpark",
    master: str = "local[*]",
    shuffle_partitions: int = 8,
) -> SparkSession:
    """Create a local Spark session suitable for the shared 100k-line dataset.

    Sets PYSPARK_PYTHON/PYSPARK_DRIVER_PYTHON to the active interpreter (needed on
    Windows where 'python3' may not exist), disables ANSI strict casting so Member 2
    can quarantine malformed numeric/date strings cleanly (T06), and attaches the
    pure-Java WinLocalFileSystem shim on Windows when HADOOP_HOME is unset.
    """
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    builder = (
        SparkSession.builder
        .appName(app_name)
        .master(master)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.sql.execution.arrow.pyspark.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
    )

    shim_jar = project_root() / "scripts" / "win_fs_shim" / "win-local-fs.jar"
    if os.name == "nt" and not os.environ.get("HADOOP_HOME") and shim_jar.exists():
        jar_str = str(shim_jar.resolve())
        builder = (
            builder
            .config("spark.driver.extraClassPath", jar_str)
            .config("spark.executor.extraClassPath", jar_str)
            .config("spark.hadoop.fs.file.impl", "quickcart.winfs.WinLocalFileSystem")
            .config("spark.hadoop.fs.file.impl.disable.cache", "true")
        )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def _sql_literal(value, data_type=None) -> str:
    if value is None:
        if data_type is not None:
            return f"CAST(NULL AS {data_type.simpleString().upper()})"
        return "NULL"
    if isinstance(value, bool):
        lit = "TRUE" if value else "FALSE"
        return f"CAST({lit} AS {data_type.simpleString().upper()})" if data_type else lit
    if isinstance(value, datetime.date) and not isinstance(value, datetime.datetime):
        lit = f"DATE '{value.isoformat()}'"
        return lit
    if isinstance(value, Decimal):
        if isinstance(data_type, DecimalType):
            return f"CAST('{value}' AS DECIMAL({data_type.precision},{data_type.scale}))"
        return f"CAST('{value}' AS DECIMAL(18,2))"
    if isinstance(value, int):
        if isinstance(data_type, IntegerType):
            return f"CAST({value} AS INT)"
        if isinstance(data_type, LongType):
            return f"CAST({value} AS BIGINT)"
        if isinstance(data_type, DoubleType):
            return f"CAST({value} AS DOUBLE)"
        return f"CAST({value} AS BIGINT)"
    if isinstance(value, float):
        return f"CAST({value} AS DOUBLE)"
    escaped = str(value).replace("\\", "\\\\").replace("'", "\\'")
    if data_type is not None and isinstance(data_type, StringType):
        return f"CAST('{escaped}' AS STRING)"
    return f"'{escaped}'"


def rows_to_df(spark: SparkSession, rows: list[tuple], schema_or_cols) -> DataFrame:
    """Create a small DataFrame purely in the Spark JVM using SQL VALUES.

    Avoids spawning Python worker subprocesses on Windows for small summary tables
    and unit-test fixtures (dramatically faster than spark.createDataFrame on Windows).
    """
    if isinstance(schema_or_cols, StructType):
        names = [f.name for f in schema_or_cols.fields]
        types = [f.dataType for f in schema_or_cols.fields]
        if not rows:
            return spark.createDataFrame([], schema_or_cols)
        value_rows = [
            "(" + ", ".join(_sql_literal(v, t) for v, t in zip(r, types)) + ")"
            for r in rows
        ]
        col_list = ", ".join(f"`{n}`" for n in names)
        return spark.sql(f"SELECT * FROM VALUES {', '.join(value_rows)} AS t({col_list})")

    # schema_or_cols is a list of column names -> infer types from non-null values per column.
    names = list(schema_or_cols)
    if not rows:
        return spark.createDataFrame([], ", ".join(f"{n} string" for n in names))
    col_types = []
    for idx in range(len(names)):
        sample = next((r[idx] for r in rows if r[idx] is not None), None)
        if isinstance(sample, bool):
            col_types.append(BooleanType())
        elif isinstance(sample, int):
            col_types.append(LongType())
        elif isinstance(sample, float):
            col_types.append(DoubleType())
        elif isinstance(sample, Decimal):
            col_types.append(DecimalType(18, 2))
        elif isinstance(sample, datetime.date):
            col_types.append(DateType())
        else:
            col_types.append(StringType())
    value_rows = [
        "(" + ", ".join(_sql_literal(v, t) for v, t in zip(r, col_types)) + ")"
        for r in rows
    ]
    col_list = ", ".join(f"`{n}`" for n in names)
    return spark.sql(f"SELECT * FROM VALUES {', '.join(value_rows)} AS t({col_list})")


def write_csv(df: DataFrame, path: str | Path, single_file: bool = True) -> None:
    """Write a Spark CSV output directory; Spark creates part-*.csv inside it."""
    out = df.coalesce(1) if single_file else df
    (
        out.write.mode("overwrite")
        .option("header", "true")
        .option("emptyValue", "")
        .csv(str(path))
    )


def write_text(path: str | Path, content: str) -> None:
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(content, encoding="utf-8")


def is_blank(column_name: str):
    return F.col(column_name).isNull() | (F.length(F.trim(F.col(column_name))) == 0)


def count_rows(df: DataFrame) -> int:
    return df.count()


def print_banner(title: str) -> None:
    line = "=" * 76
    print(f"\n{line}\n{title}\n{line}")


def show_table(label: str, df: DataFrame, limit: int = 12) -> None:
    print(f"\n--- {label} ---")
    df.show(limit, truncate=False)
