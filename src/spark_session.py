import logging
import os
import sys
from typing import Optional

from pyspark.sql import SparkSession


LOGGER = logging.getLogger(__name__)


def create_spark_session(
    app_name: str = "QuickCart",
    master: str = "local[*]",
    shuffle_partitions: int = 8,
) -> SparkSession:
    """Create or reuse a configured SparkSession."""
    try:
        java_home = os.environ.get("JAVA_HOME")
        if not java_home:
            raise RuntimeError(
                "JAVA_HOME is not set. Configure it to a Java 17 installation "
                "before starting Spark."
            )

        os.environ["PYSPARK_PYTHON"] = sys.executable
        os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
        builder = (
            SparkSession.builder.appName(app_name)
            .master(master)
            .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.ansi.enabled", "false")
            .config("spark.ui.enabled", "false")
        )
        spark = builder.getOrCreate()
        spark.sparkContext.setLogLevel("WARN")
        LOGGER.info(
            "SparkSession ready: app=%s, master=%s, version=%s",
            app_name,
            master,
            spark.version,
        )
        return spark
    except Exception as exc:
        LOGGER.exception("Unable to create SparkSession")
        raise RuntimeError(f"Unable to create SparkSession: {exc}") from exc
