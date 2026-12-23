"""Read-only Spark profiling for the current Iceberg Bronze/Silver/Gold tables."""

from __future__ import annotations

import csv
import json
import os
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
OUTPUT = ROOT / "docs" / "analysis-results"


def load_dotenv() -> None:
    for env_file in (ROOT / ".env", ROOT.parent / ".env"):
        if not env_file.is_file():
            continue
        for line in env_file.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, value = line.split("=", 1)
                os.environ.setdefault(key.strip(), value.strip().strip("\"'"))
        break


def init_spark():
    spark_home = os.environ.get("SPARK_HOME")
    if not spark_home:
        raise RuntimeError("Set SPARK_HOME to the local Spark installation.")
    spark_lib = Path(spark_home) / "python" / "lib"
    sys.path.insert(0, str(spark_lib / "pyspark.zip"))
    py4j = next(spark_lib.glob("py4j-*.zip"), None)
    if py4j:
        sys.path.insert(0, str(py4j))

    from pyspark.sql import SparkSession

    jar_dir = Path.home() / ".ivy2.5.2" / "jars"
    jar_names = [
        "org.apache.iceberg_iceberg-spark-runtime-4.1_2.13-1.12.0.jar",
        "org.apache.hadoop_hadoop-aws-3.4.2.jar",
        "software.amazon.awssdk_bundle-2.29.52.jar",
        "software.amazon.s3.analyticsaccelerator_analyticsaccelerator-s3-1.2.1.jar",
        "org.wildfly.openssl_wildfly-openssl-2.1.4.Final.jar",
    ]
    jars = [jar_dir / name for name in jar_names]
    missing = [str(jar) for jar in jars if not jar.is_file()]
    if os.getenv("SPARK_CONNECTORS_BUNDLED") == "1":
        jars = []
        missing = []
    if missing:
        raise RuntimeError("Missing Spark connector jars: " + ", ".join(missing))

    endpoint = os.environ.get("MINIO_ENDPOINT", "http://localhost:9100")
    access = os.environ.get("MINIO_ACCESS_KEY") or os.environ.get("MINIO_ROOT_USER")
    secret = os.environ.get("MINIO_SECRET_KEY") or os.environ.get("MINIO_ROOT_PASSWORD")
    if not access or not secret:
        raise RuntimeError("Set MinIO credentials in the environment or repo .env file.")

    return (
        SparkSession.builder.appName("stock-stage-a-quality-profile")
        .master(os.getenv("SPARK_MASTER", "local[2]"))
        .config("spark.driver.extraClassPath", os.pathsep.join(str(jar) for jar in jars) or ".")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.stock_lake", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.stock_lake.type", "hadoop")
        .config("spark.sql.catalog.stock_lake.warehouse", "s3a://stock-lakehouse/warehouse")
        .config("spark.sql.defaultCatalog", "stock_lake")
        .config("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
        .config("spark.hadoop.fs.s3a.endpoint", endpoint)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.access.key", access)
        .config("spark.hadoop.fs.s3a.secret.key", secret)
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .config("spark.sql.shuffle.partitions", "48")
        .getOrCreate()
    )


def write_csv(df, path: Path) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    rows = df.collect()
    columns = df.columns
    with path.open("w", encoding="utf-8-sig", newline="") as target:
        writer = csv.writer(target)
        writer.writerow(columns)
        for row in rows:
            writer.writerow([row[column] for column in columns])
    return len(rows)


def main() -> None:
    load_dotenv()
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window

    spark = init_spark()
    spark.sparkContext.setLogLevel("WARN")
    try:
        silver = spark.table("stock_lake.silver.ohlcv").cache()
        gold = spark.table("stock_lake.gold.ohlcv_daily").cache()
        bronze = spark.table("stock_lake.bronze.ohlcv_payload")

        total_rows = silver.count()
        key_cols = ["symbol", "market_type", "resolution", "epoch_seconds"]
        null_exprs = [
            F.sum(F.when(F.col(column).isNull(), 1).otherwise(0)).alias(column)
            for column in silver.columns
        ]
        nulls = silver.agg(*null_exprs).first().asDict()
        row_metrics = silver.agg(
            F.countDistinct("symbol").alias("symbols"),
            F.countDistinct("trade_date").alias("trade_dates"),
            F.min("trade_date").alias("first_date"),
            F.max("trade_date").alias("last_date"),
            F.min("trade_ts").alias("first_timestamp"),
            F.max("trade_ts").alias("last_timestamp"),
            F.sum(F.when(F.col("low") > F.col("open"), 1).otherwise(0)).alias("low_gt_open"),
            F.sum(F.when(F.col("low") > F.col("close"), 1).otherwise(0)).alias("low_gt_close"),
            F.sum(F.when(F.col("high") < F.col("open"), 1).otherwise(0)).alias("high_lt_open"),
            F.sum(F.when(F.col("high") < F.col("close"), 1).otherwise(0)).alias("high_lt_close"),
            F.sum(F.when(F.col("high") < F.col("low"), 1).otherwise(0)).alias("high_lt_low"),
            F.sum(F.when(F.col("volume") < 0, 1).otherwise(0)).alias("negative_volume"),
            F.sum(F.when(F.col("volume") == 0, 1).otherwise(0)).alias("zero_volume"),
            F.sum(F.when(
                (F.col("open") <= 0) | (F.col("high") <= 0) |
                (F.col("low") <= 0) | (F.col("close") <= 0), 1
            ).otherwise(0)).alias("nonpositive_price_rows"),
        ).first().asDict()
        row_metrics["silver_rows"] = total_rows
        row_metrics["bronze_payload_rows"] = bronze.count()
        row_metrics["gold_daily_rows"] = gold.count()
        row_metrics["null_counts"] = nulls
        row_metrics["null_rates"] = {
            column: (count / total_rows if total_rows else None)
            for column, count in nulls.items()
        }

        markets = silver.groupBy("market_type", "resolution").agg(
            F.count(F.lit(1)).alias("bars"),
            F.countDistinct("symbol").alias("symbols"),
            F.countDistinct("trade_date").alias("trade_dates"),
        ).orderBy("market_type", "resolution")
        write_csv(markets, OUTPUT / "market_resolution_coverage.csv")

        daily_market = silver.groupBy("trade_date", "market_type", "resolution").agg(
            F.count(F.lit(1)).alias("bars"),
            F.countDistinct("symbol").alias("symbols"),
            F.min("trade_ts").alias("first_timestamp"),
            F.max("trade_ts").alias("last_timestamp"),
        ).orderBy("trade_date", "market_type", "resolution")
        write_csv(daily_market, OUTPUT / "coverage_by_date_market.csv")

        symbol_day = silver.groupBy("symbol", "market_type", "resolution", "trade_date").agg(
            F.count(F.lit(1)).alias("bars"),
            F.min("epoch_seconds").alias("first_epoch_seconds"),
            F.max("epoch_seconds").alias("last_epoch_seconds"),
            F.sum(F.when(F.col("volume") == 0, 1).otherwise(0)).alias("zero_volume_bars"),
        ).cache()
        write_csv(
            symbol_day.orderBy("symbol", "trade_date"),
            OUTPUT / "coverage_by_symbol_day.csv",
        )
        symbol_summary = symbol_day.groupBy("symbol", "market_type", "resolution").agg(
            F.sum("bars").alias("bars"),
            F.countDistinct("trade_date").alias("observed_days"),
            F.min("trade_date").alias("first_date"),
            F.max("trade_date").alias("last_date"),
            F.sum("zero_volume_bars").alias("zero_volume_bars"),
        ).orderBy("symbol", "market_type", "resolution")
        write_csv(symbol_summary, OUTPUT / "coverage_by_symbol.csv")

        active_spans = symbol_summary.select(
            "symbol", "market_type", "resolution", "first_date", "last_date"
        )
        observed_days = daily_market.select("trade_date").distinct()
        candidates = active_spans.crossJoin(observed_days).where(
            (F.col("trade_date") >= F.col("first_date")) &
            (F.col("trade_date") <= F.col("last_date"))
        )
        observed_symbol_days = symbol_day.select(
            "symbol", "market_type", "resolution", "trade_date"
        )
        missing_candidates = candidates.join(
            observed_symbol_days,
            ["symbol", "market_type", "resolution", "trade_date"],
            "left_anti",
        ).orderBy("symbol", "trade_date")
        row_metrics["active_span_symbol_day_candidates"] = candidates.count()
        row_metrics["candidate_missing_symbol_days"] = missing_candidates.count()
        row_metrics["candidate_symbol_day_coverage"] = (
            1 - row_metrics["candidate_missing_symbol_days"] /
            row_metrics["active_span_symbol_day_candidates"]
            if row_metrics["active_span_symbol_day_candidates"] else None
        )
        write_csv(missing_candidates, OUTPUT / "candidate_missing_symbol_days.csv")

        duplicate_groups = silver.groupBy(*key_cols).count().where(F.col("count") > 1)
        duplicate_summary = duplicate_groups.agg(
            F.count(F.lit(1)).alias("duplicate_keys"),
            F.sum(F.col("count") - 1).alias("extra_rows"),
        ).first().asDict()
        row_metrics["duplicate_key_groups"] = duplicate_summary["duplicate_keys"] or 0
        row_metrics["duplicate_extra_rows"] = duplicate_summary["extra_rows"] or 0

        window = Window.partitionBy("symbol", "market_type", "resolution", "trade_date").orderBy("epoch_seconds")
        gaps = silver.select(
            "symbol", "market_type", "resolution", "trade_date", "epoch_seconds",
            F.lag("epoch_seconds").over(window).alias("previous_epoch_seconds"),
        ).withColumn(
            "gap_seconds", F.col("epoch_seconds") - F.col("previous_epoch_seconds")
        ).where(F.col("previous_epoch_seconds").isNotNull())
        gaps = gaps.withColumn(
            "previous_time_of_day_seconds",
            F.hour(F.from_unixtime("previous_epoch_seconds")) * 3600
            + F.minute(F.from_unixtime("previous_epoch_seconds")) * 60
            + F.second(F.from_unixtime("previous_epoch_seconds")),
        ).withColumn(
            "time_of_day_seconds",
            F.hour(F.from_unixtime("epoch_seconds")) * 3600
            + F.minute(F.from_unixtime("epoch_seconds")) * 60
            + F.second(F.from_unixtime("epoch_seconds")),
        ).withColumn(
            "within_common_session_segment",
            (
                (F.col("previous_time_of_day_seconds") >= 9 * 3600)
                & (F.col("time_of_day_seconds") <= 11 * 3600 + 30 * 60)
            )
            | (
                (F.col("previous_time_of_day_seconds") >= 13 * 3600)
                & (F.col("time_of_day_seconds") <= 15 * 3600)
            ),
        )
        session_gaps = gaps.where(
            (F.col("gap_seconds") > 60) & F.col("within_common_session_segment")
        )
        gap_summary = gaps.agg(
            F.sum(F.when(F.col("gap_seconds") > 60, 1).otherwise(0)).alias("intervals_over_60s"),
            F.sum(F.when((F.col("gap_seconds") > 60) & (F.col("gap_seconds") <= 300), 1).otherwise(0)).alias("intervals_61_to_300s"),
            F.sum(F.when((F.col("gap_seconds") > 300) & (F.col("gap_seconds") < 3600), 1).otherwise(0)).alias("intervals_301_to_3599s"),
            F.sum(F.when(F.col("gap_seconds") >= 3600, 1).otherwise(0)).alias("intervals_3600s_or_more"),
            F.max("gap_seconds").alias("maximum_gap_seconds"),
        ).first().asDict()
        row_metrics["minute_gap_summary"] = gap_summary
        session_gap_summary = session_gaps.agg(
            F.count(F.lit(1)).alias("intervals_over_60s_inside_common_segments"),
            F.sum((F.floor(F.col("gap_seconds") / 60) - 1).cast("long")).alias("potential_missing_minutes"),
            F.max("gap_seconds").alias("maximum_gap_seconds"),
            F.countDistinct(F.concat_ws("|", "symbol", "trade_date")).alias("symbol_days_affected"),
        ).first().asDict()
        row_metrics["within_session_gap_summary"] = session_gap_summary
        gap_by_symbol_day = session_gaps.groupBy(
            "symbol", "market_type", "resolution", "trade_date"
        ).agg(
            F.count(F.lit(1)).alias("gaps_over_60s"),
            F.max("gap_seconds").alias("max_gap_seconds"),
            F.sum((F.floor(F.col("gap_seconds") / 60) - 1).cast("long")).alias("possible_missing_minutes"),
        ).orderBy("trade_date", "symbol")
        write_csv(gap_by_symbol_day, OUTPUT / "in_session_gaps_by_symbol_day.csv")
        largest_gaps = session_gaps.orderBy(F.col("gap_seconds").desc()).limit(200)
        write_csv(largest_gaps, OUTPUT / "largest_minute_gaps.csv")
        gaps_by_day = session_gaps.groupBy("trade_date", "market_type", "resolution").agg(
            F.count(F.lit(1)).alias("gaps_over_60s"),
            F.countDistinct("symbol").alias("symbols_with_gaps"),
            F.max("gap_seconds").alias("max_gap_seconds"),
            F.sum((F.floor(F.col("gap_seconds") / 60) - 1).cast("long")).alias("potential_missing_minutes"),
        ).orderBy("trade_date", "market_type")
        write_csv(gaps_by_day, OUTPUT / "minute_gaps_by_date.csv")

        close_quantiles = silver.approxQuantile("close", [0.01, 0.5, 0.95, 0.99, 0.999], 0.001)
        positive_volume = silver.where(F.col("volume") > 0)
        volume_quantiles = positive_volume.approxQuantile("volume", [0.5, 0.95, 0.99, 0.999], 0.001)
        row_metrics["close_quantiles_p01_p50_p95_p99_p999"] = close_quantiles
        row_metrics["positive_volume_quantiles_p50_p95_p99_p999"] = volume_quantiles
        if volume_quantiles:
            row_metrics["volume_above_global_p999"] = positive_volume.where(
                F.col("volume") > F.lit(volume_quantiles[-1])
            ).count()
            row_metrics["volume_at_or_above_global_p999"] = positive_volume.where(
                F.col("volume") >= F.lit(volume_quantiles[-1])
            ).count()
        row_metrics["maximum_volume"] = silver.agg(F.max("volume")).first()[0]
        write_csv(
            silver.orderBy(F.col("volume").desc()).limit(100),
            OUTPUT / "largest_volume_bars.csv",
        )

        returns = silver.withColumn(
            "previous_close", F.lag("close").over(window)
        ).withColumn(
            "absolute_minute_return",
            F.abs(F.col("close") / F.col("previous_close") - F.lit(1.0)),
        ).where(F.col("previous_close") > 0)
        return_quantiles = returns.approxQuantile(
            "absolute_minute_return", [0.5, 0.95, 0.99, 0.999], 0.001
        )
        row_metrics["abs_minute_return_quantiles_p50_p95_p99_p999"] = return_quantiles
        row_metrics["abs_minute_return_over_20pct"] = returns.where(
            F.col("absolute_minute_return") > 0.20
        ).count()
        write_csv(
            returns.where(F.col("absolute_minute_return") > 0.20)
            .select(
                "symbol", "market_type", "resolution", "trade_date", "epoch_seconds",
                "previous_close", "close", "absolute_minute_return",
            )
            .orderBy(F.col("absolute_minute_return").desc())
            .limit(1000),
            OUTPUT / "minute_return_candidates_over_20pct.csv",
        )

        silver_daily = silver.groupBy(
            "symbol", "market_type", "resolution", "trade_date"
        ).agg(
            F.count(F.lit(1)).alias("calc_bar_count"),
            F.min_by("open", "epoch_seconds").alias("calc_open"),
            F.max("high").alias("calc_high"),
            F.min("low").alias("calc_low"),
            F.max_by("close", "epoch_seconds").alias("calc_close"),
            F.sum("volume").cast("long").alias("calc_volume"),
        )
        reconciliation = silver_daily.alias("s").join(
            gold.alias("g"),
            ["symbol", "market_type", "resolution", "trade_date"],
            "full_outer",
        ).cache()
        reconciliation_metrics = reconciliation.agg(
            F.count(F.lit(1)).alias("joined_groups"),
            F.sum(F.when(F.col("s.symbol").isNull(), 1).otherwise(0)).alias("gold_only_groups"),
            F.sum(F.when(F.col("g.symbol").isNull(), 1).otherwise(0)).alias("silver_only_groups"),
            F.sum(F.when(
                F.col("s.symbol").isNotNull() & F.col("g.symbol").isNotNull() & (
                    ~F.col("calc_bar_count").eqNullSafe(F.col("bar_count")) |
                    ~F.col("calc_open").eqNullSafe(F.col("open")) |
                    ~F.col("calc_high").eqNullSafe(F.col("high")) |
                    ~F.col("calc_low").eqNullSafe(F.col("low")) |
                    ~F.col("calc_close").eqNullSafe(F.col("close")) |
                    ~F.col("calc_volume").eqNullSafe(F.col("volume"))
                ), 1).otherwise(0)
            ).alias("value_mismatch_groups"),
        ).first().asDict()
        row_metrics["silver_gold_reconciliation"] = reconciliation_metrics
        mismatches = reconciliation.where(
            F.col("s.symbol").isNull() | F.col("g.symbol").isNull() |
            ~F.col("calc_bar_count").eqNullSafe(F.col("bar_count")) |
            ~F.col("calc_open").eqNullSafe(F.col("open")) |
            ~F.col("calc_high").eqNullSafe(F.col("high")) |
            ~F.col("calc_low").eqNullSafe(F.col("low")) |
            ~F.col("calc_close").eqNullSafe(F.col("close")) |
            ~F.col("calc_volume").eqNullSafe(F.col("volume"))
        ).select(
            "symbol", "market_type", "resolution", "trade_date",
            "calc_bar_count", "bar_count", "calc_open", "open", "calc_high", "high",
            "calc_low", "low", "calc_close", "close", "calc_volume", "volume",
        ).orderBy("trade_date", "symbol")
        write_csv(mismatches, OUTPUT / "silver_gold_mismatches.csv")

        OUTPUT.mkdir(parents=True, exist_ok=True)
        (OUTPUT / "quality_checks.json").write_text(
            json.dumps(row_metrics, ensure_ascii=False, indent=2, default=str),
            encoding="utf-8",
        )
        print(json.dumps(row_metrics, ensure_ascii=False, indent=2, default=str))
        print(f"DETAILS_DIR={OUTPUT}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
