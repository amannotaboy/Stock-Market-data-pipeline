"""Export the current Gold snapshot and the latest complete DNSE instrument snapshot."""

import json
import os
from collections import defaultdict
from datetime import date, datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

import boto3
import pyarrow as pa
import pyarrow.parquet as pq

from analyze_quality import ROOT, init_spark, load_dotenv
from check_snapshot import active, reconcile
import symbol_coverage
from dashboard_data import add_historical_instruments, add_reference_sectors, write_calendar, write_silver_datasets


OUTPUT = ROOT / "data" / "dashboard"
GOLD = "stock_lake.gold.ohlcv_daily"
EXCHANGES = {"STO": "HOSE", "STX": "HNX", "UPX": "UPCoM"}
INSTRUMENT_SOURCE = "https://developers.dnse.com.vn/docs/dnse/get-instruments/"
FILES = (
    "ohlcv_daily.parquet", "dim_instrument.parquet", "ohlcv_daily_metrics.parquet",
    "ohlcv_intraday.parquet", "trading_calendar.parquet", symbol_coverage.FILE, "metadata.json",
)
GOLD_SCHEMA = pa.schema([
    ("symbol", pa.string()), ("market_type", pa.string()),
    ("resolution", pa.string()), ("trade_date", pa.date32()),
    ("open", pa.decimal128(20, 6)), ("high", pa.decimal128(20, 6)),
    ("low", pa.decimal128(20, 6)), ("close", pa.decimal128(20, 6)),
    ("volume", pa.int64()), ("bar_count", pa.int64()),
    ("ma20", pa.decimal128(24, 10)), ("reference_date", pa.date32()),
    ("reference_close", pa.decimal128(20, 6)), ("change", pa.decimal128(21, 6)),
    ("change_pct", pa.float64()),
    ("updated_at", pa.timestamp("us", tz="UTC")),
])
INSTRUMENT_SCHEMA = pa.schema([
    ("symbol", pa.string()), ("company_name", pa.string()),
    ("short_name", pa.string()), ("exchange_code", pa.string()),
    ("exchange_name", pa.string()), ("listed_date", pa.date32()),
    ("snapshot_date", pa.date32()), ("source_url", pa.string()),
    ("last_trading_date", pa.date32()), ("delisted_date", pa.date32()),
    ("last_trading_date_source_url", pa.string()),
    ("sector_code", pa.string()), ("sector_name", pa.string()),
])


def export_gold(spark):
    from pyspark.sql import functions as F

    snapshot_id = spark.table(f"{GOLD}.refs").where("name = 'main'").first().snapshot_id
    selected = spark.sql(f"SELECT * FROM {GOLD} VERSION AS OF {snapshot_id}")
    selected = selected.where("resolution = '1' AND market_type IN ('STOCK', 'INDEX')")
    # Also support a rolling deployment while a pre-indicator Spark image is still running.
    if "ma20" not in selected.columns:
        from pyspark.sql.window import Window
        sessions = selected.select("trade_date").distinct().withColumn(
            "reference_date", F.lag("trade_date").over(Window.orderBy("trade_date")))
        history = Window.partitionBy("symbol", "market_type", "resolution").orderBy("trade_date")
        trailing = history.rowsBetween(-19, 0)
        selected = (selected.join(F.broadcast(sessions), "trade_date")
                    .withColumn("ma20", F.when(F.count("*").over(trailing) == 20,
                                               F.avg("close").over(trailing).cast("decimal(24,10)")))
                    .withColumn("reference_close", F.when(
                        F.lag("trade_date").over(history) == F.col("reference_date"), F.lag("close").over(history)))
                    .withColumn("change", F.col("close") - F.col("reference_close"))
                    .withColumn("change_pct", F.when(F.col("reference_close") > 0,
                                F.col("change").cast("double") * 100 / F.col("reference_close"))))
    selected = selected.withColumn("updated_at", F.unix_micros("updated_at"))
    records = [row.asDict() for row in selected.select(*GOLD_SCHEMA.names).collect()]
    key_columns = ("symbol", "market_type", "resolution", "trade_date")
    keys = {tuple(row[column] for column in key_columns) for row in records}
    if not records or len(keys) != len(records):
        raise ValueError("Gold export is empty or has duplicate keys.")
    return records, str(snapshot_id)


def instrument_pages(client, bucket):
    groups = defaultdict(dict)
    paginator = client.get_paginator("list_objects_v2")
    for prefix in ("source=dnse/entity=instrument_master/", "backfill/source=dnse/entity=instrument_master/"):
        for listing in paginator.paginate(Bucket=bucket, Prefix=prefix):
            for item in listing.get("Contents", []):
                key = item["Key"]
                partition, marker, suffix = key.partition("/symbol=PAGE-")
                if marker:
                    page, _, run = suffix.partition("/resolution=snapshot/")
                    if page.isdigit() and run.endswith(".json"):
                        groups[partition, run][int(page)] = item
    return sorted(groups.values(), key=lambda pages: max(item["LastModified"] for item in pages.values()), reverse=True)


def minio_client():
    return boto3.client(
        "s3", endpoint_url=os.getenv("MINIO_ENDPOINT", "http://localhost:9100"),
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID") or os.getenv("MINIO_ACCESS_KEY") or os.getenv("MINIO_ROOT_USER"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY") or os.getenv("MINIO_SECRET_KEY") or os.getenv("MINIO_ROOT_PASSWORD"),
        region_name=os.getenv("MINIO_REGION", "us-east-1"),
    )


def export_instruments():
    client = minio_client()
    bucket = os.getenv("MINIO_BUCKET_RAW", "stock-raw")
    for pages in instrument_pages(client, bucket):
        if sorted(pages) != list(range(1, len(pages) + 1)):
            continue
        envelopes = []
        for page in sorted(pages):
            with client.get_object(Bucket=bucket, Key=pages[page]["Key"])["Body"] as body:
                envelopes.append(json.load(body))
        responses = [envelope["response"] for envelope in envelopes]
        if not all(isinstance(response, dict) and isinstance(response.get("data"), list) for response in responses):
            continue
        totals = {response.get("total") for response in responses}
        rows = [row for response in responses for row in response["data"]]
        if totals != {len(rows)} or not rows:
            continue
        symbols = {}
        snapshot_date = date.fromisoformat(envelopes[0]["snapshot_date_local"])
        for row in rows:
            if row.get("securityGroupId") != "ST" or not row.get("symbol"):
                continue
            symbol = row["symbol"].strip().upper()
            exchange = row.get("marketId")
            symbols.setdefault(symbol, {
                "symbol": symbol, "company_name": row.get("name") or row.get("shortName"),
                "short_name": row.get("shortName"), "exchange_code": exchange,
                "exchange_name": EXCHANGES.get(exchange),
                "listed_date": date.fromisoformat(row["listedDate"]) if row.get("listedDate") else None,
                "snapshot_date": snapshot_date, "source_url": INSTRUMENT_SOURCE,
            })
        if symbols:
            return symbols, envelopes[0]["dag_run_id"], snapshot_date.isoformat()
    raise ValueError("No complete paginated DNSE instrument snapshot was found in MinIO.")


def supplement_instruments(instruments, stocks, previous):
    """Keep the provenance of delisted stocks absent from the current DNSE master."""
    missing = stocks.difference(instruments)
    if not missing or not previous.is_file():
        return []
    history = pq.read_table(previous, filters=[("symbol", "in", sorted(missing))])
    added = []
    for row in history.to_pylist():
        if row["symbol"] in missing and row["company_name"]:
            instruments[row["symbol"]] = row
            added.append(row["symbol"])
    return sorted(added)


def export_snapshot(spark, staging):
    gold, snapshot_id = export_gold(spark)
    instruments, run_id, snapshot_date = export_instruments()
    historical_symbol = add_historical_instruments(instruments)
    stocks = {row["symbol"] for row in gold if row["market_type"] == "STOCK"}
    historical = supplement_instruments(instruments, stocks, active(OUTPUT) / "dim_instrument.parquet")
    dates = {row["trade_date"] for row in gold}
    metadata = {
        "source_table": GOLD, "snapshot_id": snapshot_id, "resolution": "1",
        "exported_at_utc": datetime.now(timezone.utc).isoformat(),
        "first_trade_date": min(dates).isoformat(), "last_trade_date": max(dates).isoformat(),
        "gold_rows": len(gold), "trade_dates": len(dates), "stock_symbols": len(stocks),
        "index_symbols": sorted({row["symbol"] for row in gold if row["market_type"] == "INDEX"}),
        "instrument_run_id": run_id, "instrument_snapshot_date": snapshot_date,
        "instrument_rows": len(instruments), "gold_stock_symbols_matched": len(stocks & instruments.keys()),
        "gold_stock_symbols_unmatched": sorted(stocks - instruments.keys()),
        "historical_instrument_symbols_added": historical + ([historical_symbol] if historical_symbol else []),
    }
    if metadata["gold_stock_symbols_unmatched"]:
        raise ValueError(f"Missing instruments: {metadata['gold_stock_symbols_unmatched']}")
    metadata.update(add_reference_sectors(instruments, stocks, ROOT / "data" / "reference"))
    pq.write_table(pa.Table.from_pylist(gold, GOLD_SCHEMA), staging / "ohlcv_daily.parquet")
    pq.write_table(pa.Table.from_pylist(list(instruments.values()), INSTRUMENT_SCHEMA), staging / "dim_instrument.parquet")
    metadata.update(write_calendar(staging, gold, instruments))
    metadata.update(write_silver_datasets(spark, staging, gold))
    metadata["coverage_counts"] = symbol_coverage.build(staging, snapshot_id)
    (staging / "metadata.json").write_text(json.dumps(metadata, indent=2) + "\n", encoding="utf-8")
    return metadata


def main():
    load_dotenv()
    OUTPUT.mkdir(parents=True, exist_ok=True)
    spark = init_spark()
    spark.sparkContext.setLogLevel("WARN")
    try:
        with TemporaryDirectory(dir=OUTPUT) as temporary:
            staging = Path(temporary)
            metadata = export_snapshot(spark, staging)
            reconcile(staging)
            current = active(OUTPUT) / "metadata.json"
            if current.exists():
                old = json.loads(current.read_text(encoding="utf8"))
                if metadata["last_trade_date"] < old["last_trade_date"] or metadata["trade_dates"] < old["trade_dates"]:
                    raise ValueError("Refusing to regress dashboard history")
            symbol_coverage.publish_table(spark, staging)
            # Publish a complete immutable directory with a single atomic pointer swap.
            release = "release-" + staging.name
            staging.rename(OUTPUT / release)
            pointer = OUTPUT / (release + ".tmp")
            pointer.write_text(release, encoding="utf8")
            pointer.replace(OUTPUT / "CURRENT")
    finally:
        spark.stop()
    print(json.dumps({key: value for key, value in metadata.items() if not key.endswith("_unmatched")}, indent=2))


if __name__ == "__main__":
    main()
