"""Build and validate supplemental datasets for the dashboard export."""

import csv
import io
import re
from collections import Counter
from datetime import date, timedelta
from itertools import islice
from urllib.request import urlopen

import pyarrow as pa
import pyarrow.parquet as pq


OHLC = ("open", "high", "low", "close")
DAILY_KEY = ("symbol", "market_type", "resolution", "trade_date")
SILVER = "stock_lake.silver.ohlcv"
PRICE_SOURCE = "https://developers.dnse.com.vn/docs/guide/intro/trading-flow/"
SECTOR_SOURCE = "https://huggingface.co/datasets/kjhq/Vietnam-Stock-Symbols-and-Metadata"
SECTOR_REVISION = "eb67067649b033e43e9ebd14ae3233a828fb2fb0"
SLD_LISTING = "https://owa.hnx.vn/ftp/cims/2026/4_W3/000000016142514_SLD_Bao_cao_thuong_nien_2025..pdf#page=73"
SLD_DELISTING = "https://www.dnse.com.vn/hoc/tb-huy-niem-yet-giao-dich-ma-chung-khoan-sld-ke-tu-ngay-13-11-2026"
NATIONAL_DAY = {
    "HOSE": "https://staticfile.hsx.vn/Uploads/UploadDocuments/2428610/20251209%20-%20HOSE%20-%20Notice%20of%20trading%20holiday%20schedule%20for%202026%20-%20PV.pdf",
    "HNX": "https://hnx.vn/vi-vn/chi-tiet-lich-nghi-gd-60023268.html?_page=1",
}
CULTURE_DAY = {
    "HOSE": "https://cafef.vn/du-lieu/hose-3019217/hose-thong-bao-ve-lich-nghi-giao-dich-ngay-van-hoa-viet-nam-nam-2026.chn",
    "HNX": "https://hnx.vn/en-gb/chi-tiet-lich-nghi-gd-60023839.html?_page=1",
}

INTRADAY_SCHEMA = pa.schema([
    ("symbol", pa.string()), ("market_type", pa.string()), ("resolution", pa.string()),
    ("trade_date", pa.date32()), ("trade_ts", pa.timestamp("s", tz="UTC")),
    *((name, pa.decimal128(20, 6)) for name in OHLC), ("volume", pa.int64()),
])
METRICS_SCHEMA = pa.schema([
    ("symbol", pa.string()), ("market_type", pa.string()), ("resolution", pa.string()),
    ("trade_date", pa.date32()), ("first_bar_at", pa.timestamp("s", tz="UTC")),
    ("last_bar_at", pa.timestamp("s", tz="UTC")),
    ("estimated_traded_value_vnd", pa.decimal128(34, 6)),
])
CALENDAR_SCHEMA = pa.schema([
    ("trade_date", pa.date32()), ("exchange_name", pa.string()), ("schedule_status", pa.string()),
    ("reason", pa.string()), ("source_url", pa.string()), ("observed_stock_rows", pa.int32()),
    ("data_status", pa.string()),
])


def add_historical_instruments(instruments):
    historical = {
        "symbol": "SLD", "company_name": "Công ty Cổ phần Địa ốc Sacom", "short_name": "SAMLAND",
        "exchange_code": "UPX", "exchange_name": "UPCoM", "listed_date": date(2025, 8, 15),
        "snapshot_date": None,
    }
    row = instruments.setdefault("SLD", historical)
    row.update({
        "last_trading_date": date(2026, 11, 12), "delisted_date": date(2026, 11, 13),
        "last_trading_date_source_url": SLD_DELISTING,
    })
    if row is historical:
        row["source_url"] = SLD_LISTING
    return historical["symbol"] if row is historical else None


def add_reference_sectors(instruments, stock_symbols, cache_dir):
    cache = cache_dir / f"vietnam-stock-sectors-{SECTOR_REVISION}.csv"
    if cache.exists():
        content = cache.read_text(encoding="utf-8-sig")
    else:
        dataset = f"{SECTOR_SOURCE}/resolve/{SECTOR_REVISION}/vietnam.csv"
        with urlopen(dataset, timeout=20) as response:
            content = response.read().decode("utf-8-sig")
    rows = list(csv.DictReader(io.StringIO(content)))
    sectors = {(row["ticker"], row["market"].upper()): row["sector"].strip() for row in rows if row["sector"].strip()}
    if not sectors:
        raise ValueError("The reference sector dataset is empty.")
    if not cache.exists():
        cache_dir.mkdir(parents=True, exist_ok=True)
        cache.write_text(content, encoding="utf-8")
    for row in instruments.values():
        name = sectors.get((row["symbol"], (row["exchange_name"] or "").upper()))
        if name:
            row["sector_name"] = name
            row["sector_code"] = re.sub(r"[^A-Z0-9]+", "_", name.upper()).strip("_")
    return {
        "sector_source_url": SECTOR_SOURCE, "sector_source_revision": SECTOR_REVISION,
        "sector_source_license": "CC0-1.0", "sector_source_revision_date": "2025-09-20",
        "gold_stock_symbols_with_sector": sum(bool(instruments.get(symbol, {}).get("sector_code")) for symbol in stock_symbols),
    }


def write_calendar(staging, gold, instruments):
    coverage = Counter(
        (row["trade_date"], instruments.get(row["symbol"], {}).get("exchange_name"))
        for row in gold if row["market_type"] == "STOCK"
    )
    first, last = min(row["trade_date"] for row in gold), max(row["trade_date"] for row in gold)
    calendar = []
    missing_by_exchange = Counter()
    for offset in range((last - first).days + 1):
        day = first + timedelta(days=offset)
        for exchange in ("HOSE", "HNX", "UPCoM"):
            schedule_exchange = "HNX" if exchange == "UPCoM" else exchange
            status, reason, source = "expected_weekday", None, None
            if date(2026, 8, 31) <= day <= date(2026, 9, 2):
                status, reason, source = "holiday", "Quốc khánh", NATIONAL_DAY[schedule_exchange]
            elif day == date(2026, 11, 24):
                status, reason, source = "holiday", "Ngày Văn hóa Việt Nam", CULTURE_DAY[schedule_exchange]
            elif day.weekday() >= 5:
                status = "weekend"
            observed = coverage[day, exchange]
            if status == "expected_weekday":
                data_status = "observed" if observed else "investigate_no_data"
                if not observed:
                    missing_by_exchange[exchange] += 1
            else:
                data_status = "review_closed_day_data" if observed else "closed"
            calendar.append({
                "trade_date": day, "exchange_name": exchange, "schedule_status": status,
                "reason": reason, "source_url": source, "observed_stock_rows": observed,
                "data_status": data_status,
            })
    pq.write_table(pa.Table.from_pylist(calendar, CALENDAR_SCHEMA), staging / "trading_calendar.parquet")
    return {"calendar_rows": len(calendar), "calendar_weekdays_to_review_by_exchange": dict(missing_by_exchange)}


def write_silver_datasets(spark, staging, gold):
    from pyspark.sql import functions as F

    snapshot = spark.table(f"{SILVER}.refs").where("name = 'main'").first().snapshot_id
    candles = spark.sql(f"SELECT * FROM {SILVER} VERSION AS OF {snapshot}")
    candles = candles.where("resolution = '1' AND market_type IN ('STOCK', 'INDEX')")
    aggregates = candles.groupBy(*DAILY_KEY).agg(
        F.count("*").alias("bar_count"), F.sum("volume").alias("volume"),
        F.min("epoch_seconds").alias("first_bar_at"), F.max("epoch_seconds").alias("last_bar_at"),
        F.min_by("open", "epoch_seconds").alias("open"), F.max("high").alias("high"),
        F.min("low").alias("low"), F.max_by("close", "epoch_seconds").alias("close"),
        F.sum(F.when(F.col("market_type") == "STOCK", F.col("close") * F.col("volume") * 1000))
        .alias("estimated_traded_value_vnd"),
    ).collect()
    gold_keys = {tuple(row[name] for name in DAILY_KEY): row for row in gold}
    if len(aggregates) != len(gold_keys):
        raise ValueError("Silver and Gold have a different number of daily keys.")
    metrics = []
    for entry in aggregates:
        row = entry.asDict()
        original = gold_keys.get(tuple(row[name] for name in DAILY_KEY))
        if original is None or any(row[name] != original[name] for name in (*OHLC, "volume", "bar_count")):
            raise ValueError(f"Silver daily aggregate differs from Gold for {row['symbol']} {row['trade_date']}.")
        metrics.append(row)
    pq.write_table(pa.Table.from_pylist(metrics, METRICS_SCHEMA), staging / "ohlcv_daily_metrics.parquet")

    # Date-ordered row groups let the dashboard prune intraday queries by day.
    rows = candles.withColumn("trade_ts", F.col("epoch_seconds")).select(*INTRADAY_SCHEMA.names)
    rows = rows.repartition(48, "trade_date").sortWithinPartitions("trade_date", "symbol", "trade_ts")
    exported = 0
    with pq.ParquetWriter(staging / "ohlcv_intraday.parquet", INTRADAY_SCHEMA, compression="zstd") as writer:
        with_iter = rows.toLocalIterator()
        while batch := [row.asDict() for row in islice(with_iter, 50_000)]:
            writer.write_table(pa.Table.from_pylist(batch, INTRADAY_SCHEMA))
            exported += len(batch)
    if exported != sum(row["bar_count"] for row in gold):
        raise ValueError("Exported intraday row count differs from the validated Gold bar count.")
    return {
        "silver_snapshot_id": str(snapshot), "intraday_rows": exported, "daily_metric_rows": len(metrics),
        "estimated_traded_value_method": "sum(minute close * minute volume * 1000), STOCK only",
        "stock_price_unit_source_url": PRICE_SOURCE,
    }
