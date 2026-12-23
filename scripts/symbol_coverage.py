"""Derive symbol/day coverage from a single validated Gold release. Never create price bars."""
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

FILE = "symbol_daily_coverage.parquet"
TABLE = "stock_lake.gold.symbol_daily_coverage"
SCHEMA = pa.schema([
    ("symbol", pa.string()), ("market_type", pa.string()), ("exchange_name", pa.string()),
    ("trade_date", pa.date32()), ("bar_count", pa.int64()), ("data_status", pa.string()),
    ("gold_snapshot_id", pa.string()),
])


def unregistered_windows(windows, run_ids):
    """Do not resubmit a subset of a queued, successful or failed repair."""
    import re
    from datetime import date, timedelta
    from check_snapshot import group_days
    covered = set()
    for run_id in run_ids:
        match = re.fullmatch(r"manual__repair_(\d{4}-\d{2}-\d{2})_(\d{4}-\d{2}-\d{2})", run_id)
        if match:
            start, end = map(date.fromisoformat, match.groups())
            covered.update(start + timedelta(days=i) for i in range((end-start).days+1))
    needed = set()
    for window in windows:
        start, end = (date.fromisoformat(window[k]) for k in ("from_date","to_date"))
        needed.update(start + timedelta(days=i) for i in range((end-start).days+1))
    return group_days(needed - covered)


def classify(day, instrument, bars, schedule, market_open, exchange_seen):
    if bars:
        return "AVAILABLE"
    listed = instrument.get("listed_date")
    last = instrument.get("last_trading_date")
    removed = instrument.get("delisted_date")
    if (listed and day < listed) or (last and day > last) or (removed and day >= removed):
        return "OUTSIDE_LISTING"
    if schedule in ("holiday", "weekend"):
        return schedule.upper()
    if not market_open:
        return "MISSING_DATA"
    if not exchange_seen:
        return "MISSING_EXCHANGE"
    return "NEEDS_REVIEW"


def build(root, snapshot):
    root = Path(root)
    catalog = {row["symbol"]: row for row in pq.read_table(root / "dim_instrument.parquet").to_pylist()}
    calendar = pq.read_table(root / "trading_calendar.parquet").to_pylist()
    dates = sorted({r["trade_date"] for r in calendar})
    schedules = {(r["trade_date"],r["exchange_name"]):r for r in calendar}
    daily = pq.read_table(root / "ohlcv_daily.parquet",
                          columns=["symbol","market_type","trade_date","bar_count"])
    bars = {(r["symbol"],r["market_type"],r["trade_date"]):r["bar_count"] for r in daily.to_pylist()}
    if len(bars) != len(daily) or not bars or min(bars.values()) < 1:
        raise ValueError("Invalid Gold keys or bar count")
    identities = sorted({(s,k) for s,k,_ in bars})
    observed = {d for _,_,d in bars}
    closed = {d for d in dates if all(row["schedule_status"] in ("holiday","weekend")
              for row in calendar if row["trade_date"] == d)}
    counts = Counter()
    path = root / FILE
    with TemporaryDirectory(dir=root) as tmp:
        temp = Path(tmp) / FILE
        with pq.ParquetWriter(temp, SCHEMA, compression="zstd") as writer:
            batch = []
            for symbol, kind in identities:
                inst = catalog[symbol] if kind == "STOCK" else {}
                exchange = inst.get("exchange_name")
                for d in dates:
                    row = schedules.get((d,exchange))
                    schedule = row["schedule_status"] if row else (
                        ("weekend" if d.weekday() >= 5 else "holiday") if d in closed else None)
                    n = bars.get((symbol,kind,d),0)
                    status = classify(d, inst, n, schedule, d in observed,
                                      not row or row["observed_stock_rows"] > 0)
                    counts[status] += 1
                    batch.append((symbol,kind,exchange,d,n,status,str(snapshot)))
                if len(batch) >= 20000:
                    writer.write_table(pa.Table.from_arrays(list(zip(*batch)),schema=SCHEMA))
                    batch.clear()
            if batch:
                writer.write_table(pa.Table.from_arrays(list(zip(*batch)),schema=SCHEMA))
        if counts["AVAILABLE"] != len(bars) or sum(counts.values()) != len(dates)*len(identities):
            raise ValueError("Coverage does not reconcile with Gold/calendar")
        temp.replace(path)
    return dict(counts)


def publish_table(spark, root):
    # Export runs in local Spark mode inside Airflow, with the same local staging directory.
    frame = spark.read.parquet((Path(root) / FILE).resolve().as_uri())
    (frame.writeTo(TABLE).using("iceberg").tableProperty("format-version", "2")
     .createOrReplace())


if __name__ == "__main__":
    import json
    from check_snapshot import active
    root = active()
    print(build(root, json.loads((root / "metadata.json").read_text())["snapshot_id"]))
