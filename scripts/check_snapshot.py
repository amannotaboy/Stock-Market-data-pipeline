"""Offline reconciliation and backfill planning for Market Atlas."""
import json
from datetime import date, timedelta, datetime, timezone
from pathlib import Path
from collections import defaultdict, deque
from math import isclose
import argparse
import pyarrow as pa
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1] / "data" / "dashboard"


def active(root=ROOT):
    pointer = root / "CURRENT"
    if not pointer.exists():
        return root
    name = pointer.read_text(encoding="utf8").strip()
    if not name.startswith("release-") or Path(name).name != name:
        raise ValueError("Invalid dashboard release")
    return root / name


KEY = ["symbol", "market_type", "resolution", "trade_date"]


def rows(root, name, columns):
    for batch in pq.ParquetFile(root / (name + ".parquet")).iter_batches(columns=columns):
        yield from zip(*(col.cast(pa.timestamp("ms")).cast(pa.int64()).to_pylist()
                         if pa.types.is_timestamp(col.type) else col.to_pylist() for col in batch.columns))


def reconcile(root):
    meta = json.loads((root / "metadata.json").read_text(encoding="utf8"))
    daily = {}
    fields = ["open", "high", "low", "close", "volume"]
    for row in rows(root, "ohlcv_daily", KEY + fields + ["bar_count"]):
        key = row[:4]
        if key in daily:
            raise ValueError(f"Duplicate Gold key {key}")
        daily[key] = row[4:]
    metrics = {}
    for row in rows(root, "ohlcv_daily_metrics", KEY + ["first_bar_at", "last_bar_at", "estimated_traded_value_vnd"]):
        if row[:4] in metrics:
            raise ValueError("Duplicate metric")
        metrics[row[:4]] = row[4:]
    days = {k[3] for k in daily}
    if (not days or str(min(days)) != meta["first_trade_date"] or str(max(days)) != meta["last_trade_date"]
            or len(days) != meta["trade_dates"] or len(metrics) != meta["daily_metric_rows"]):
        raise ValueError("Inconsistent coverage metadata")
    if not daily or daily.keys() != metrics.keys() or len(daily) != meta["gold_rows"]:
        raise ValueError("Daily/metrics key mismatch")
    stocks = {key[0] for key in daily if key[1] == "STOCK"}
    instruments = list(rows(root, "dim_instrument", ["symbol"]))
    symbols = {row[0] for row in instruments}
    if (len(instruments) != len(symbols) or len(instruments) != meta["instrument_rows"]
            or len(stocks) != meta["stock_symbols"] or not stocks.issubset(symbols)):
        raise ValueError("Incomplete or duplicate stock dimension")
    calendar = list(rows(root, "trading_calendar", ["trade_date", "exchange_name"]))
    if len(set(calendar)) != len(calendar) or len(calendar) != meta["calendar_rows"]:
        raise ValueError("Duplicate or missing calendar keys")
    expected_days = (max(days) - min(days)).days + 1
    if set(calendar) != {(min(days) + timedelta(days=i), exchange)
                         for i in range(expected_days) for exchange in ("HOSE", "HNX", "UPCoM")}:
        raise ValueError("Incomplete market calendar")
    indicators = ["ma20", "reference_date", "reference_close", "change", "change_pct"]
    if "ma20" in pq.read_schema(root / "ohlcv_daily.parquet").names:
        ordered = sorted(days)
        previous = dict(zip(ordered[1:], ordered))
        history = defaultdict(lambda: deque(maxlen=20))
        expected = {}
        for key in sorted(daily):
            close = daily[key][3]
            series = history[key[:3]]
            series.append(close)
            refday = previous.get(key[3])
            ref = daily.get(key[:3] + (refday,))
            refclose = ref[3] if ref else None
            diff = close - refclose if ref else None
            expected[key] = (sum(series)/20 if len(series)==20 else None, refday, refclose,
                             diff, float(diff*100/refclose) if refclose else None)
        for row in rows(root, "ohlcv_daily", KEY + indicators):
            target = expected[row[:4]]
            if row[4:8] != target[:4] or (row[8] != target[4] and
                    (None in (row[8], target[4]) or not isclose(row[8],target[4],abs_tol=1e-10))):
                raise ValueError(f"Incorrect daily indicator {row[:4]}")
    agg = {}
    count = 0
    for row in rows(root, "ohlcv_intraday", KEY + ["trade_ts"] + fields):
        key = row[:4]
        ts, o, h, l, c, v = row[4:]
        if (not 0 < l <= min(o,c) <= max(o,c) <= h or v < 0 or ts % 60000
                or (ts + 25200000) // 86400000 != (key[3] - date(1970,1,1)).days):
            raise ValueError(f"Invalid bar {row}")
        if key not in agg:
            agg[key] = [o,h,l,c,0,0,ts,ts-1,0 if key[1]=="STOCK" else None]
        a = agg[key]
        if ts <= a[7]:
            raise ValueError(f"Duplicate or unordered minute {key} {ts}")
        a[1], a[2], a[3], a[4], a[5], a[7] = max(h,a[1]), min(l,a[2]), c, a[4]+v, a[5]+1, ts
        if a[8] is not None:
            a[8] += c*v*1000
        count += 1
    if agg.keys() != daily.keys() or count != meta["intraday_rows"]:
        raise ValueError("Intraday coverage mismatch")
    for key, values in agg.items():
        if tuple(values) != daily[key] + metrics[key]:
            raise ValueError(f"Silver/Gold mismatch {key}")
    return {"daily":len(daily), "minutes":count, "through":meta["last_trade_date"]}


def missing_windows(root, until):
    calendar = list(rows(root, "trading_calendar", ["trade_date","data_status"]))
    missing = {day for day,status in calendar if status == "investigate_no_data" and day <= until}
    day = max(d for d,_ in calendar) + timedelta(days=1)
    while day <= until:
        if day.weekday() < 5:
            missing.add(day)
        day += timedelta(days=1)
    return group_days(missing)


def group_days(missing):
    windows = []
    for day in sorted(missing):
        if not windows or (day-windows[-1][1]).days > 1:
            windows.append([day,day])
        windows[-1][1] = day
    return [dict(backfill=True, resolution="1", from_date=str(a), to_date=str(b)) for a,b in windows]


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--plan", action="store_true")
    parser.add_argument("--until", type=date.fromisoformat)
    args = parser.parse_args()
    now = datetime.now(timezone(timedelta(hours=7)))
    until = args.until or (now.date() - timedelta(days=(now.hour,now.minute)<(17,30)))
    print(json.dumps(missing_windows(active(),until) if args.plan else reconcile(active())))
