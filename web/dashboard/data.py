"""Snapshot reads and calculations, independent of Streamlit."""
import json
import os
from pathlib import Path

import pandas as pd

ROOT = Path(os.getenv("DASHBOARD_DIR", Path(__file__).resolve().parents[2] / "data" / "dashboard"))


def active():
    pointer = ROOT / "CURRENT"
    if not pointer.exists():
        return ROOT
    name = pointer.read_text(encoding="utf8").strip()
    if not name.startswith("release-") or Path(name).name != name:
        raise ValueError("Invalid dashboard release")
    return ROOT / name

KEY = ['symbol', 'market_type', 'resolution', 'trade_date']
FILES = ['metadata.json', 'ohlcv_daily.parquet', 'dim_instrument.parquet',
         'ohlcv_daily_metrics.parquet', 'ohlcv_intraday.parquet', 'trading_calendar.parquet']


def fingerprint(root=None):
    root = root or active()
    names = FILES + (['symbol_daily_coverage.parquet'] if (root/'symbol_daily_coverage.parquet').exists() else [])
    return tuple((n, (root/n).stat().st_size, (root/n).stat().st_mtime_ns) for n in names)


def numeric(frame):
    for c in ['open', 'high', 'low', 'close', 'ma20', 'reference_close', 'change', 'change_pct', 'estimated_traded_value_vnd']:
        if c in frame:
            frame[c] = pd.to_numeric(frame[c], errors='raise').astype(float)
    return frame


def load_snapshot(root=None):
    root = root or active()
    meta = json.loads((root/'metadata.json').read_text(encoding='utf-8-sig'))
    daily = numeric(pd.read_parquet(root/'ohlcv_daily.parquet'))
    dim = pd.read_parquet(root/'dim_instrument.parquet')
    metrics = numeric(pd.read_parquet(root/'ohlcv_daily_metrics.parquet'))
    calendar = pd.read_parquet(root/'trading_calendar.parquet')
    if daily.duplicated(KEY).any() or metrics.duplicated(KEY).any() or dim.symbol.duplicated().any():
        raise ValueError('Snapshot có khóa trùng; cần xuất lại dữ liệu.')
    if (len(daily) != meta['gold_rows'] or str(daily.trade_date.min()) != meta['first_trade_date']
            or str(daily.trade_date.max()) != meta['last_trade_date']
            or daily.trade_date.nunique() != meta['trade_dates']):
        raise ValueError('Dữ liệu và metadata không cùng snapshot.')
    if not daily.resolution.eq('1').all() or not daily.market_type.isin(['STOCK', 'INDEX']).all():
        raise ValueError('Snapshot có loại dữ liệu hoặc resolution không hỗ trợ.')
    if len(metrics) != len(daily) or not pd.MultiIndex.from_frame(daily[KEY]).isin(pd.MultiIndex.from_frame(metrics[KEY])).all():
        raise ValueError("Daily/metrics key mismatch")
    daily = daily.merge(metrics, on=KEY, how='left', validate='one_to_one')
    # Only stock instruments join the catalog; index identity remains separate.
    dim['market_type'] = 'STOCK'
    daily = daily.merge(dim, on=['symbol', 'market_type'], how='left', validate='many_to_one')
    daily['exchange_name'] = daily.exchange_name.fillna('Chưa có sàn')
    daily['sector_name'] = daily.sector_name.fillna('Chưa có ngành')
    daily = daily.sort_values(['market_type', 'symbol', 'trade_date'])
    indicators = {'ma20', 'reference_date', 'reference_close', 'change', 'change_pct'}
    if indicators.issubset(daily.columns):
        return meta, daily, dim, calendar
    if indicators.intersection(daily.columns):
        raise ValueError("Incomplete Gold indicators")
    # Compatibility with the original six-file handoff.
    daily['ma20'] = daily.groupby(['market_type', 'symbol']).close.transform(lambda s: s.rolling(20).mean())
    # A shared observed session, not each stock's previous available row.
    days = sorted(daily.trade_date.unique())
    previous = dict(zip(days[1:], days[:-1]))
    daily['reference_date'] = daily.trade_date.map(previous)
    ref = daily[['symbol', 'market_type', 'trade_date', 'close']].rename(
        columns={'trade_date': 'reference_date', 'close': 'reference_close'})
    daily = daily.merge(ref, on=['symbol', 'market_type', 'reference_date'], how='left', validate='many_to_one')
    daily['change'] = daily.close - daily.reference_close
    daily['change_pct'] = 100 * (daily.close / daily.reference_close.where(daily.reference_close.gt(0)) - 1)
    return meta, daily, dim, calendar


def compare(daily, symbols, start, end):
    frame = daily[daily.symbol.isin(symbols) & daily.trade_date.between(start, end)]
    prices = frame.pivot(index='trade_date', columns='symbol', values='close').reindex(columns=symbols)
    common = prices.dropna().loc[lambda x: x.gt(0).all(axis=1)]
    if common.empty:
        return None, pd.DataFrame()
    base = common.index[0]
    # Reindex against all observed sessions to preserve missing-data gaps.
    dates = sorted(daily.loc[daily.trade_date.between(base, end), 'trade_date'].unique())
    return base, (prices.reindex(dates).divide(prices.loc[base]) - 1) * 100


def intraday(symbol, market_type, day, root=None):
    root = root or active()
    frame = numeric(pd.read_parquet(root/'ohlcv_intraday.parquet', filters=[
        ('symbol', '=', symbol), ('market_type', '=', market_type), ('trade_date', '=', day)]))
    frame['local_time'] = pd.to_datetime(frame.trade_ts, utc=True).dt.tz_convert('Asia/Ho_Chi_Minh')
    return frame.sort_values('trade_ts')
