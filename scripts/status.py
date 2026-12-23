"""Inspect local Airflow logs and dashboard release without accessing Docker or credentials."""
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import re

from check_snapshot import active, missing_windows

LOGS = Path(__file__).resolve().parents[1] / "logs"
MAIN = LOGS / "dag_id=dnse_market_universe_daily"
REPAIR = LOGS / "dag_id=dnse_repair_windows"


def task_status(folder):
    attempts = list(folder.glob("attempt=*.log"))
    if not attempts:
        return "NO LOG"
    latest = max(attempts, key=lambda p: p.stat().st_mtime_ns)
    text = latest.read_text(encoding="utf8", errors="replace")
    states = re.findall(r"Marking task as ([A-Z_]+)", text)
    if states:
        return states[-1]
    spark = re.findall(r"SparkApplication [^ ]+ state=(\w+)", text)
    if spark:
        return spark[-1]
    total = re.findall(r"Market universe: (\d+) symbols", text)
    if total:
        return f"{text.count('Stored 1 ')}/{total[-1]} stored in current attempt"
    return "STARTED (no final status in log)"


def main():
    root = active()
    data = json.loads((root / "metadata.json").read_text(encoding="utf8"))
    print(f"Dashboard {root.name} | {data['first_trade_date']} to {data['last_trade_date']} | "
          f"{data['gold_rows']:,} daily / {data['intraday_rows']:,} minutes")
    now = datetime.now(timezone(timedelta(hours=7)))
    cutoff = now.date() - timedelta(days=int((now.hour,now.minute) < (17,30)))
    windows = missing_windows(root, cutoff)
    print("Review windows:", ", ".join(f"{w['from_date']}..{w['to_date']}" for w in windows) or "none")
    queued = set()
    for log in REPAIR.glob("run_id=*/task_id=queue_windows/attempt=*.log"):
        queued.update(re.findall(r"(?:Queued |Already registered: )(manual__repair_[0-9_-]+)",
                                 log.read_text(encoding="utf8", errors="replace")))
    runs = sorted(MAIN.glob("run_id=*"), key=lambda p:p.stat().st_mtime_ns, reverse=True)
    for run in runs:
        name = run.name.split("=",1)[1]
        if run != runs[0] and name not in queued:
            continue
        queued.discard(name)
        print(name.replace("\uf03a", ":"))
        for task in sorted(run.glob("task_id=*"),key=lambda p:p.stat().st_mtime_ns):
            stamp = datetime.fromtimestamp(max((p.stat().st_mtime for p in task.glob("attempt=*.log")), default=task.stat().st_mtime)).strftime("%m-%d %H:%M")
            print(f"  {stamp}  {task.name[8:]}  {task_status(task)}")
    for run in sorted(queued):
        print(f"{run}  registered, no task log yet")


if __name__ == "__main__":
    main()
