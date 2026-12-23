"""Plan locally by default. With --run, deploy and wait for each missing window."""
import argparse
from datetime import datetime, timedelta, timezone, date
import json
import re
from pathlib import Path
import subprocess
import time

ROOT = Path(__file__).resolve().parents[1]
DAG = "dnse_market_universe_daily"
IMAGE = "big-data-capstone/stock-spark-iceberg:0.2.0"
COMPOSE = ["docker", "compose"]
EXEC = COMPOSE + ["exec", "-T", "airflow"]
CLI = EXEC + ["airflow", "dags"]


def run(*args, capture=False):
    result = subprocess.run(args, cwd=ROOT, check=True, text=True, encoding="utf8",
                            stdout=subprocess.PIPE if capture else None)
    return result.stdout


def deploy(build=False):
    run("docker", "info", "--format", "{{.ServerVersion}}")
    clusters = json.loads(run("k3d", "cluster", "list", "-o", "json", capture=True))
    cluster = next((c for c in clusters if c["name"] == "stock-k3d"), None)
    if cluster is None:
        raise SystemExit("Missing stock-k3d cluster. Check the existing installation.")
    running = run("docker", "inspect", "-f", "{{.State.Running}}", "k3d-stock-k3d-server-0", capture=True)
    if running.strip() != "true":
        run("k3d", "cluster", "start", "stock-k3d")
    run("kubectl", "--context", "k3d-stock-k3d", "wait", "--for=condition=Ready", "nodes", "--all", "--timeout=180s")
    run("kubectl", "--context", "k3d-stock-k3d", "get", "crd", "sparkapplications.spark.apache.org")
    if build:
        run("docker", "build", "-t", IMAGE, "spark")
        run("k3d", "image", "import", IMAGE, "-c", "stock-k3d")
        run(*COMPOSE, "build", "airflow", "dashboard")
        run(*COMPOSE, "up", "-d", "--no-build", "minio", "airflow", "dashboard")
    else:
        run(*COMPOSE, "up", "-d", "--no-build", "--no-recreate", "minio", "airflow", "dashboard")
    for _ in range(40):
        try:
            run(*EXEC, "python", "-c", "import json,urllib.request; h=json.load(urllib.request.urlopen('http://localhost:8080/health',timeout=4)); assert h['metadatabase']['status']=='healthy' and h['scheduler']['latest_scheduler_heartbeat']",capture=True)
            run(*CLI, "show", DAG, capture=True)
            return
        except subprocess.CalledProcessError:
            time.sleep(8)
    raise SystemExit("Airflow not ready. Check docker compose logs airflow")


def list_runs():
    result = run(*CLI, "list-runs", "-d", DAG, "-o", "json", capture=True)
    # Ignore diagnostics emitted before Airflow CLI JSON by installed providers.
    runs = None
    for start, char in enumerate(result):
        if char == "[":
            try:
                parsed, _ = json.JSONDecoder().raw_decode(result[start:])
            except ValueError:
                continue
            if isinstance(parsed, list) and all(isinstance(row, dict) and "run_id" in row for row in parsed):
                runs = parsed
                break
    if runs is None:
        raise SystemExit("Unable to read Airflow DAG runs. No new run was submitted.")
    return {r["run_id"]: r["state"] for r in runs}


def state(run_id):
    return list_runs().get(run_id)


def pending_windows(windows, registered):
    """Join an existing wider repair when an intervening export narrows a gap."""
    outstanding = []
    for run_id, status in registered.items():
        match = re.fullmatch(r"manual__repair_(\d{4}-\d{2}-\d{2})_(\d{4}-\d{2}-\d{2})", run_id)
        if match and status in {"running", "queued"}:
            outstanding.append(match.groups())
    result = []
    for window in windows:
        start, end = window["from_date"], window["to_date"]
        wider = next(((a,b) for a,b in outstanding if a <= start and b >= end), None)
        if wider:
            window = dict(window, from_date=wider[0], to_date=wider[1])
        if window not in result:
            result.append(window)
    return result


def trigger(conf):
    run_id = "manual__repair_" + conf["from_date"] + "_" + conf["to_date"]
    status = state(run_id)
    if status is None:
        run(*CLI, "trigger", "-r", run_id, "-c", json.dumps(conf), DAG)
    deadline = time.monotonic() + 8 * 3600
    while time.monotonic() < deadline:
        status = state(run_id)
        print(run_id, status, flush=True)
        if status == "success":
            return
        if status == "failed":
            raise SystemExit(f"Inspect {run_id} in Airflow and clear its failed tasks before resuming.")
        time.sleep(45)
    raise SystemExit(f"Timed out waiting for {run_id}. Check Airflow before retrying.")


def main():
    from check_snapshot import active, missing_windows, reconcile
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", action="store_true")
    parser.add_argument("--build", action="store_true", help="Build and deploy images before running")
    parser.add_argument("--until", type=date.fromisoformat)
    args = parser.parse_args()
    now = datetime.now(timezone(timedelta(hours=7)))
    cutoff = now.date() - timedelta(days=int((now.hour,now.minute) < (17,30)))
    until = args.until or cutoff
    if until > cutoff:
        parser.error("Requested date has not reached the scheduled collection time.")
    if args.build and not args.run:
        deploy(build=True)
        return
    if not (active() / "trading_calendar.parquet").exists():
        raise SystemExit("Missing initial snapshot. Deploy with --build and run the main DAG for a first interval.")
    windows = missing_windows(active(), until)
    print(json.dumps(windows, indent=2), flush=True)
    if not args.run:
        return
    deploy(args.build)
    run(*CLI, "unpause", DAG)
    for conf in pending_windows(windows, list_runs()):
        trigger(conf)
    print(reconcile(active()))
    remaining = missing_windows(active(), until)
    if remaining:
        raise SystemExit(f"Still missing or closed sessions, review calendar: {remaining}")


if __name__ == "__main__":
    try:
        main()
    except subprocess.CalledProcessError as exc:
        raise SystemExit(f"Command failed ({exc.returncode}): {exc.cmd[0]}. See output above.") from exc
