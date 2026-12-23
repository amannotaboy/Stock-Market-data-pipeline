"""Package validated dashboard data, with optional publication to MinIO."""

import argparse
import hashlib
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZIP_DEFLATED, ZIP_STORED, ZipFile

from botocore.exceptions import ClientError

from analyze_quality import load_dotenv
from export_dashboard_data import FILES as EXPORT_FILES, minio_client
import symbol_coverage
from check_snapshot import active

OUTPUT = active()
FILES = EXPORT_FILES
if not (OUTPUT / symbol_coverage.FILE).exists() and "coverage_counts" not in json.loads(
        (OUTPUT / "metadata.json").read_text(encoding="utf8")):
    FILES = tuple(name for name in EXPORT_FILES if name != symbol_coverage.FILE)


BUNDLE = "dashboard-handoff.zip"


def digest(stream):
    checksum = hashlib.sha256()
    for block in iter(lambda: stream.read(1024 * 1024), b""):
        checksum.update(block)
    return checksum.hexdigest()


def make_bundle(target):
    with ZipFile(target, "w") as bundle:
        for name in FILES:
            bundle.write(OUTPUT / name, f"data/dashboard/{name}", compress_type=ZIP_STORED)
        meta = json.loads((OUTPUT / "metadata.json").read_text(encoding="utf8"))
        bundle.writestr("README.md", (
            f"# Market Atlas · {meta['first_trade_date']} – {meta['last_trade_date']}\n\n"
            f"Gold snapshot `{meta['snapshot_id']}` · {meta['gold_rows']:,} dòng ngày.\n\n"
            "Giải nén vào thư mục riêng và đặt DASHBOARD_DIR tới data/dashboard của bản xuất. "
            "Đọc metadata.json để kiểm tra nguồn, đơn vị và ngày dữ liệu.\n"
        ), compress_type=ZIP_DEFLATED)
    with ZipFile(target) as bundle:
        if bad := bundle.testzip():
            raise ValueError(f"Invalid bundled file: {bad}")


def ensure_bucket(client, bucket):
    try:
        client.head_bucket(Bucket=bucket)
    except ClientError as error:
        if error.response["Error"]["Code"] not in {"404", "NoSuchBucket"}:
            raise
        client.create_bucket(Bucket=bucket)


def publish(client, bucket, paths, metadata):
    with paths[-1].open("rb") as stream:
        bundle_hash = digest(stream)
    prefix = f"releases/{metadata['snapshot_id']}-{bundle_hash[:16]}"
    objects = {}
    for path in paths:
        key = f"{prefix}/{path.name}"
        with path.open("rb") as stream:
            expected = digest(stream)
        client.upload_file(str(path), bucket, key, ExtraArgs={"Metadata": {"sha256": expected}})
        response = client.get_object(Bucket=bucket, Key=key)
        with response["Body"] as stream:
            actual = digest(stream)
        if actual != expected or response["ContentLength"] != path.stat().st_size:
            raise ValueError(f"MinIO verification failed for {key}.")
        objects[path.name] = {"key": key, "sha256": expected, "bytes": path.stat().st_size}

    manifest = {
        "snapshot_id": metadata["snapshot_id"], "last_trade_date": metadata["last_trade_date"],
        "bucket": bucket, "files": objects,
    }
    body = (json.dumps(manifest, indent=2) + "\n").encode("utf-8")
    client.put_object(Bucket=bucket, Key="latest.json", Body=body, ContentType="application/json",
                      CacheControl="no-cache")
    with client.get_object(Bucket=bucket, Key="latest.json")["Body"] as stream:
        if stream.read() != body:
            raise ValueError("The latest MinIO manifest differs from the one just published.")
    return body


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bundle-only", action="store_true", help="Create the local handoff ZIP only.")
    args = parser.parse_args()
    if args.bundle_only:
        with TemporaryDirectory(dir=OUTPUT) as temporary:
            archive = Path(temporary) / BUNDLE
            make_bundle(archive)
            archive.replace(OUTPUT / BUNDLE)
        print(f"Verified local handoff bundle: {OUTPUT / BUNDLE}")
        return

    load_dotenv()
    bucket = os.getenv("DASHBOARD_MINIO_BUCKET", "stock-dashboard")
    if bucket in {"stock-raw", "stock-lakehouse"}:
        raise ValueError("Use a separate MinIO bucket for dashboard releases.")
    metadata = json.loads((OUTPUT / "metadata.json").read_text(encoding="utf-8"))
    client = minio_client()
    ensure_bucket(client, bucket)
    with TemporaryDirectory(dir=OUTPUT) as temporary:
        archive = Path(temporary) / BUNDLE
        make_bundle(archive)
        manifest = publish(client, bucket, [*(OUTPUT / name for name in FILES), archive], metadata)
        archive.replace(OUTPUT / BUNDLE)
        latest = Path(temporary) / "latest.json"
        latest.write_bytes(manifest)
        latest.replace(OUTPUT / "latest.json")
    print(f"Verified {len(FILES) + 1} release objects at s3://{bucket}/ and published latest.json")


if __name__ == "__main__":
    main()
