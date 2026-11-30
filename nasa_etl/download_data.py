#!/usr/bin/env python3
"""Download and verify ONLY the official raw NASA traces, then decompress them."""
import argparse
import gzip
import hashlib
import json
from pathlib import Path
import shutil
import urllib.request

from .paths import ROOT
TRACES = {
    "Jul95": {"gzip_sha256": "199109ed0f273e095da6ccd5fc9dc4cd8bb58daa06d62135e62090fea9d27488",
              "raw_sha256": "96551161b5bdcaacbc3c17fa108191c478fb35dfe87895c16e34a8f6552bf29a",
              "records": 1891715, "raw_bytes": 205242368},
    "Aug95": {"gzip_sha256": "14995aed0ba4558ab832613ebea9a3ef2d87cb4297fc67f5694e0032bbb6b788",
              "raw_sha256": "c656a5665fcf9c8442bc9e09762de1411f1b97e7bbee65803c6738cdde4cf302",
              "records": 1569898, "raw_bytes": 167813770},
}


def sha256(path):
    h = hashlib.sha256()
    with Path(path).open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def download(data_dir, check_only=False):
    data_dir.mkdir(parents=True, exist_ok=True)
    manifest = {}
    for month, expected in TRACES.items():
        raw = data_dir / f"NASA_access_log_{month}"
        archive = raw.with_suffix(".gz")
        url = f"https://ita.ee.lbl.gov/traces/{archive.name}"
        if not check_only:
            if not archive.is_file() or sha256(archive) != expected["gzip_sha256"]:
                part = archive.with_suffix(".gz.part")
                print(f"Downloading {url}", flush=True)
                with urllib.request.urlopen(url, timeout=90) as src, part.open("wb") as dst:
                    shutil.copyfileobj(src, dst)
                if sha256(part) != expected["gzip_sha256"]:
                    raise ValueError(f"Checksum mismatch for {part}; refusing to use this download")
                part.replace(archive)
            if not raw.is_file() or sha256(raw) != expected["raw_sha256"]:
                part = raw.with_suffix(".part")
                with gzip.open(archive, "rb") as src, part.open("wb") as dst:
                    shutil.copyfileobj(src, dst)
                if sha256(part) != expected["raw_sha256"]:
                    raise ValueError(f"Decompressed checksum mismatch: {part}")
                part.replace(raw)
        if not raw.is_file() or sha256(raw) != expected["raw_sha256"]:
            raise ValueError(f"Missing or altered official raw trace: {raw}. Run python -m nasa_etl.download_data")
        if archive.exists() and sha256(archive) != expected["gzip_sha256"]:
            raise ValueError(f"Archive checksum mismatch: {archive}")
        manifest[raw.name] = {"url": url, **expected}
        print(f"Verified {raw.name}: {expected['records']:,} raw records, {expected['raw_bytes']:,} bytes", flush=True)
    (data_dir / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    return manifest


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=ROOT / "data/raw")
    parser.add_argument("--check", action="store_true", help="verify existing data without downloading")
    args = parser.parse_args()
    download(args.data_dir.resolve(), args.check)
