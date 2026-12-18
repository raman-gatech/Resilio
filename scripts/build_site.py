#!/usr/bin/env python3
"""Assemble the static GitHub Pages showcase for Resilio."""

from __future__ import annotations

import argparse
import shutil
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SITE_DIR = ROOT / "site"
BENCH_RESULTS = ROOT / "benchmarks" / "results"

SVG_ASSETS = [
    ("final-20260823-throughput.svg", "throughput.svg"),
    ("final-20260823-latency.svg", "latency.svg"),
    ("final-20260823-queue-depth.svg", "queue-depth.svg"),
    ("final-20260823-recovery.svg", "recovery.svg"),
]


def build_site(output_dir: Path) -> None:
    if output_dir.exists():
        shutil.rmtree(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    for src in SITE_DIR.iterdir():
        dst = output_dir / src.name
        if src.is_dir():
            shutil.copytree(src, dst)
        else:
            shutil.copy2(src, dst)

    assets_dir = output_dir / "assets"
    assets_dir.mkdir(parents=True, exist_ok=True)
    for src_name, dst_name in SVG_ASSETS:
        src_path = BENCH_RESULTS / src_name
        if not src_path.exists():
            raise FileNotFoundError(f"Missing benchmark chart: {src_path}")
        shutil.copy2(src_path, assets_dir / dst_name)

    print(f"Built Resilio static site in {output_dir}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Build Resilio GitHub Pages site")
    parser.add_argument("--output-dir", type=Path, default=ROOT / "dist-site")
    args = parser.parse_args()
    build_site(args.output_dir.resolve())


if __name__ == "__main__":
    main()
