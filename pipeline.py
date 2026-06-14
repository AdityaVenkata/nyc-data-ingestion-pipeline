"""Orchestrator: runs bronze -> silver -> data-quality gate -> gold in sequence.

Usage:
    python pipeline.py --source api       # live pull from NYC Open Data
    python pipeline.py --source sample     # offline demo on bundled sample data
"""
from __future__ import annotations

import argparse

from src import aggregate, data_quality, ingest, transform
from src.utils import get_logger

log = get_logger("pipeline")


def main(source: str, config_path: str) -> None:
    log.info("=== STAGE 1/4: BRONZE ingest (%s) ===", source)
    ingest.run(source=source, config_path=config_path)

    log.info("=== STAGE 2/4: SILVER transform + MERGE ===")
    transform.run(config_path=config_path)

    log.info("=== STAGE 3/4: DATA QUALITY gate ===")
    data_quality.run(config_path=config_path)

    log.info("=== STAGE 4/4: GOLD aggregates ===")
    aggregate.run(config_path=config_path)

    log.info("Pipeline finished successfully.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", choices=["api", "sample"], default="api")
    parser.add_argument("--config", default="config/pipeline_config.yaml")
    args = parser.parse_args()
    main(args.source, args.config)
