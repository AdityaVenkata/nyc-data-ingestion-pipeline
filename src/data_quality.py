"""Data-quality checks run against the silver table. Pure functions return a report;
`gate` raises when a critical check fails so a bad batch never reaches gold."""
from __future__ import annotations

from dataclasses import dataclass, field

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from .utils import get_logger, get_spark, load_config

log = get_logger("dq")


@dataclass
class CheckResult:
    name: str
    passed: bool
    detail: str
    critical: bool = True


@dataclass
class QualityReport:
    results: list = field(default_factory=list)

    @property
    def passed(self) -> bool:
        return all(r.passed for r in self.results)

    @property
    def critical_failures(self) -> list:
        return [r for r in self.results if not r.passed and r.critical]


def run_checks(silver: DataFrame, cfg: dict) -> QualityReport:
    key = cfg["keys"]["primary_key"]
    dq = cfg["data_quality"]
    report = QualityReport()

    total = silver.count()
    report.results.append(CheckResult("row_count_positive", total > 0, f"rows={total}"))

    null_keys = silver.filter(F.col(key).isNull() | (F.col(key) == "")).count()
    report.results.append(
        CheckResult("no_null_keys", null_keys == 0, f"null_keys={null_keys}", dq["fail_on_null_keys"])
    )

    distinct_keys = silver.select(key).distinct().count()
    dupes = total - distinct_keys
    report.results.append(
        CheckResult("keys_unique", dupes == 0, f"duplicate_keys={dupes}", dq["fail_on_duplicate_keys"])
    )

    max_ts = silver.agg(F.max("created_date").alias("m")).collect()[0]["m"]
    if max_ts is not None:
        age_days = (F.current_timestamp().cast("long") - F.lit(max_ts).cast("long"))
        age = silver.select(age_days.alias("a")).limit(1).collect()[0]["a"] / 86400.0
        fresh = age <= dq["freshness_max_age_days"]
        report.results.append(
            CheckResult("freshness", fresh, f"newest_record_age_days={age:.1f}", critical=False)
        )
    return report


def gate(report: QualityReport) -> None:
    for r in report.results:
        log.info("DQ %-22s %s | %s", r.name, "PASS" if r.passed else "FAIL", r.detail)
    if report.critical_failures:
        names = ", ".join(r.name for r in report.critical_failures)
        raise RuntimeError(f"Data-quality gate failed on critical checks: {names}")


def run(config_path: str = "config/pipeline_config.yaml") -> QualityReport:
    cfg = load_config(config_path)
    spark = get_spark("nyc311-dq")
    silver = spark.read.format("delta").load(cfg["lakehouse"]["silver_path"])
    report = run_checks(silver, cfg)
    gate(report)
    return report


if __name__ == "__main__":
    run()
