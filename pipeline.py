"""
Credit Risk data pipeline - Prefect flow.

Run locally:   python pipeline.py
Deployment:    entrypoint  pipeline.py:credit_risk_pipeline   (schedule: every 120s in prefect.yaml)
"""

from __future__ import annotations

import json
import time
from datetime import UTC, datetime
from pathlib import Path

from prefect import flow, get_run_logger
from prefect.runtime import deployment as runtime_deployment
from prefect.runtime import flow_run as runtime_flow_run

from data_prep import OUTPUT_DIR, ingest, normalize, preprocess
from eda import eda


def _utc_iso() -> str:
    return datetime.now(UTC).isoformat()


def _write_summary(summary: dict, output_dir: Path | None = None) -> Path:
    target_dir = output_dir or OUTPUT_DIR
    target_dir.mkdir(parents=True, exist_ok=True)
    path = target_dir / "pipeline_summary.json"
    path.write_text(json.dumps(summary, indent=2, default=str), encoding="utf-8")
    return path


@flow(name="credit-risk-data-pipeline")
def credit_risk_pipeline() -> dict:
    """Run ingestion, preprocessing, normalization, and EDA, then persist a run summary."""
    logger = get_run_logger()
    started_at = _utc_iso()
    t0 = time.perf_counter()
    logger.info("[FLOW] Credit risk pipeline started")

    raw_df = ingest()
    clean_df = preprocess(raw_df)
    scaled_df = normalize(clean_df)

    eda(clean_df)  # Keep bins and chart axes in their original units.

    summary = {
        "status": "success",
        "flow_name": "credit-risk-data-pipeline",
        "flow_run_id": runtime_flow_run.id,
        "flow_run_name": runtime_flow_run.name,
        "deployment_id": runtime_deployment.id,
        "started_at": started_at,
        "finished_at": _utc_iso(),
        "duration_seconds": round(time.perf_counter() - t0, 2),
        "rows_raw": len(raw_df),
        "rows_clean": len(clean_df),
        "duplicates_removed": len(raw_df) - len(clean_df),
        "columns": clean_df.shape[1],
        "missing_after_cleaning": int(clean_df.isna().sum().sum()),
        "scaled_features": scaled_df.select_dtypes("number").shape[1] - 1,  # exclude target
        "artifacts": {
            "clean_csv": "outputs/credit_risk_clean.csv",
            "scaled_csv": "outputs/credit_risk_scaled.csv",
            "eda_report": "outputs/eda/report.html",
            "eda_interpretations": "outputs/eda/interpretations.txt",
        },
    }
    _write_summary(summary)
    logger.info(f"[FLOW] Credit risk pipeline finished: {summary}")
    return summary


if __name__ == "__main__":
    credit_risk_pipeline()
