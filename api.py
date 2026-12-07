"""FastAPI service exposing pipeline outputs and Prefect built-in application details."""

from __future__ import annotations

import json
import os
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated, Any, Literal

import pandas as pd
from fastapi import APIRouter, Depends, FastAPI, HTTPException, status
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict

from prefect_api import PrefectApiAdapter, PrefectDetailsProvider, PrefectUnavailableError

APP_VERSION = "1.0.0"
API_PREFIX = "/api/v1"
BASE_DIR = Path(__file__).resolve().parent
DEFAULT_OUTPUT_DIR = BASE_DIR / "outputs"


def _utc_iso() -> str:
    return datetime.now(UTC).isoformat()


def get_output_dir() -> Path:
    """Return the pipeline output directory (overridden in tests)."""
    return Path(os.getenv("CREDIT_RISK_OUTPUT_DIR", str(DEFAULT_OUTPUT_DIR)))


def get_prefect_provider() -> PrefectDetailsProvider:
    """Return the Prefect REST API adapter (overridden in tests)."""
    return PrefectApiAdapter()


class HealthResponse(BaseModel):
    status: Literal["ok"]
    service: str
    version: str
    pipeline_summary_available: bool
    prefect_api_configured: bool
    timestamp: str


class ErrorResponse(BaseModel):
    detail: str


class PrefectUnavailableResponse(BaseModel):
    detail: str
    reason: str
    prefect_api_url: str | None
    checked_at: str
    hint: str


class FlexibleModel(BaseModel):
    model_config = ConfigDict(extra="allow")


class PipelineSummaryResponse(FlexibleModel):
    status: str
    flow_name: str
    rows_raw: int
    rows_clean: int
    columns: int
    missing_after_cleaning: int
    scaled_features: int


class EdaSummaryResponse(BaseModel):
    top_correlations_with_target: dict[str, float]
    feature_importance: list[dict[str, Any]]
    encoding: list[dict[str, Any]]
    interpretations: str


class ApplicationDetailsResponse(FlexibleModel):
    retrieved_at: str
    prefect_api: dict[str, Any]
    flow: dict[str, Any]
    deployment: dict[str, Any]
    latest_flow_run: dict[str, Any]
    work_pool: dict[str, Any]


router = APIRouter(prefix=API_PREFIX)


@router.get("/health", response_model=HealthResponse, tags=["service"])
def health(output_dir: Annotated[Path, Depends(get_output_dir)]) -> HealthResponse:
    """Return service liveness, version, and local pipeline artifact availability."""
    return HealthResponse(
        status="ok",
        service="credit-risk-pipeline-api",
        version=APP_VERSION,
        pipeline_summary_available=(output_dir / "pipeline_summary.json").is_file(),
        prefect_api_configured=bool((os.getenv("PREFECT_API_URL") or "").strip()),
        timestamp=_utc_iso(),
    )


@router.get(
    "/pipeline/latest",
    response_model=PipelineSummaryResponse,
    tags=["pipeline"],
    responses={404: {"model": ErrorResponse, "description": "Pipeline has not run yet"}},
)
def pipeline_latest(output_dir: Annotated[Path, Depends(get_output_dir)]) -> dict[str, Any]:
    """Return the latest persisted summary from ``outputs/pipeline_summary.json``."""
    summary_path = output_dir / "pipeline_summary.json"
    if not summary_path.is_file():
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="No pipeline run summary found. Run `python pipeline.py` first.",
        )
    return json.loads(summary_path.read_text(encoding="utf-8"))


@router.get(
    "/eda/summary",
    response_model=EdaSummaryResponse,
    tags=["eda"],
    responses={404: {"model": ErrorResponse, "description": "EDA outputs not generated yet"}},
)
def eda_summary(output_dir: Annotated[Path, Depends(get_output_dir)]) -> EdaSummaryResponse:
    """Return key EDA outputs (target correlations, RandomForest importance, encoding, notes)."""
    eda_dir = output_dir / "eda"
    required = [
        eda_dir / "correlation.csv",
        eda_dir / "feature_importance.csv",
        eda_dir / "encoding.csv",
        eda_dir / "interpretations.txt",
    ]
    if not all(p.is_file() for p in required):
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="EDA summary files not found. Run `python pipeline.py` first.",
        )
    corr_df = pd.read_csv(eda_dir / "correlation.csv").set_index("feature")
    target_corr = (
        corr_df["loan_status"]
        .drop(labels=["loan_status"], errors="ignore")
        .sort_values(key=lambda s: s.abs(), ascending=False)
        .round(4)
        .to_dict()
    )
    fi_df = pd.read_csv(eda_dir / "feature_importance.csv").round(4)
    enc_df = pd.read_csv(eda_dir / "encoding.csv")
    notes = (eda_dir / "interpretations.txt").read_text(encoding="utf-8")
    return EdaSummaryResponse(
        top_correlations_with_target={str(k): float(v) for k, v in target_corr.items()},
        feature_importance=fi_df.to_dict(orient="records"),
        encoding=enc_df.to_dict(orient="records"),
        interpretations=notes,
    )


@router.get(
    "/application-details",
    response_model=ApplicationDetailsResponse,
    tags=["prefect"],
    responses={503: {"model": PrefectUnavailableResponse, "description": "Prefect unavailable"}},
)
async def application_details(
    provider: Annotated[PrefectDetailsProvider, Depends(get_prefect_provider)],
) -> Any:
    """Retrieve live flow, deployment/schedule, flow-run, and work-pool details via Prefect API."""
    try:
        return await provider.get_application_details()
    except PrefectUnavailableError as exc:
        body = PrefectUnavailableResponse(
            detail=str(exc),
            reason=exc.reason,
            prefect_api_url=exc.api_url,
            checked_at=_utc_iso(),
            hint=(
                "Start a local Prefect server (`prefect server start`) and deploy `prefect.yaml` "
                "(`prefect --no-prompt deploy --all`), or set PREFECT_API_URL and PREFECT_API_KEY "
                "for Prefect Cloud."
            ),
        )
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE, content=body.model_dump()
        )


def create_app() -> FastAPI:
    """FastAPI application factory."""
    app = FastAPI(
        title="Credit Risk DataOps API",
        version=APP_VERSION,
        description=(
            "API access layer for the Credit Risk DataOps pipeline: exposes pipeline/EDA summaries "
            "and retrieves live flow, deployment, flow-run, and work-pool details from Prefect's "
            "built-in REST API."
        ),
    )
    app.include_router(router)

    @app.get("/", include_in_schema=False)
    def root() -> dict[str, str]:
        return {"service": "credit-risk-pipeline-api", "docs": "/docs", "api": API_PREFIX}

    return app


app = create_app()
