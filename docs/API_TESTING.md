# API Testing & Documentation

This document records reproducible HTTP API tests for **Sub-Objective 2 (API Access)** using `curl` and FastAPI's OpenAPI Swagger UI (`http://127.0.0.1:8000/docs`).

Start the FastAPI service:
```bash
uvicorn api:app --host 127.0.0.1 --port 8000
```

> **Evidence Note:** All JSON outputs and PNG screenshots below were captured from a **local** FastAPI instance and a **local** Prefect server (`http://127.0.0.1:4205/api`). They are local verification evidence, not Prefect Cloud captures.

---

## 1. Service Health — `GET /api/v1/health` (`200 OK`)

```bash
curl -i http://127.0.0.1:8000/api/v1/health
```

**Observed response (`HTTP 200`, local runtime):**
```json
{
  "status": "ok",
  "service": "credit-risk-pipeline-api",
  "version": "1.0.0",
  "pipeline_summary_available": true,
  "prefect_api_configured": true,
  "timestamp": "2026-12-07T17:00:15.701222+00:00"
}
```

---

## 2. Built-in Prefect Application Details — `GET /api/v1/application-details` (`200 OK`)

Requires `PREFECT_API_URL` (and `PREFECT_API_KEY` for Prefect Cloud) plus the deployed flow (`prefect --no-prompt deploy --all`).

```bash
curl -i http://127.0.0.1:8000/api/v1/application-details
```

**Observed response (`HTTP 200`, local Prefect server):**
```json
{
  "retrieved_at": "2026-12-07T17:00:16.219804+00:00",
  "prefect_api": {
    "url": "http://127.0.0.1:4205/api",
    "is_cloud": false
  },
  "flow": {
    "source": "PrefectClient.read_flow -> GET /flows/{id}",
    "id": "b556645d-c7fa-4a1a-8b39-c2380b43b78b",
    "name": "credit-risk-data-pipeline",
    "created": "2026-12-07T16:59:55.758100+00:00",
    "tags": []
  },
  "deployment": {
    "source": "PrefectClient.read_deployment_by_name -> GET /deployments/name/{flow_name}/{deployment_name}",
    "id": "3391ec01-9790-48ff-a86c-9d58c089da4d",
    "name": "credit-risk-every-2-min",
    "entrypoint": "pipeline.py:credit_risk_pipeline",
    "paused": false,
    "status": "READY",
    "concurrency_limit": 1,
    "work_pool_name": "credit-risk-process-pool",
    "work_queue_name": "default",
    "schedules": [
      {
        "id": "b42d9618-ea1f-42c5-b2bf-a3d5cf859fd6",
        "active": true,
        "type": "IntervalSchedule",
        "interval_seconds": 120.0,
        "cron": null,
        "timezone": "UTC"
      }
    ]
  },
  "latest_flow_run": {
    "source": "PrefectClient.read_flow_runs -> POST /flow_runs/filter",
    "id": "477b4c83-da6d-49a8-992c-a67029c793ed",
    "name": "pompous-piculet",
    "state_type": "COMPLETED",
    "state_name": "Completed",
    "start_time": "2026-12-07T17:00:09.239355+00:00",
    "end_time": "2026-12-07T17:00:11.506455+00:00",
    "total_run_time_seconds": 2.2671
  },
  "work_pool": {
    "source": "PrefectClient.read_work_pool -> GET /work_pools/{name}; read_workers_for_work_pool -> POST /work_pools/{name}/workers/filter",
    "id": "5baab182-9f80-4563-b610-a55e7e12ed72",
    "name": "credit-risk-process-pool",
    "type": "process",
    "status": "READY",
    "is_paused": false,
    "workers": [
      {
        "name": "ProcessWorker 32baa0b8-5149-4d01-87f9-80389cc6cfa7",
        "status": "ONLINE",
        "last_heartbeat_time": "2026-12-07T16:59:56.618451+00:00"
      }
    ]
  },
  "next_scheduled_run": {
    "name": "arrogant-manticore",
    "expected_start_time": "2026-12-07T17:01:55.767323+00:00"
  }
}
```

---

## 3. Latest Pipeline Run Summary — `GET /api/v1/pipeline/latest` (`200 OK` / `404 Not Found`)

```bash
curl -i http://127.0.0.1:8000/api/v1/pipeline/latest
```

**Observed response (`HTTP 200`, after running pipeline):**
```json
{
  "status": "success",
  "flow_name": "credit-risk-data-pipeline",
  "rows_raw": 32581,
  "rows_clean": 32416,
  "columns": 12,
  "missing_after_cleaning": 0,
  "scaled_features": 7,
  "flow_run_id": "477b4c83-da6d-49a8-992c-a67029c793ed",
  "flow_run_name": "pompous-piculet",
  "deployment_id": "3391ec01-9790-48ff-a86c-9d58c089da4d",
  "duration_seconds": 2.24,
  "duplicates_removed": 165,
  "artifacts": {
    "clean_csv": "outputs/credit_risk_clean.csv",
    "scaled_csv": "outputs/credit_risk_scaled.csv",
    "eda_report": "outputs/eda/report.html",
    "eda_interpretations": "outputs/eda/interpretations.txt"
  }
}
```
Before `pipeline.py` has run (verified in `tests/test_api.py`), this endpoint returns **`HTTP 404`**:
```json
{
  "detail": "No pipeline run summary found. Run `python pipeline.py` first."
}
```

---

## 4. EDA Summary — `GET /api/v1/eda/summary` (`200 OK` / `404 Not Found`)

```bash
curl -s http://127.0.0.1:8000/api/v1/eda/summary
```

**Observed response (`HTTP 200`, trimmed):**
```json
{
  "top_correlations_with_target": {
    "loan_percent_income": 0.3797,
    "loan_int_rate": 0.3201,
    "person_income": -0.145,
    "loan_amnt": 0.1057,
    "person_emp_length": -0.086,
    "person_age": -0.0218,
    "cb_person_cred_hist_length": -0.0165
  },
  "feature_importance": [
    {"feature": "loan_percent_income", "importance": 0.252},
    {"feature": "loan_grade", "importance": 0.1474},
    {"feature": "person_income", "importance": 0.1403}
  ]
}
```

---

## 5. Prefect Unavailable Diagnostic — `GET /api/v1/application-details` (`503 Service Unavailable`)

When the Prefect server is stopped or `PREFECT_API_URL` is unset, the API returns a transparent `503` diagnostic instead of fabricated data:

**Observed response (`HTTP 503`, local Prefect server stopped):**
```json
{
  "detail": "Prefect API health check failed: ConnectError",
  "reason": "unreachable",
  "prefect_api_url": "http://127.0.0.1:4205/api",
  "checked_at": "2026-12-07T17:00:24.842801+00:00",
  "hint": "Start a local Prefect server (`prefect server start`) and deploy `prefect.yaml` (`prefect --no-prompt deploy --all`), or set PREFECT_API_URL and PREFECT_API_KEY for Prefect Cloud."
}
```

---

## 6. Local Verification Screenshots

| Screenshot | Runtime Mode | Description |
|---|---|---|
| [prefect_deployment_local.png](screenshots/prefect_deployment_local.png) | **Local Prefect Server** | `credit-risk-every-2-min` deployment with 120s interval & completed flow run |
| [swagger_ui_local.png](screenshots/swagger_ui_local.png) | **Local FastAPI** (`/docs`) | OpenAPI documentation showing `/api/v1` endpoints |
| [api_application_details_local.png](screenshots/api_application_details_local.png) | **Local FastAPI + Local Prefect** | `200 OK` response from `GET /api/v1/application-details` |
| [api_error_503_local.png](screenshots/api_error_503_local.png) | **Local FastAPI (Prefect stopped)** | `503 Service Unavailable` diagnostic response |
