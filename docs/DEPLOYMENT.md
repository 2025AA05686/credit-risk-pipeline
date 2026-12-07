# Deployment Guide (Local Prefect Server & Prefect Cloud)

The pipeline deployment is defined in [`prefect.yaml`](../prefect.yaml) with:
- **Flow:** `credit-risk-data-pipeline` (`pipeline.py:credit_risk_pipeline`)
- **Deployment:** `credit-risk-every-2-min`
- **Schedule:** `120` seconds (`IntervalSchedule`, UTC, active)
- **Concurrency limit:** `1` (`collision_strategy: ENQUEUE`, preventing overlapping runs if a worker reconnects after downtime)

---

## Option A: Local Prefect Server Mode (No Cloud Account Required)

Run in separate terminals from the repository root with `.venv` activated:

```bash
# Terminal 1: start local Prefect server & UI (http://127.0.0.1:4200)
prefect server start --host 127.0.0.1 --port 4200

# Terminal 2: point CLI at the local server, create work pool, deploy, and start worker
export PREFECT_API_URL=http://127.0.0.1:4200/api
prefect work-pool create --type process credit-risk-process-pool --overwrite
prefect --no-prompt deploy --all
prefect worker start --pool credit-risk-process-pool

# Terminal 3: start FastAPI service (http://127.0.0.1:8000/docs)
export PREFECT_API_URL=http://127.0.0.1:4200/api
uvicorn api:app --host 127.0.0.1 --port 8000
```

To trigger a run immediately without waiting 120 seconds:
```bash
PREFECT_API_URL=http://127.0.0.1:4200/api prefect deployment run 'credit-risk-data-pipeline/credit-risk-every-2-min' --watch
```

To pause the schedule after testing:
```bash
PREFECT_API_URL=http://127.0.0.1:4200/api prefect deployment schedule ls credit-risk-data-pipeline/credit-risk-every-2-min
PREFECT_API_URL=http://127.0.0.1:4200/api prefect deployment schedule pause credit-risk-data-pipeline/credit-risk-every-2-min <SCHEDULE_ID>
```

---

## Option B: Prefect Cloud Mode (User-Provided Credentials)

Never commit Prefect Cloud API keys or `.env` files to Git.

1. Log in to Prefect Cloud (or set `PREFECT_API_URL` and `PREFECT_API_KEY` in a gitignored `.env`):
   ```bash
   prefect cloud login
   ```
2. Create the process work pool and deploy `prefect.yaml`:
   ```bash
   prefect work-pool create --type process credit-risk-process-pool --overwrite
   prefect --no-prompt deploy --all
   prefect deployment ls
   ```
3. Start the worker:
   ```bash
   prefect worker start --pool credit-risk-process-pool
   ```
4. Open [https://app.prefect.cloud](https://app.prefect.cloud) -> **Deployments** -> `credit-risk-every-2-min` and verify:
   - Active `120s` interval schedule & concurrency limit `1` (`ENQUEUE`)
   - Two consecutive scheduled flow runs completing ~2 minutes apart
   - Task run logs (`[INGEST]`, `[PREPROCESS]`, `[NORMALIZE]`, `[EDA]`) and Prefect artifacts (`data-types`, `summary-statistics-*`, `missing-value-imputation`, `normalization`, `preprocessing-summary`, `eda-*`)
5. Start FastAPI with the same Prefect Cloud environment variables (`PREFECT_API_URL`, `PREFECT_API_KEY`) and verify `GET /api/v1/application-details` returns `HTTP 200` with `"is_cloud": true`.
6. After capturing Cloud screenshots and recording the demo video, pause the schedule and stop the worker (`Ctrl+C`) to avoid unnecessary runs:
   ```bash
   prefect deployment schedule ls credit-risk-data-pipeline/credit-risk-every-2-min
   prefect deployment schedule pause credit-risk-data-pipeline/credit-risk-every-2-min <SCHEDULE_ID>
   ```
