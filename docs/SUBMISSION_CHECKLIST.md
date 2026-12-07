# AIMLCZG549 Assignment I — Submission Checklist & Rubric Mapping

This checklist maps the AIMLCZG549 Assignment I requirements to the files, reproducible commands, and verification evidence in this repository.

## Sub-Objective 1: Design and Development of a Data Pipeline (10 Marks)

| Rubric Item | Implementation | Reproducible Command & Expected Output | Status / Evidence |
|---|---|---|---|
| **1.1 Business Understanding** — Identify a data science business problem | `README.md`, `data_prep.py`, `scripts/preprocessing_evidence.py` | Predict borrower loan default (`loan_status = 1`) at application time to support risk-based approval and pricing. | Complete in repo & `outputs/preprocessing_evidence.html` |
| **1.2 Data Ingestion** — Public dataset with sufficient records, schema validation | `data/credit_risk_dataset.csv` (32,581 rows × 12 cols, Kaggle Credit Risk Dataset); `data_prep.py:ingest()` | `python pipeline.py` -> logs `Loaded 32,581 rows x 12 columns`, checks all 12 expected columns, logs default rate (`21.82%`). Supports `DATA_SOURCE` env var. | Complete & verified |
| **1.3 Data Pre-processing** — Summary stats, missing values, numeric imputation, dtypes, normalization | `data_prep.py:preprocess()` & `normalize()`, `scripts/preprocessing_evidence.py` | `python pipeline.py` -> converts categorical dtypes (ordered `loan_grade` A–G), removes `165` duplicates (`32,416` clean rows), flags impossible ages/emp lengths, median-imputes numeric gaps (`0` missing cells remaining), Min-Max scales 7 numeric features, publishes 6 Prefect artifacts, saves CSVs + `outputs/preprocessing_evidence.html`. | Complete & verified (`tests/test_data_prep.py`) |
| **1.4 Exploratory Data Analysis (EDA)** — Correlations, binning, encoding, feature importance, univariate/bivariate charts | `eda.py:eda()` | `python pipeline.py` -> writes 8 PNG charts, correlation/binning/encoding/RandomForest importance CSVs, `interpretations.txt`, `outputs/eda/report.html`, and `eda-*` Prefect artifacts. | Complete & verified (`tests/test_eda.py`) |
| **1.5 DataOps** — Automate 1.3 & 1.4 in a pipeline, schedule every 2 minutes, log & display on Cloud dashboard | `pipeline.py`, `prefect.yaml`, `docs/DEPLOYMENT.md` | `prefect work-pool create --type process credit-risk-process-pool --overwrite && prefect --no-prompt deploy --all` -> registers `credit-risk-data-pipeline/credit-risk-every-2-min` with `interval: 120`s and `concurrency_limit: 1` (`ENQUEUE`). Writes `outputs/pipeline_summary.json`. | Local server & deployment verified (`docs/screenshots/prefect_deployment_local.png`). **Manual action:** run against **Prefect Cloud** and capture Cloud UI screenshots. |

## Sub-Objective 2: API Access (5 Marks)

| Rubric Item | Implementation | Reproducible Command & Expected Output | Status / Evidence |
|---|---|---|---|
| **3.1 Retrieve Key Application Details** — Use built-in APIs to access flow/deployment details | `prefect_api.py` (`PrefectApiAdapter` using `prefect.client.orchestration.PrefectClient`) | Calls `GET /flows/{id}`, `GET /deployments/name/{flow}/{dep}`, `POST /flow_runs/filter`, `GET /work_pools/{name}`, `POST /work_pools/{name}/workers/filter`. | Complete & verified (`tests/test_api.py`) |
| **3.2 Display Application Details** — Present at least 4 retrieved details | `api.py` (`GET /api/v1/application-details`) & `python prefect_api.py` | Returns `200 OK` with `flow`, `deployment` (including 120s schedule & `concurrency_limit: 1`), `latest_flow_run`, `work_pool` + `workers`, `next_scheduled_run`, and `recent_flow_runs` (or transparent `503` when Prefect is unreachable). | Local Prefect verification complete (`docs/screenshots/api_application_details_local.png`). **Manual action:** capture `"is_cloud": true` response after Prefect Cloud deployment. |
| **3.3 API Testing and Documentation** — Client tests, requests/responses, status codes, screenshots | `docs/API_TESTING.md`, FastAPI Swagger UI (`/docs`), `tests/test_api.py` | `python -m unittest discover -s tests -v` (`14` tests passing); live `curl` verification for `200`, `404`, and `503` documented in `docs/API_TESTING.md`. | Local captures complete (`swagger_ui_local.png`, `api_application_details_local.png`, `api_error_503_local.png`). |

## Submission Deliverables (Group Manual Actions)

- [ ] **Prefect Cloud Evidence:** Deploy `prefect.yaml` to Prefect Cloud (`docs/DEPLOYMENT.md`), verify two consecutive 120s scheduled runs + task logs/artifacts, and capture Cloud screenshots.
- [ ] **Cloud API Evidence:** Capture `GET /api/v1/application-details` returning `200 OK` with `"is_cloud": true`.
- [ ] **Group Report (`<groupid>.docx` / `<groupid>.pdf`):** Fill in actual group member names, IDs, contributions, Cloud screenshots, and video link using `docs/REPORT_TEMPLATE.md`.
- [ ] **Demo Video:** Record end-to-end walkthrough and upload to the shared Google Drive.
