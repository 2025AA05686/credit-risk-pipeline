# AIMLCZG549 Assignment I — Report Outline (Template)

> Copy this outline into `<groupid>.docx` / `<groupid>.pdf` and fill in your actual group details, real Prefect Cloud captures, and demo video link before submission.

- **Group ID:** `<Enter Group ID>`
- **Repository:** `https://github.com/2025AA05686/credit-risk-pipeline`
- **Demo Video Link:** `<Enter Google Drive URL after recording>`

## 1. Group Member Contributions

| # | Student Name | BITS ID | Contributions |
|---|---|---|---|
| 1 | `<Member 1>` | `<BITS ID>` | `<Actual tasks completed>` |
| 2 | `<Member 2>` | `<BITS ID>` | `<Actual tasks completed>` |
| 3 | `<Member 3>` | `<BITS ID>` | `<Actual tasks completed>` |
| 4 | `<Member 4>` | `<BITS ID>` | `<Actual tasks completed>` |

## 2. Pipeline Summary (Sub-Objective 1: 10 Marks)
- **Business problem:** Predict loan applicant default (`loan_status = 1`) for risk-based lending decisions.
- **Dataset:** `data/credit_risk_dataset.csv` (32,581 rows × 12 columns; 21.82% default rate).
- **Pre-processing:** 165 duplicate rows removed -> 32,416 clean rows; impossible `person_age` (5 rows) and `person_emp_length` (2 rows) replaced and median-imputed (0 missing cells remaining); ordered `loan_grade` A–G; Min-Max normalization of 7 numeric features.
- **EDA:** 8 charts + correlation, binned default rates, feature encoding, and descriptive RandomForest importance (`loan_percent_income` 0.2520, `loan_grade` 0.1474, `person_income` 0.1403) in `outputs/eda/report.html`.
- **DataOps:** `prefect.yaml` schedules `credit-risk-data-pipeline/credit-risk-every-2-min` every 120 seconds with `concurrency_limit: 1` (`ENQUEUE`).
- **Evidence slots:**
  - Local preprocessing report: `outputs/preprocessing_evidence.html`
  - Local EDA report: `outputs/eda/report.html`
  - Local Prefect deployment capture: `docs/screenshots/prefect_deployment_local.png` *(Local Mode)*
  - **Prefect Cloud deployment, 2 scheduled runs, logs & artifacts:** `[Insert real Prefect Cloud screenshots]`

## 3. API Access Summary (Sub-Objective 2: 5 Marks)
- **Built-in Prefect API integration:** `prefect_api.py` (`PrefectClient`) + `api.py` (`GET /api/v1/application-details`) retrieving `flow`, `deployment` (120s schedule, concurrency limit 1), `latest_flow_run`, `work_pool` / `workers`, and `next_scheduled_run`.
- **Additional endpoints:** `GET /api/v1/health`, `GET /api/v1/pipeline/latest`, `GET /api/v1/eda/summary`.
- **Verified tests:** `python -m unittest discover -s tests -v` (`14` passing tests covering data prep, EDA, end-to-end flow, FastAPI `200`/`404`/`503`, and `PrefectApiAdapter`).
- **Evidence slots:**
  - Local Swagger UI: `docs/screenshots/swagger_ui_local.png`
  - Local `/api/v1/application-details` (`200 OK`): `docs/screenshots/api_application_details_local.png`
  - Local Prefect unavailable (`503`): `docs/screenshots/api_error_503_local.png`
  - **Prefect Cloud `/api/v1/application-details` (`"is_cloud": true`):** `[Insert real Cloud API capture]`
