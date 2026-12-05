# Credit Risk Data Pipeline

AIMLCZG549 API-driven Cloud Native Solutions, Assignment I

Repository: https://github.com/2025AA05686/credit-risk-pipeline

## Business problem

Lenders lose money when borrowers default. This project builds a data pipeline that prepares loan-application data so a model can predict, at application time, whether an applicant will default (`loan_status = 1`). That helps the bank approve, decline or price loans by risk.

## Dataset

- **Source:** Credit Risk Dataset, Kaggle: https://www.kaggle.com/datasets/laotse/credit-risk-dataset (also on OpenML, ID 43454, CC0 licence)
- **Size:** 32,581 rows x 12 columns, file `data/credit_risk_dataset.csv` (1.8 MB)
- **Target:** `loan_status` (0 = no default, 1 = default), default rate 21.8%

## Project structure

```
data/credit_risk_dataset.csv   raw dataset
data_prep.py                   Member 1: ingest(), preprocess(), normalize()   (Tasks 1.2, 1.3)
eda.py                         Member 2: eda()                                  (Task 1.4)
pipeline.py                    Prefect flow that runs all tasks                 (Task 1.5)
requirements.txt               Python dependencies
outputs/                       created at run time (clean and scaled CSVs), not committed
```

## Function contract

| Function | Input | Returns |
|---|---|---|
| `ingest()` | none (reads `DATA_SOURCE` env var, defaults to the repo CSV) | raw DataFrame, schema checked |
| `preprocess(df)` | raw DataFrame | cleaned, imputed DataFrame, **not scaled** (use this for EDA) |
| `normalize(df)` | cleaned DataFrame | Min-Max scaled copy (numeric features in [0, 1], target unchanged) |
| `eda(df)` | cleaned DataFrame | nothing (saves charts, logs, artifacts) |

## Run locally

Requires Python 3.11 or newer.

```bash
python3 -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt
python pipeline.py
```

To read the data from GitHub instead of the local file:

```bash
export DATA_SOURCE="https://raw.githubusercontent.com/2025AA05686/credit-risk-pipeline/main/data/credit_risk_dataset.csv"
```

## Pre-processing steps (Member 1)

1. Data types: numeric columns validated, 4 text columns converted to `category`
2. Summary statistics: numeric (`describe`) and categorical (unique, most frequent)
3. Missing-value check on raw data: `person_emp_length` 895, `loan_int_rate` 3,116
4. 165 duplicate rows removed
5. Impossible values set to missing: age above 100 (5 rows), employment length above 60 years (2 rows)
6. Median imputation of all numeric gaps; 0 missing values afterwards
7. Min-Max normalisation of the 7 numeric features (`normalize()` task)

Each step logs through `get_run_logger()` and publishes Prefect artifacts:
`data-types`, `summary-statistics-numeric`, `summary-statistics-categorical`,
`missing-value-imputation`, `normalization`, `preprocessing-summary`.

## Notes for deployment (Member 3)

- Entrypoint: `pipeline.py:credit_risk_pipeline`
- The CSV is in the repo, so a Prefect Managed run reads it from the cloned code; no raw URL needed.
- Install dependencies from `requirements.txt` in the deployment.
- Prefect Cloud free (Hobby) plan: 2 users and 500 serverless minutes a month. Run the 2-minute schedule only in planned windows and pause it otherwise.
