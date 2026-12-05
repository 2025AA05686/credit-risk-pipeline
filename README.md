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

## For teammates

### Data dictionary

| Column | Type after `preprocess()` | Description |
|---|---|---|
| `person_age` | int64 | Applicant age in years |
| `person_income` | int64 | Annual income (very skewed: median 55,000, max 6,000,000) |
| `person_home_ownership` | category | RENT, MORTGAGE, OWN, OTHER |
| `person_emp_length` | float64 | Employment length in years |
| `loan_intent` | category | EDUCATION, MEDICAL, VENTURE, PERSONAL, DEBTCONSOLIDATION, HOMEIMPROVEMENT |
| `loan_grade` | category | Lender's risk grade, **ordered** A (lowest risk) to G (highest risk) |
| `loan_amnt` | int64 | Loan amount requested |
| `loan_int_rate` | float64 | Interest rate (%) |
| `loan_status` | int64 | **Target**: 1 = default, 0 = non-default (21.8% default) |
| `loan_percent_income` | float64 | Loan amount as a share of annual income |
| `cb_person_default_on_file` | category | Past default on credit bureau file: Y or N |
| `cb_person_cred_hist_length` | int64 | Length of credit history in years |

### Encoding notes (EDA)

- `loan_grade` has a natural order, so ordinal encoding (A=0 ... G=6) keeps that information; one-hot encoding would lose it.
- `person_home_ownership` and `loan_intent` have no order: use one-hot encoding (`pd.get_dummies`).
- `cb_person_default_on_file` is Y/N: map to 1/0.
- Leave `loan_status` out of the feature set; it is the target.
- `person_income` is heavily skewed, so a log scale reads better in histograms and boxplots.

### Loading the clean data in a notebook

Run from the repo folder after `pip install -r requirements.txt`:

```python
from data_prep import ingest, preprocess

df = preprocess(ingest())   # 32,416 rows x 12 columns, 0 missing values, not scaled
```

The tasks start a temporary local Prefect server for a few seconds the first time. Alternatively, run `python pipeline.py` once and read `outputs/credit_risk_clean.csv`.

### Adding your code

- **Member 2:** create `eda.py` with a `@task` named `eda(df)`, import it in `pipeline.py` where marked, and add `matplotlib` and `seaborn` to `requirements.txt`. Call `matplotlib.use("Agg")` before importing pyplot so charts save without a display.
- Never commit API keys or `.env` files; `outputs/` and `.env` are already in `.gitignore`.

## Notes for deployment (Member 3)

- Entrypoint: `pipeline.py:credit_risk_pipeline`
- The CSV is in the repo, so a Prefect Managed run reads it from the cloned code; no raw URL needed.
- Install dependencies from `requirements.txt` in the deployment.
- Prefect Cloud free (Hobby) plan: 2 users and 500 serverless minutes a month. Run the 2-minute schedule only in planned windows and pause it otherwise.
