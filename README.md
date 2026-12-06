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
data_prep.py                   ingest(), preprocess(), normalize()   (Tasks 1.2, 1.3)
eda.py                         eda()                                  (Task 1.4)
pipeline.py                    Prefect flow that runs all tasks                 (Task 1.5)
requirements.txt               Python dependencies
outputs/                       generated datasets, tables and evidence; not committed
outputs/eda/                   EDA charts, tables, interpretations and report.html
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

The included `.python-version` selects Python 3.12 for version-manager users.
Direct dependencies are pinned to the versions verified for this project.

```bash
python3.12 -m venv .venv          # Python 3.11+; do not use the macOS Python 3.9
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt
python pipeline.py
```

For a temporary local server, leave `PREFECT_API_URL` unset (not an empty string).
If you previously configured a server in your shell, run `unset PREFECT_API_URL`.
Use a valid API URL when running against a local server or Prefect Cloud.

To read the data from GitHub instead of the local file:

```bash
export DATA_SOURCE="https://raw.githubusercontent.com/2025AA05686/credit-risk-pipeline/main/data/credit_risk_dataset.csv"
```

## Pre-processing steps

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

The same numeric/categorical summaries, data types, imputation results and
normalization ranges are saved as CSV tables in `outputs/` for report evidence.
`loan_grade` is explicitly ordered A–G. Invalid target labels are rejected rather
than imputed; preprocessing also supports input that already has no missing values.

Run the data-contract regression checks with:

```bash
python -m unittest discover -s tests -v
```

### Preprocessing report evidence

The verified local run produced 32,416 clean rows, zero missing cells and seven
scaled features. All three tasks completed and all six artifacts were persisted.
The verified environment is Python 3.12.16 with the direct versions in
`requirements.txt`. Regression tests cover ordered grades, unchanged target and
input frames, scaling ranges, already-clean input, and invalid labels.

To regenerate local evidence (from the activated environment):

```bash
mkdir -p outputs
python pipeline.py > outputs/pipeline_run.log 2>&1
python scripts/preprocessing_evidence.py
```

Open `outputs/preprocessing_evidence.html` for the business problem, dataset description,
preprocessing tables and captured run log. The script defaults to `outputs/pipeline_run.log`;
use `--log /path/to/run.log` to choose another log. It generates HTML only, not a PNG.
To capture an image, open the HTML report in a browser and take a screenshot. These are local
execution evidence, not Cloud dashboard screenshots. Capture the deployed dashboard
separately. `outputs/` is ignored by Git; generated evidence remains local.

## Data reference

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

- `loan_grade` has an explicit categorical order A–G; ordinal encoding (A=0 ... G=6) represents that order numerically. One-hot encoding is also possible but does not explicitly represent the order.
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

CSV does not preserve pandas categorical metadata. When loading the CSV, restore
the grade order before using category codes:

```python
import pandas as pd
from data_prep import LOAN_GRADES

df = pd.read_csv("outputs/credit_risk_clean.csv")
df["loan_grade"] = df["loan_grade"].astype(
    pd.CategoricalDtype(LOAN_GRADES, ordered=True)
)
```

Use the unscaled clean data for charts and binning. Exclude `loan_status` from
RandomForest inputs. For any held-out performance evaluation, split the raw data
first and fit imputation/encoding on the training data only; the full-data EDA
outputs are descriptive and are not a leakage-free model evaluation dataset.

## Exploratory analysis

`python pipeline.py` runs `eda(clean_df)` after preprocessing and normalization.
The charts use the unscaled data; Matplotlib's `Agg` backend saves them without a display.
Open `outputs/eda/report.html` to read the figures with their explanations and tables.

The analysis includes:

- Histograms of all seven numeric features, and counts for the four categorical fields and target.
- A Pearson correlation matrix and heatmap, including the target for comparison.
- Boxplots of interest rates by grade and income by loan status, grouped bars of mean loan amounts,
  and an income-versus-loan scatter plot using a fixed sample of at most 3,000 rows.
- `pd.cut` age and loan-to-income bands, with default rates and sample counts. Intervals include
  their right endpoint; empty groups have no estimated rate.
- Grade encoding A=0 through G=6, default history N=0/Y=1, and one-hot encoding for ownership
  and loan purpose. The target is excluded from `encoded_features.csv`.
- RandomForest impurity importance using 150 trees, minimum leaf size 5 and random seed 42.
  One-hot importances are summed by original feature; the detailed values are also saved.

Eight PNG figures and `interpretations.txt` accompany the report. The correlation, grouped
loan amounts, binning, encoding and importance tables are saved as CSV files and published
as Prefect markdown artifacts under `eda-*` keys. `eda-summary` contains the explanations.
PNG files remain local; they are not uploaded to Prefect Cloud by this task.

The forest is fitted to the full cleaned dataset to describe patterns. Its importance scores
are not causal effects or held-out performance estimates. Median imputation can change
distributions, and impurity importance can favor features with many possible values.

Never commit API keys or `.env` files; `outputs/` and `.env` are already in `.gitignore`.

## Deployment notes

- Entrypoint: `pipeline.py:credit_risk_pipeline`
- The CSV is in the repo, so a Prefect Managed run reads it from the cloned code; no raw URL needed.
- Install dependencies from `requirements.txt` in the deployment.
- Prefect Cloud free (Hobby) plan: 2 users and 500 serverless minutes a month. Run the 2-minute schedule only in planned windows and pause it otherwise.
