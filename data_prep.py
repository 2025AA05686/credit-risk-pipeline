"""
Data ingestion and pre-processing (Assignment Tasks 1.2 and 1.3)

Business problem : predict whether a loan applicant will default (loan_status = 1)
Dataset          : Credit Risk Dataset, Kaggle (laotse/credit-risk-dataset), 32,581 rows x 12 columns

Function contract
--------------------------------------
    ingest()        -> pd.DataFrame   raw data, schema checked
    preprocess(df)  -> pd.DataFrame   cleaned and imputed, NOT scaled  (input for EDA)
    normalize(df)   -> pd.DataFrame   Min-Max scaled copy of the numeric features

Every step writes to the Prefect run logger, and the key tables are published as
Prefect artifacts so they are visible on the Prefect Cloud dashboard.
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

if sys.version_info < (3, 11):
    raise RuntimeError("Python 3.11 or newer is required. Recreate .venv with Python 3.12.")

import pandas as pd
from prefect import get_run_logger, task
from prefect.artifacts import create_markdown_artifact, create_table_artifact
from sklearn.preprocessing import MinMaxScaler

BASE_DIR = Path(__file__).resolve().parent
DEFAULT_DATA_PATH = BASE_DIR / "data" / "credit_risk_dataset.csv"
OUTPUT_DIR = BASE_DIR / "outputs"

TARGET = "loan_status"
LOAN_GRADES = list("ABCDEFG")

EXPECTED_COLUMNS = [
    "person_age",
    "person_income",
    "person_home_ownership",
    "person_emp_length",
    "loan_intent",
    "loan_grade",
    "loan_amnt",
    "loan_int_rate",
    "loan_status",
    "loan_percent_income",
    "cb_person_default_on_file",
    "cb_person_cred_hist_length",
]

CATEGORICAL_COLUMNS = [
    "person_home_ownership",
    "loan_intent",
    "loan_grade",
    "cb_person_default_on_file",
]

NUMERIC_COLUMNS = [c for c in EXPECTED_COLUMNS if c not in CATEGORICAL_COLUMNS]

# Business rules: values outside these ranges cannot be real (e.g. age 144,
# employment length 123 years). They are set to missing and then imputed.
VALIDITY_RULES = {
    "person_age": (18, 100),
    "person_emp_length": (0, 60),
}


def _records(df: pd.DataFrame) -> list[dict]:
    """Convert a DataFrame to plain-Python records for Prefect table artifacts."""
    return json.loads(df.to_json(orient="records"))


# ---------------------------------------------------------------------------
# Task 1.2 - Data ingestion
# ---------------------------------------------------------------------------
@task(name="ingest", retries=2, retry_delay_seconds=10)
def ingest() -> pd.DataFrame:
    """Load the raw CSV (local repo copy by default, or a URL set in DATA_SOURCE)."""
    logger = get_run_logger()
    source = os.getenv("DATA_SOURCE", str(DEFAULT_DATA_PATH))
    logger.info(f"[INGEST] Reading dataset from: {source}")

    df = pd.read_csv(source)

    missing_cols = [c for c in EXPECTED_COLUMNS if c not in df.columns]
    if missing_cols:
        logger.error(f"[INGEST] Schema check failed, missing columns: {missing_cols}")
        raise ValueError(f"Dataset is missing expected columns: {missing_cols}")
    logger.info(f"[INGEST] Schema check passed: all {len(EXPECTED_COLUMNS)} expected columns present")

    memory_mb = df.memory_usage(deep=True).sum() / 1024**2
    logger.info(f"[INGEST] Loaded {df.shape[0]:,} rows x {df.shape[1]} columns ({memory_mb:.2f} MB in memory)")

    defaults = int(df[TARGET].sum())
    logger.info(
        f"[INGEST] Target '{TARGET}': {len(df) - defaults:,} non-default, "
        f"{defaults:,} default (default rate {defaults / len(df):.2%})"
    )
    logger.info(f"[INGEST] First 5 rows:\n{df.head().to_string()}")
    return df


# ---------------------------------------------------------------------------
# Task 1.3 - Data pre-processing
# ---------------------------------------------------------------------------
@task(name="preprocess")
def preprocess(df: pd.DataFrame) -> pd.DataFrame:
    """Data types, summary statistics, duplicates, invalid values, missing values, median imputation."""
    logger = get_run_logger()
    df = df.copy()
    rows_in = len(df)
    logger.info(f"[PREPROCESS] Started with {rows_in:,} rows")

    # Step 1 - Data types --------------------------------------------------
    for col in NUMERIC_COLUMNS:
        df[col] = pd.to_numeric(df[col], errors="coerce")
    if not df[TARGET].isin([0, 1]).all():
        raise ValueError("loan_status must contain only 0 or 1; target labels must not be imputed")
    integer_columns = [c for c in NUMERIC_COLUMNS if pd.api.types.is_integer_dtype(df[c])]
    memory_before = df.memory_usage(deep=True).sum() / 1024**2
    for col in CATEGORICAL_COLUMNS:
        df[col] = df[col].astype("category")
    invalid_grades = df["loan_grade"].notna() & ~df["loan_grade"].isin(LOAN_GRADES)
    if invalid_grades.any():
        raise ValueError("loan_grade must be one of A, B, C, D, E, F, G")
    df["loan_grade"] = df["loan_grade"].astype(
        pd.CategoricalDtype(categories=LOAN_GRADES, ordered=True)
    )
    memory_after = df.memory_usage(deep=True).sum() / 1024**2

    dtypes_table = pd.DataFrame({"column": df.columns, "dtype": df.dtypes.astype(str).values})
    logger.info(f"[PREPROCESS] Step 1 - Data types:\n{dtypes_table.to_string(index=False)}")
    logger.info(
        f"[PREPROCESS] Text columns converted to 'category': memory {memory_before:.2f} MB -> {memory_after:.2f} MB"
    )
    create_table_artifact(key="data-types", table=_records(dtypes_table), description="Column data types")

    # Step 2 - Summary statistics -----------------------------------------
    numeric_summary = df[NUMERIC_COLUMNS].describe().T.round(2).reset_index(names="column")
    categorical_summary = pd.DataFrame(
        {
            "column": CATEGORICAL_COLUMNS,
            "unique_values": [df[c].nunique() for c in CATEGORICAL_COLUMNS],
            "most_frequent": [str(df[c].mode()[0]) for c in CATEGORICAL_COLUMNS],
            "frequency": [int(df[c].value_counts().iloc[0]) for c in CATEGORICAL_COLUMNS],
        }
    )
    logger.info(f"[PREPROCESS] Step 2 - Summary statistics (numeric):\n{numeric_summary.to_string(index=False)}")
    logger.info(f"[PREPROCESS] Step 2 - Summary statistics (categorical):\n{categorical_summary.to_string(index=False)}")
    create_table_artifact(
        key="summary-statistics-numeric", table=_records(numeric_summary), description="Numeric summary statistics"
    )
    create_table_artifact(
        key="summary-statistics-categorical",
        table=_records(categorical_summary),
        description="Categorical summary statistics",
    )

    # Step 3 - Missing-value check (raw data) ----------------------------
    missing_raw = df.isna().sum()
    logger.info(
        "[PREPROCESS] Step 3 - Missing values in raw data:\n"
        + missing_raw[missing_raw > 0].to_string()
        + f"\nTotal missing cells: {int(missing_raw.sum()):,}"
    )

    # Step 4 - Duplicate rows -----------------------------------------------
    duplicates = int(df.duplicated().sum())
    df = df.drop_duplicates().reset_index(drop=True)
    logger.info(f"[PREPROCESS] Step 4 - Removed {duplicates} duplicate rows ({rows_in:,} -> {len(df):,})")

    # Step 5 - Invalid values -> missing ---------------------------------
    invalid_counts = {}
    for col, (low, high) in VALIDITY_RULES.items():
        mask = (df[col] < low) | (df[col] > high)
        invalid_counts[col] = int(mask.sum())
        if mask.any():
            logger.warning(
                f"[PREPROCESS] Step 5 - {col}: {int(mask.sum())} impossible values outside [{low}, {high}] "
                f"(e.g. {sorted(df.loc[mask, col].unique().tolist())}) set to missing"
            )
        df[col] = df[col].mask(mask)

    # Step 6 - Median imputation for numeric columns ----------------------
    missing_before = df.isna().sum()
    imputation_rows = []
    for col in NUMERIC_COLUMNS:
        n_missing = int(missing_before[col])
        if n_missing == 0:
            continue
        median = float(df[col].median())
        df[col] = df[col].fillna(median)
        imputation_rows.append(
            {
                "column": col,
                "missing_before": n_missing,
                "missing_pct": round(100 * n_missing / len(df), 2),
                "median_used": median,
                "missing_after": int(df[col].isna().sum()),
            }
        )
        logger.info(f"[PREPROCESS] Step 6 - Imputed {n_missing:,} values in '{col}' with median {median}")

    # Columns that were whole numbers in the raw file go back to integer type
    for col in integer_columns:
        df[col] = df[col].round().astype("int64")

    imputation_table = pd.DataFrame(
        imputation_rows,
        columns=["column", "missing_before", "missing_pct", "median_used", "missing_after"],
    )
    create_table_artifact(
        key="missing-value-imputation",
        table=_records(imputation_table),
        description="Missing values before and after median imputation",
    )

    total_missing_after = int(df.isna().sum().sum())
    if total_missing_after:
        raise ValueError(f"{total_missing_after} missing values remain after imputation")
    logger.info(f"[PREPROCESS] Missing values after imputation: {total_missing_after} (all columns complete)")

    # Summary ----------------------------------------------------------------
    create_markdown_artifact(
        key="preprocessing-summary",
        markdown=(
            "## Pre-processing summary\n\n"
            f"| Item | Value |\n|---|---|\n"
            f"| Rows received | {rows_in:,} |\n"
            f"| Duplicate rows removed | {duplicates} |\n"
            f"| Rows after cleaning | {len(df):,} |\n"
            f"| Raw missing cells | {int(missing_raw.sum()):,} |\n"
            f"| Impossible ages set to missing | {invalid_counts['person_age']} |\n"
            f"| Impossible employment lengths set to missing | {invalid_counts['person_emp_length']} |\n"
            f"| Values imputed (median) | {int(imputation_table['missing_before'].sum()):,} |\n"
            f"| Missing cells after imputation | {total_missing_after} |\n"
        ),
        description="Pre-processing summary",
    )

    OUTPUT_DIR.mkdir(exist_ok=True)
    dtypes_table.to_csv(OUTPUT_DIR / "data_types.csv", index=False)
    numeric_summary.to_csv(OUTPUT_DIR / "summary_statistics_numeric.csv", index=False)
    categorical_summary.to_csv(OUTPUT_DIR / "summary_statistics_categorical.csv", index=False)
    imputation_table.to_csv(OUTPUT_DIR / "missing_value_imputation.csv", index=False)
    df.to_csv(OUTPUT_DIR / "credit_risk_clean.csv", index=False)
    logger.info(f"[PREPROCESS] Finished: {len(df):,} rows x {df.shape[1]} columns, saved outputs/credit_risk_clean.csv")
    return df


@task(name="normalize")
def normalize(df: pd.DataFrame) -> pd.DataFrame:
    """Min-Max scale numeric features to [0, 1]. The target column is left unchanged."""
    logger = get_run_logger()
    features = [c for c in NUMERIC_COLUMNS if c != TARGET]

    scaler = MinMaxScaler()
    scaled = df.copy()
    scaled[features] = scaler.fit_transform(df[features])

    normalization_table = pd.DataFrame(
        {
            "column": features,
            "original_min": df[features].min().round(2).values,
            "original_max": df[features].max().round(2).values,
            "scaled_min": scaled[features].min().round(2).values,
            "scaled_max": scaled[features].max().round(2).values,
        }
    )
    logger.info(f"[NORMALIZE] Min-Max scaling applied to {len(features)} numeric features:\n"
                f"{normalization_table.to_string(index=False)}")
    logger.info(f"[NORMALIZE] Sample of scaled data:\n{scaled[features].head().round(4).to_string()}")
    create_table_artifact(
        key="normalization", table=_records(normalization_table), description="Min-Max normalisation ranges"
    )

    OUTPUT_DIR.mkdir(exist_ok=True)
    normalization_table.to_csv(OUTPUT_DIR / "normalization.csv", index=False)
    scaled.to_csv(OUTPUT_DIR / "credit_risk_scaled.csv", index=False)
    logger.info("[NORMALIZE] Finished, saved outputs/credit_risk_scaled.csv")
    return scaled
