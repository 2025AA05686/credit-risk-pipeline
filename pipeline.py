"""
Credit Risk data pipeline - Prefect flow.

Run locally:   python pipeline.py
Deployment:    entrypoint  pipeline.py:credit_risk_pipeline   (Member 3 adds the */2 * * * * schedule)
"""

from prefect import flow, get_run_logger

from data_prep import ingest, normalize, preprocess

# Member 2: add  `from eda import eda`  and call  eda(clean_df)  in the flow below.


@flow(name="credit-risk-data-pipeline")
def credit_risk_pipeline() -> dict:
    logger = get_run_logger()
    logger.info("[FLOW] Credit risk pipeline started")

    raw_df = ingest()
    clean_df = preprocess(raw_df)
    scaled_df = normalize(clean_df)

    # eda(clean_df)   # Member 2 - Task 1.4 (uses unscaled data so bins and charts stay in real units)

    summary = {
        "rows_raw": len(raw_df),
        "rows_clean": len(clean_df),
        "columns": clean_df.shape[1],
        "missing_after_cleaning": int(clean_df.isna().sum().sum()),
        "scaled_features": scaled_df.select_dtypes("number").shape[1] - 1,  # all numeric except the target
    }
    logger.info(f"[FLOW] Credit risk pipeline finished: {summary}")
    return summary


if __name__ == "__main__":
    credit_risk_pipeline()
