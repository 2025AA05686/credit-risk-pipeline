"""Build a local report from actual pipeline outputs and a captured run log.

Usage: python scripts/preprocessing_evidence.py
Optional: --log /path/to/pipeline_run.log
"""

import argparse
from datetime import datetime
from html import escape
from pathlib import Path

import pandas as pd


def main():
    root = Path(__file__).resolve().parents[1]
    output = root / "outputs"
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--log", type=Path, default=output / "pipeline_run.log",
                        help="Captured pipeline log (default: project outputs/pipeline_run.log)")
    args = parser.parse_args()
    required = [root / "data/credit_risk_dataset.csv", args.log]
    required += [output / f"{name}.csv" for name in [
        "credit_risk_clean", "data_types", "summary_statistics_numeric",
        "summary_statistics_categorical", "missing_value_imputation", "normalization",
    ]]
    missing = [str(path) for path in required if not path.is_file()]
    if missing:
        parser.error("Missing input files:\n" + "\n".join(missing) +
                     "\nFrom the project folder, run:\n"
                     "  mkdir -p outputs\n"
                     "  python pipeline.py > outputs/pipeline_run.log 2>&1")
    raw = pd.read_csv(root / "data/credit_risk_dataset.csv")
    clean = pd.read_csv(output / "credit_risk_clean.csv")
    log = args.log.read_text()
    sections = [
        "<h1>Data ingestion and preprocessing</h1>",
        "<p>AIMLCZG549 — Assignment I · Local execution evidence</p>",
        f"<p>Generated {escape(datetime.now().astimezone().isoformat(timespec='seconds'))}</p>",
        "<h2>Business problem</h2><p>Prepare loan-application data to predict borrower "
        "default (loan_status = 1), supporting lending risk assessment.</p>",
        "<h2>Dataset</h2><p>Credit Risk Dataset, "
        '<a href="https://www.kaggle.com/datasets/laotse/credit-risk-dataset">Kaggle source</a>. '
        f"{len(raw):,} rows and {raw.shape[1]} columns; "
        f"observed default rate {raw.loan_status.mean():.2%}.</p>",
        "<h2>Preprocessing result</h2>"
        f"<p>{len(raw) - len(clean):,} duplicate rows removed; "
        f"{len(clean):,} rows retained; {int(clean.isna().sum().sum())} missing cells remain. "
        "Impossible ages and employment lengths are replaced with missing values, then "
        "numeric gaps are median-imputed. Grades are ordered A–G. Seven numeric features "
        "are Min-Max scaled separately; the binary target is unchanged. "
        "EDA uses the unscaled clean dataset.</p>",
    ]
    for filename, title in [
        ("data_types", "Data types"),
        ("summary_statistics_numeric", "Raw numeric summary statistics"),
        ("summary_statistics_categorical", "Raw categorical summary statistics"),
        ("missing_value_imputation", "Median imputation after duplicate removal and validity checks"),
        ("normalization", "Normalization ranges"),
    ]:
        table = pd.read_csv(output / f"{filename}.csv")
        sections.append(f'<section><h2>{title}</h2>{table.to_html(index=False, border=0)}</section>')
    sections.append("<h2>Captured local run log</h2><p>This is local execution evidence, "
                    "not a Prefect Cloud dashboard capture.</p><pre>" + escape(log) + "</pre>")
    html = """<!doctype html><html lang="en"><meta charset="utf-8">
<title>Preprocessing verification evidence</title><style>
body{font:15px system-ui;margin:40px;color:#172b42;max-width:1400px}
h1{font-size:30px}h2{font-size:21px;margin-top:30px}
table{border-collapse:collapse;font-size:13px;width:100%}
td,th{border-bottom:1px solid #ccd6df;padding:9px;text-align:left}
th{background:#eaf0f6}pre{font-size:11px;white-space:pre-wrap;overflow-wrap:anywhere}
section{break-inside:avoid}p{line-height:1.6}</style><body>"""
    destination = output / "preprocessing_evidence.html"
    destination.write_text(html + "\n".join(sections) + "</body></html>")
    print(f"HTML report generated: {destination}")
    print("Open this HTML file in a browser. This script does not generate a PNG screenshot.")


if __name__ == "__main__":
    main()
