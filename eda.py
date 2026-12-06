"""Explore the cleaned loan data and save figures, tables and short explanations."""

from html import escape
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import seaborn as sns
from prefect import get_run_logger, task
from prefect.artifacts import create_markdown_artifact
from sklearn.ensemble import RandomForestClassifier

from data_prep import CATEGORICAL_COLUMNS, EXPECTED_COLUMNS, LOAN_GRADES, NUMERIC_COLUMNS, TARGET

OUTPUT_DIR = Path(__file__).resolve().parent / "outputs" / "eda"
FEATURES = [c for c in NUMERIC_COLUMNS if c != TARGET]
LABELS = {c: c.replace("_", " ") for c in EXPECTED_COLUMNS}
LABELS.update(person_income="Annual income", loan_amnt="Loan amount",
              loan_int_rate="Interest rate (%)", loan_percent_income="Loan / income ratio",
              person_age="Age (years)", person_emp_length="Employment length (years)",
              cb_person_cred_hist_length="Credit history (years)", person_home_ownership="Home ownership",
              loan_intent="Loan purpose", loan_grade="Loan grade", loan_status="Loan status",
              cb_person_default_on_file="Past default on file")


def encode_features(df):
    """Keep the target separate; preserve the grade order and one-hot nominal fields."""
    x = df[FEATURES].astype(float).copy()
    x["loan_grade"] = df.loan_grade.astype(object).map(dict(zip(LOAN_GRADES, range(7))))
    x["cb_person_default_on_file"] = df.cb_person_default_on_file.astype(object).map({"N": 0, "Y": 1})
    groups = {column: column for column in x.columns}
    for column in ["person_home_ownership", "loan_intent"]:
        dummy = pd.get_dummies(df[column], prefix=column, prefix_sep="=", dtype=int)
        x = pd.concat([x, dummy], axis=1)
        groups.update({name: column for name in dummy.columns})
    if x.isna().any().any() or not np.isfinite(x.to_numpy(dtype=float)).all():
        raise ValueError("EDA needs complete finite features, grades A-G and default history Y/N")
    return x, groups


def bin_summary(df, column, edges, labels):
    bands = pd.cut(df[column], bins=edges, labels=labels, right=True, include_lowest=True)
    if bands.isna().any():
        raise ValueError(f"Unassigned values in {column} bins")
    result = df.groupby(bands, observed=False)[TARGET].agg(count="size", defaults="sum", default_rate="mean")
    return result.rename_axis("band").reset_index()


def markdown_table(table):
    """Small tables for Prefect without an extra formatting dependency."""
    def cell(value):
        return str(value).replace("|", "\\|").replace("\n", " ")
    rows = [[cell(c) for c in table.columns]]
    rows += [["---"] * len(table.columns)]
    rows += [[cell(v) for v in row] for row in table.itertuples(index=False, name=None)]
    return "\n".join("| " + " | ".join(row) + " |" for row in rows)


@task(name="eda")
def eda(df: pd.DataFrame) -> None:
    logger = get_run_logger()
    missing = set(EXPECTED_COLUMNS) - set(df.columns)
    if missing or df.empty:
        raise ValueError(f"EDA needs a nonempty cleaned dataset; missing columns: {sorted(missing)}")
    if df[EXPECTED_COLUMNS].isna().any().any() or not df[TARGET].isin([0, 1]).all():
        raise ValueError("EDA needs complete data and binary loan_status labels")
    if df[TARGET].nunique() != 2:
        raise ValueError("EDA comparisons require both default and non-default loans")
    data = df[EXPECTED_COLUMNS].copy()
    x, groups = encode_features(data)
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    charts = []
    tables = []
    sns.set_theme(style="whitegrid", palette="colorblind", font_scale=0.95)
    logger.info("[EDA] Exploring %s rows; chart values remain in their original units", len(data))

    def save_chart(fig, name, title, interpretation):
        fig.suptitle(title, fontsize=16)
        fig.tight_layout(rect=(0, 0, 1, 0.96))
        path = OUTPUT_DIR / f"{name}.png"
        try:
            fig.savefig(path, dpi=150, bbox_inches="tight")
        finally:
            plt.close(fig)
        charts.append((name, title, interpretation))
        logger.info("[EDA] %s: %s", title, interpretation)

    def save_table(table, name, title):
        table.to_csv(OUTPUT_DIR / f"{name}.csv", index=False)
        tables.append((title, table))
        create_markdown_artifact(key=f"eda-{name.replace('_', '-')}",
                                 markdown=f"## {title}\n\n{markdown_table(table.round(4))}",
                                 description=title)

    fig, axes = plt.subplots(3, 3, figsize=(15, 12))
    notes = []
    for column, ax in zip(FEATURES, axes.flat):
        values = data[column]
        if column == "person_income" and (values > 0).all():
            edges = np.geomspace(values.min(), values.max(), 36) if values.nunique() > 1 else 10
            ax.hist(values, bins=edges, color="#357ca5", edgecolor="white")
            ax.set_xscale("log")
            ax.set_xlabel("Annual income (log axis)")
        else:
            ax.hist(values, bins=35, color="#357ca5", edgecolor="white")
            ax.set_xlabel(LABELS[column])
        ax.set_ylabel("Loans")
        ax.set_title(LABELS[column])
        notes.append(f"{LABELS[column]}: median {values.median():,.2f}, middle 50% "
                     f"{values.quantile(.25):,.2f}–{values.quantile(.75):,.2f}.")
    for ax in list(axes.flat)[len(FEATURES):]:
        ax.set_visible(False)
    save_chart(fig, "numeric_distributions", "Numeric distributions", " ".join(notes))

    fig, axes = plt.subplots(3, 2, figsize=(15, 13))
    notes = []
    for column, ax in zip(CATEGORICAL_COLUMNS + [TARGET], axes.flat):
        order = LOAN_GRADES if column == "loan_grade" else sorted(data[column].unique())
        counts = data[column].value_counts().reindex(order, fill_value=0)
        ax.bar([str(v) for v in counts.index], counts.values, color="#357ca5")
        ax.set_title(LABELS[column])
        ax.set_ylabel("Loans")
        ax.tick_params(axis="x", labelrotation=25)
        largest = counts.idxmax()
        notes.append(f"{LABELS[column]}: {largest} is the largest group ({counts.max():,}, "
                     f"{counts.max()/len(data):.1%}).")
    axes.flat[-1].set_visible(False)
    save_chart(fig, "category_counts", "Category counts (loan status: 0 = non-default, 1 = default)", " ".join(notes))

    corr = data[NUMERIC_COLUMNS].corr()
    save_table(corr.rename_axis("feature").reset_index(), "correlation", "Pearson correlation (numeric columns)")
    fig, ax = plt.subplots(figsize=(12, 10))
    sns.heatmap(corr.rename(index=LABELS, columns=LABELS), annot=True, fmt=".2f", vmin=-1, vmax=1, center=0, cmap="vlag", ax=ax)
    ax.tick_params(axis="x", labelrotation=35)
    plt.setp(ax.get_xticklabels(), ha="right")
    strongest = corr[TARGET].drop(TARGET).dropna().abs().idxmax()
    save_chart(fig, "correlation_heatmap", "Numeric correlations",
               f"{LABELS[strongest]} has the strongest absolute Pearson correlation with loan status "
               f"among these numeric features (r = {corr.loc[strongest, TARGET]:.2f}). "
               "These are associations, not evidence of causation; Pearson correlation can miss nonlinear patterns.")

    fig, axes = plt.subplots(1, 2, figsize=(14, 6))
    sns.boxplot(data=data, x="loan_grade", y="loan_int_rate", order=LOAN_GRADES, ax=axes[0], color="#8ab9d1")
    sns.boxplot(data=data, x=TARGET, y="person_income", ax=axes[1], color="#8ab9d1")
    if (data.person_income > 0).all():
        axes[1].set_yscale("log")
    axes[0].set(xlabel="Loan grade", ylabel="Interest rate (%)")
    axes[1].set(xlabel="Loan status (0 = non-default, 1 = default)", ylabel="Annual income (log axis)")
    medians = data.groupby(TARGET).person_income.median()
    grade_medians = data.groupby("loan_grade", observed=True).loan_int_rate.median()
    save_chart(fig, "group_boxplots", "Interest rates by grade and income by loan status",
               f"Median income is {medians[0]:,.0f} for non-default loans and {medians[1]:,.0f} for defaults. "
               f"Median interest rates across observed grades range from {grade_medians.min():.2f}% "
               f"to {grade_medians.max():.2f}%; the boxes show within-group variation.")

    grouped = data.groupby(["loan_grade", TARGET], observed=True).loan_amnt.agg(["mean", "size"]).reset_index()
    save_table(grouped, "grade_loan_amount", "Loan amounts by grade and loan status")
    fig, ax = plt.subplots(figsize=(11, 6))
    grouped.pivot(index="loan_grade", columns=TARGET, values="mean").reindex(LOAN_GRADES).plot.bar(ax=ax)
    ax.set(xlabel="Loan grade", ylabel="Mean loan amount")
    ax.tick_params(axis="x", labelrotation=0)
    ax.legend(title="Loan status", labels=["Non-default", "Default"])
    means = data.groupby(TARGET).loan_amnt.mean()
    save_chart(fig, "grouped_loan_amounts", "Mean loan amount by grade and loan status",
               f"Across all grades, the mean loan amount is {means[0]:,.0f} for non-defaults "
               f"and {means[1]:,.0f} for defaults. Grade-level means can be affected by group size "
               "and large loans; counts are saved in the accompanying table.")

    sample = data.sample(n=min(3000, len(data)), random_state=42)
    fig, ax = plt.subplots(figsize=(10, 7))
    sns.scatterplot(data=sample, x="person_income", y="loan_amnt", hue=TARGET,
                    palette={0: "#357ca5", 1: "#cf633f"}, alpha=.4, s=18, ax=ax)
    if (data.person_income > 0).all():
        ax.set_xscale("log")
    ax.set(xlabel="Annual income (log axis)", ylabel="Loan amount")
    save_chart(fig, "income_loan_scatter", "Income and loan amount",
               f"This plot uses a fixed random sample of {len(sample):,} loans to reduce overlap. "
               f"The full-data Pearson correlation between income and loan amount is "
               f"{data.person_income.corr(data.loan_amnt):.2f}; the log axis makes the income range easier to inspect.")

    fig, axes = plt.subplots(1, 2, figsize=(14, 6))
    notes = []
    for column, edges, labels, ax in [
        ("person_age", [-np.inf, 25, 35, 45, 60, np.inf], ["≤25", "26–35", "36–45", "46–60", ">60"], axes[0]),
        ("loan_percent_income", [-np.inf, .1, .2, .3, .4, np.inf], ["≤10%", "10–20%", "20–30%", "30–40%", ">40%"], axes[1]),
    ]:
        table = bin_summary(data, column, edges, labels)
        save_table(table, f"bins_{column}", f"Default rates by {LABELS[column]} band (right-inclusive)")
        ax.bar(table.band.astype(str), 100 * table.default_rate, color="#357ca5")
        for i, row in table.iterrows():
            if pd.notna(row.default_rate):
                ax.annotate(f"n={row['count']:,}", (i, 100 * row.default_rate), xytext=(0, 5), textcoords="offset points", ha="center", fontsize=8)
        ax.set(xlabel=LABELS[column], ylabel="Default rate (%)", ylim=(0, 110))
        observed = table.dropna(subset=["default_rate"])
        highest = observed.loc[observed.default_rate.idxmax()]
        notes.append(f"For {LABELS[column]}, {highest.band} has the highest observed default rate "
                     f"({highest.default_rate:.1%}, n={highest['count']:,}).")
    save_chart(fig, "binned_default_rates", "Default rates across age and loan burden bands",
               " ".join(notes) + " Small groups are less stable; these bands describe this dataset only.")

    encoding = pd.DataFrame([
        {"feature": "loan_grade", "encoding": "A=0, B=1, C=2, D=3, E=4, F=5, G=6"},
        {"feature": "cb_person_default_on_file", "encoding": "N=0, Y=1"},
        {"feature": "person_home_ownership", "encoding": "One-hot; all observed categories retained"},
        {"feature": "loan_intent", "encoding": "One-hot; all observed categories retained"},
        {"feature": TARGET, "encoding": "Target only; excluded from model inputs"},
    ])
    save_table(encoding, "encoding", "Feature encoding")
    x.to_csv(OUTPUT_DIR / "encoded_features.csv", index=False)
    logger.info("[EDA] Fitting descriptive RandomForest on %s encoded features", x.shape[1])
    model = RandomForestClassifier(n_estimators=150, min_samples_leaf=5, random_state=42, n_jobs=-1)
    model.fit(x, data[TARGET])
    detailed = pd.DataFrame({"encoded_feature": x.columns, "importance": model.feature_importances_})
    detailed["feature"] = detailed.encoded_feature.map(groups)
    detailed.sort_values("importance", ascending=False).to_csv(OUTPUT_DIR / "encoded_feature_importance.csv", index=False)
    importance = detailed.groupby("feature", as_index=False).importance.sum().sort_values("importance", ascending=False)
    save_table(importance, "feature_importance", "RandomForest impurity importance (grouped by original feature)")
    fig, ax = plt.subplots(figsize=(11, 7))
    ax.barh(importance.feature.map(LABELS).iloc[::-1], importance.importance.iloc[::-1], color="#357ca5")
    ax.set_xlabel("Share of total impurity reduction")
    top = importance.iloc[0]
    save_chart(fig, "feature_importance", "Descriptive RandomForest feature importance",
               f"{LABELS[top.feature]} ranks first ({top.importance:.1%} of total impurity importance); "
               "one-hot columns are summed back to their original feature. This is a full-data descriptive fit, "
               "not a held-out accuracy result or a causal ranking; impurity importance can favor features with many distinct values.")

    intro = (f"Analysis of {len(data):,} cleaned loans; observed default rate {data[TARGET].mean():.2%}. "
             "Plots use unscaled data. Missing numeric values were median-imputed before EDA, "
             "which can create peaks and change correlations. No predictive performance is claimed.")
    interpretations = "\n\n".join(f"{title}\n{note}" for _, title, note in charts)
    (OUTPUT_DIR / "interpretations.txt").write_text(intro + "\n\n" + interpretations)
    create_markdown_artifact(key="eda-summary", description="EDA findings and interpretation limits",
                             markdown="## EDA findings\n\n" + intro + "\n\n" +
                             "\n\n".join(f"### {title}\n{note}" for _, title, note in charts))
    body = [f"<h1>Credit risk: exploratory analysis</h1><p>{escape(intro)}</p>"]
    for name, title, note in charts:
        body.append(f'<section><h2>{escape(title)}</h2><img src="{name}.png" alt="{escape(title)}">'
                    f'<p>{escape(note)}</p></section>')
    for title, table in tables:
        body.append(f"<h2>{escape(title)}</h2>{table.round(4).to_html(index=False, border=0)}")
    (OUTPUT_DIR / "report.html").write_text(
        '<!doctype html><html lang="en"><meta charset="utf-8"><title>Credit risk EDA</title>'
        '<style>body{font:16px system-ui;max-width:1100px;margin:40px auto;padding:0 24px;color:#243746}'
        'p{line-height:1.6}img{width:100%}section{margin-bottom:50px}table{font-size:12px;border-collapse:collapse}'
        'td,th{padding:7px;border-bottom:1px solid #ddd}</style><body>' + "\n".join(body) + '</body></html>')
    logger.info("[EDA] Saved %s charts, tables and report to %s", len(charts), OUTPUT_DIR)
