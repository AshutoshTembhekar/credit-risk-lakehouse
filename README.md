# Credit Risk Lakehouse (Databricks Unity Catalog + PySpark)

[![Live Underwriting Simulator](https://img.shields.io/badge/Live_Simulator-GitHub_Pages-38bdf8?style=flat-square)](https://ashutoshtembhekar.github.io/credit-risk-lakehouse/)
[![Databricks Connect](https://img.shields.io/badge/Databricks_Connect-19.1_Serverless_v6-FF3621?style=flat-square)](https://docs.databricks.com/)
[![License: MIT](https://img.shields.io/badge/License-MIT-22c55e?style=flat-square)](LICENSE)

An end-to-end Medallion credit underwriting and portfolio risk lakehouse built on **Databricks Serverless Compute (v6)**, **Unity Catalog**, and **Databricks Connect**, processing **171,202** borrower applications across **$102.57B** in total credit exposure.

> **Interactive Underwriting Simulator:** [https://ashutoshtembhekar.github.io/credit-risk-lakehouse/](https://ashutoshtembhekar.github.io/credit-risk-lakehouse/)

---

## Lakehouse Architecture

```mermaid
flowchart TD
    subgraph UC["Unity Catalog Volume (/Volumes/workspace/default/risk_raw/)"]
        RAW1["train.csv<br/>(171,202 rows | 36 cols)"]
        RAW2["test.csv<br/>(61,500 rows | 35 cols)"]
    end

    subgraph BRONZE["Bronze Layer — Raw Ingestion (01_bronze_ingestion.py)"]
        B1["workspace.default.bronze_credit_train"]
        B2["workspace.default.bronze_credit_test"]
    end

    subgraph SILVER["Silver Layer — Cleansing & Feature Engineering (02_silver_risk_features.py)"]
        S1["workspace.default.silver_credit_applicants<br/>• Cleans DAYS_EMPLOYED == 365243 sentinel anomaly<br/>• Engineers Credit-to-Income, DTI, LTV & Composite Bureau Score<br/>• Classifies borrowers into 4 Underwriting Risk Tiers"]
    end

    subgraph GOLD["Gold Layer — Portfolio KPIs & Watchlist (03_gold_portfolio_kpis.py)"]
        G1["gold_risk_tier_summary<br/>(EAD, Realized Default Exposure & ECL @ 45% LGD)"]
        G2["gold_segment_performance<br/>(Income Type × Education × Age Band)"]
        G3["gold_high_risk_watchlist<br/>(Top 5,000 Critical Risk Exposure Borrowers)"]
    end

    subgraph QA["Quality Assurance & Web Showcase"]
        T1["tests/test_risk_pipeline.py<br/>(4/4 Pytest Assertions Verified)"]
        W1["docs/index.html<br/>(GitHub Pages Underwriting Simulator)"]
    end

    RAW1 --> B1
    RAW2 --> B2
    B1 --> S1
    S1 --> G1
    S1 --> G2
    S1 --> G3
    S1 --> T1
    G1 --> T1
    G3 --> T1
    G1 -.-> W1
    G2 -.-> W1
```

---

## Portfolio Risk Findings

| Risk Tier | Applicants | Share of Book | Observed Default Rate | Total Exposure | Realized Default Exposure | Expected Credit Loss (45% LGD) | Avg DTI | Avg Bureau Score |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **Critical Risk** | 20,580 | 12.02% | **20.00%** | $11,118.88M | $2,089.52M | **$1,000.70M** | 22.11% | 0.2440 |
| **High Risk** | 44,148 | 25.79% | **10.56%** | $26,705.74M | $2,632.84M | **$1,271.77M** | 20.65% | 0.4238 |
| **Medium Risk** | 70,672 | 41.28% | **5.60%** | $44,736.51M | $2,360.13M | **$1,127.44M** | 18.61% | 0.5585 |
| **Low Risk** | 35,802 | 20.91% | **3.04%** | $20,012.80M | $592.23M | **$273.81M** | 12.88% | 0.6735 |
| **Total Portfolio** | **171,202** | **100.00%** | **7.94%** | **$102,573.93M** | **$7,674.72M** | **$3,673.72M** | — | — |

### Key Analytical Takeaways
1. **Risk Concentration:** The **Critical Risk** segment represents only **12.0%** of applicants (`20,580`), yet generates **$2.09B** in realized defaults and **$1.00B** in Expected Credit Loss—nearly matching the entire **Medium Risk** tier (`70,672` applicants).
2. **Monotonic Underwriting Separation:** Default incidence steps down cleanly by ~50% per tier (**20.00% → 10.56% → 5.60% → 3.04%**), validating the composite bureau score + DTI underwriting thresholds.
3. **High-Risk Demographic Pockets:** Young working applicants aged `18–24` with `Secondary / secondary special` education represent the largest concentrated default pocket (**2,801 applicants**, **15.14% default rate**, **$1,070.73M** exposure), while `Working` + `Lower secondary` aged `18–24` reaches **20.00%**.

---

## Project Structure

```mermaid
flowchart LR
    ROOT["credit-risk-lakehouse/"]
    ROOT --> CFG["Root Config & Infra<br/>• databricks.yml<br/>• Dockerfile<br/>• docker-compose.yml<br/>• pyproject.toml<br/>• LICENSE & README.md"]
    ROOT --> DOCS["docs/<br/>• index.html (GitHub Pages Simulator)"]
    ROOT --> NB["notebooks/<br/>• 01_bronze_ingestion.py<br/>• 02_silver_risk_features.py<br/>• 03_gold_portfolio_kpis.py"]
    ROOT --> TESTS["tests/<br/>• test_risk_pipeline.py"]
```

---

## Quickstart

### Local Execution (`uv` + Databricks Serverless)
```bash
# Install pinned dependencies
uv sync

# Run Medallion ETL pipeline on Databricks Serverless compute
uv run python notebooks/01_bronze_ingestion.py
uv run python notebooks/02_silver_risk_features.py
uv run python notebooks/03_gold_portfolio_kpis.py

# Run Unity Catalog data quality & risk assertions
uv run pytest -v
```

### Containerized Execution (Docker Compose)
```bash
# Preview the interactive underwriting simulator locally at http://localhost:8080
docker compose up simulator-preview

# Run the remote Databricks Connect pytest validation suite inside Docker
docker compose run --rm risk-tests
```

---

## Author

**Ashutosh Dhananjay Tembhekar**
* GitHub: [@AshutoshTembhekar](https://github.com/AshutoshTembhekar)

---

## License

This project is licensed under the **MIT License** — see the [LICENSE](LICENSE) file for details.