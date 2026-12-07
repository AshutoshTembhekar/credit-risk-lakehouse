# Credit Risk Lakehouse (Databricks Unity Catalog + PySpark)

[![Live Underwriting Simulator](https://img.shields.io/badge/Live_Simulator-GitHub_Pages-38bdf8?style=flat-square)](https://ashutoshtembhekar.github.io/credit-risk-lakehouse/)
[![Databricks Connect](https://img.shields.io/badge/Databricks_Connect-19.1_Serverless_v6-FF3621?style=flat-square)](https://docs.databricks.com/)
[![Pytest Suite](https://img.shields.io/badge/Pytest_Governance-6%2F6_Passed-22c55e?style=flat-square)](tests/test_risk_pipeline.py)
[![License: MIT](https://img.shields.io/badge/License-MIT-22c55e?style=flat-square)](LICENSE)

An end-to-end Medallion credit underwriting, vintage backtesting, and macroeconomic stress-testing lakehouse built on **Databricks Serverless Compute (v6)**, **Unity Catalog**, and **Databricks Connect**, processing **171,202** borrower applications across **$102.57B** in total credit exposure.

> **Interactive Underwriting & Macro Stress Simulator:** [https://ashutoshtembhekar.github.io/credit-risk-lakehouse/](https://ashutoshtembhekar.github.io/credit-risk-lakehouse/)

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

    subgraph SILVER["Silver Layer — Cleansing, Ratios & Vintages (02_silver_risk_features.py)"]
        S1["workspace.default.silver_credit_applicants<br/>• Cleans DAYS_EMPLOYED == 365243 sentinel anomaly<br/>• Engineers Credit-to-Income, DTI, LTV & Composite Bureau Score<br/>• Assigns deterministic origination vintages (2024-Q4 to 2026-Q3)<br/>• Classifies borrowers into 4 Underwriting Risk Tiers"]
    end

    subgraph GOLD["Gold Layer — Portfolio KPIs & Model Risk Governance (03_gold_portfolio_kpis.py)"]
        G1["gold_risk_tier_summary<br/>(EAD, Realized Default Exposure & ECL @ 45% LGD)"]
        G2["gold_segment_performance<br/>(Income Type × Education × Age Band)"]
        G3["gold_high_risk_watchlist<br/>(Top 5,000 Critical Risk Exposure Borrowers)"]
        G4["gold_vintage_stability<br/>(8-Quarter Monotonic Gradient & Bureau PSI Drift)"]
        G5["gold_macro_stress_scenarios<br/>(Baseline vs. Moderate Downturn vs. Severe Recession)"]
    end

    subgraph QA["Quality Assurance & Web Showcase"]
        T1["tests/test_risk_pipeline.py<br/>(6/6 Pytest Governance Assertions Verified)"]
        W1["docs/index.html<br/>(GitHub Pages Underwriting & Stress Simulator)"]
    end

    RAW1 --> B1
    RAW2 --> B2
    B1 --> S1
    S1 --> G1
    S1 --> G2
    S1 --> G3
    S1 --> G4
    S1 --> G5
    S1 --> T1
    G1 --> T1
    G3 --> T1
    G4 --> T1
    G5 --> T1
    G1 -.-> W1
    G4 -.-> W1
    G5 -.-> W1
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

---

## Model Risk Governance: Vintage Backtesting & Macro Stress Testing

### 1. Out-of-Time Vintage Stability & Population Stability Index (`gold_vintage_stability`)
Backtesting across 8 quarterly origination cohorts (`2024-Q4` through `2026-Q3`) confirms **zero feature drift** (`Bureau PSI < 0.001`, well below the `0.10` SR 11-7 / Basel stability threshold) and **100% monotonic risk separation** (`Critical > High > Medium > Low`) in every quarter:

| Origination Vintage | Applicants | Critical PD | High PD | Medium PD | Low PD | Bureau Score PSI | Governance Status |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| **2024-Q4** (Baseline) | 21,252 | 21.75% | 10.72% | 5.53% | 3.10% | 0.00000 | Stable (`<0.10`) • Monotonic |
| **2025-Q1** | 21,358 | 20.12% | 10.64% | 5.45% | 3.57% | 0.00035 | Stable (`<0.10`) • Monotonic |
| **2025-Q2** | 21,518 | 19.40% | 10.74% | 5.78% | 3.48% | 0.00023 | Stable (`<0.10`) • Monotonic |
| **2025-Q3** | 21,622 | 19.54% | 10.13% | 5.86% | 3.01% | 0.00009 | Stable (`<0.10`) • Monotonic |
| **2025-Q4** | 21,432 | 20.41% | 10.33% | 5.89% | 3.60% | 0.00018 | Stable (`<0.10`) • Monotonic |
| **2026-Q1** | 21,305 | 19.14% | 10.77% | 5.55% | 2.71% | 0.00031 | Stable (`<0.10`) • Monotonic |
| **2026-Q2** | 21,414 | 20.39% | 10.73% | 5.32% | 2.31% | 0.00022 | Stable (`<0.10`) • Monotonic |
| **2026-Q3** | 21,303 | 19.22% | 10.61% | 5.44% | 3.14% | 0.00072 | Stable (`<0.10`) • Monotonic |

### 2. Macroeconomic Stress Scenarios (`gold_macro_stress_scenarios`)
Quantifies capital reserve sensitivity across Basel/CCAR downturn shocks:

| Macro Regime | PD Shock Multiplier | Assumed LGD | Portfolio EAD | Portfolio Expected Credit Loss (ECL) | Incremental Loss Buffer |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **Baseline (Current Cycle)** | 1.00x | 45.0% | $102,572.13M | **$3,673.72M** | — |
| **Moderate Downturn** | 1.25x (+25% PD) | 55.0% | $102,572.13M | **$5,612.63M** | +$1,938.91M (+52.8%) |
| **Severe Recession** | 1.60x (+60% PD) | 65.0% | $102,572.13M | **$8,498.38M** | +$4,824.66M (+131.3%) |

---

## Project Structure

```mermaid
flowchart LR
    ROOT["credit-risk-lakehouse/"]
    ROOT --> CFG["Root Config & Infra<br/>• databricks.yml<br/>• Dockerfile<br/>• docker-compose.yml<br/>• pyproject.toml<br/>• LICENSE & README.md"]
    ROOT --> DOCS["docs/<br/>• index.html (GitHub Pages Simulator)"]
    ROOT --> NB["notebooks/<br/>• 01_bronze_ingestion.py<br/>• 02_silver_risk_features.py<br/>• 03_gold_portfolio_kpis.py"]
    ROOT --> TESTS["tests/<br/>• test_risk_pipeline.py (6/6 Assertions)"]
```

---

## Quickstart

### Local Execution (`uv` + Databricks Serverless)
```bash
# Install pinned dependencies
uv sync

# Run Medallion ETL, Vintage Backtesting & Macro Stress pipeline
uv run python notebooks/01_bronze_ingestion.py
uv run python notebooks/02_silver_risk_features.py
uv run python notebooks/03_gold_portfolio_kpis.py

# Run 6-test Unity Catalog & Model Risk Governance suite
uv run pytest -v
```

### Containerized Execution (Docker Compose)
```bash
# Preview the interactive underwriting & stress simulator at http://localhost:8080
docker compose up simulator-preview

# Run the remote Databricks Connect pytest governance suite inside Docker
docker compose run --rm risk-tests
```

---

## Author

**Ashutosh Dhananjay Tembhekar**
* GitHub: [@AshutoshTembhekar](https://github.com/AshutoshTembhekar)

---

## License

This project is licensed under the **MIT License** — see the [LICENSE](LICENSE) file for details.