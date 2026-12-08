# Credit Risk Lakehouse (Databricks Unity Catalog + PySpark)

[![Live Underwriting Simulator](https://img.shields.io/badge/Live_Simulator-GitHub_Pages-38bdf8?style=flat-square)](https://ashutoshtembhekar.github.io/credit-risk-lakehouse/)
[![Databricks Connect](https://img.shields.io/badge/Databricks_Connect-19.1_Serverless_v6-FF3621?style=flat-square)](https://docs.databricks.com/)
[![Pytest Suite](https://img.shields.io/badge/Pytest_Suite-5_Unit_%2B_6_Integration-22c55e?style=flat-square)](tests/)
[![License: MIT](https://img.shields.io/badge/License-MIT-22c55e?style=flat-square)](LICENSE)

An end-to-end Medallion credit underwriting, out-of-sample stability benchmarking, and macroeconomic stress-testing lakehouse built on **Databricks Serverless Compute (v6)**, **Unity Catalog**, and **Databricks Connect**, processing **171,202** labeled training applications (`$102.57B` EAD) and **61,500** unlabeled out-of-sample test applications.

> **Interactive Underwriting, Out-of-Sample & Macro Stress Simulator:** [https://ashutoshtembhekar.github.io/credit-risk-lakehouse/](https://ashutoshtembhekar.github.io/credit-risk-lakehouse/)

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

    subgraph SILVER["Silver Layer — Cleansing, Ratios & Frozen PD Calibration (02_silver_risk_features.py)"]
        S1["workspace.default.silver_credit_applicants (171,202)<br/>• Cleans DAYS_EMPLOYED == 365243 sentinel anomaly<br/>• Engineers Credit-to-Income, DTI, LTV & Composite Bureau Score<br/>• Calibrates empirical tier PD & borrower-level ECL (EADᵢ × PDᵢ × LGD)<br/>• Assigns deterministic hash cohorts (Cohort-01 to Cohort-08)"]
        S2["workspace.default.silver_credit_test_applicants (61,500)<br/>• Applies identical Silver feature & tier logic out-of-sample<br/>• Scores borrowers using frozen training PD calibration (zero leakage)"]
    end

    subgraph GOLD["Gold Layer — Portfolio KPIs & Governance (03_gold_portfolio_kpis.py)"]
        G1["gold_risk_tier_summary<br/>(Observed Default Rate vs. Calibrated PD & Borrower-Level ECL)"]
        G2["gold_segment_performance<br/>(Income Type × Education × Age Band)"]
        G3["gold_high_risk_watchlist<br/>(Top 5,000 Critical Risk Exposure Borrowers)"]
        G4["gold_test_distribution_benchmark<br/>(Train vs. Out-of-Sample Test Tier Shares & Bureau PSI)"]
        G5["gold_cohort_stability<br/>(Synthetic Hash Cohort Monotonicity & PSI Check)"]
        G6["gold_macro_stress_scenarios<br/>(Borrower-Level ∑ EADᵢ × Stressed PDᵢ × LGDᵢ)"]
    end

    subgraph QA["Quality Assurance & Web Showcase"]
        T1["tests/test_unit_risk_engine.py (5 Offline Unit Tests)<br/>tests/test_databricks_integration.py (6 Live UC Tests)"]
        W1["docs/index.html<br/>(GitHub Pages Underwriting & Stress Simulator)"]
    end

    RAW1 --> B1
    RAW2 --> B2
    B1 --> S1
    B2 --> S2
    S1 -.->|Frozen Tier PD| S2
    S1 --> G1
    S1 --> G2
    S1 --> G3
    S1 --> G4
    S2 --> G4
    S1 --> G5
    S1 --> G6
    S1 & S2 & G1 & G4 & G5 & G6 --> T1
    G1 & G4 & G5 & G6 -.-> W1
```

---

## Portfolio Risk Findings (Borrower-Level ECL)

Borrower-level Expected Credit Loss is computed at the individual loan level as $\text{ECL} = \sum_i \text{EAD}_i \times \text{PD}_i \times \text{LGD}_i$ using empirical segment-calibrated PD (`calibrated_pd`) and a standard **45.0% Basel unsecured retail LGD** benchmark, explicitly separating **Observed Default Rate** from **Calibrated PD**:

| Risk Tier | Applicants | Share of Book | Observed Default Rate | Calibrated PD | Total Exposure | Realized Default Exposure | Expected Credit Loss (∑ EADᵢ × PDᵢ × 45%) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **Critical Risk** | 20,580 | 12.02% | **20.00%** | 20.00% | $11,118.88M | $2,089.52M | **$1,000.70M** |
| **High Risk** | 44,148 | 25.79% | **10.56%** | 10.56% | $26,705.74M | $2,632.84M | **$1,271.77M** |
| **Medium Risk** | 70,672 | 41.28% | **5.60%** | 5.60% | $44,736.51M | $2,360.13M | **$1,127.44M** |
| **Low Risk** | 35,802 | 20.91% | **3.04%** | 3.04% | $20,012.80M | $592.23M | **$273.81M** |
| **Total Portfolio** | **171,202** | **100.00%** | **7.94%** | **7.94%** | **$102,573.93M** | **$7,674.72M** | **$3,673.72M** |

---

## Model Validation, Out-of-Sample Benchmark & Stress Testing

### 1. Out-of-Sample `test.csv` Population Benchmark (`gold_test_distribution_benchmark`)
Processing all **61,500** unlabeled out-of-sample applications through the identical Silver pipeline and frozen training PD calibration confirms stable bureau score distributions (**Train vs. Test Bureau Score PSI = `0.00525`**, well under the `0.10` drift threshold), while surfacing a **+1.83 percentage point** shift toward `Critical Risk` applications in the holdout population:

| Risk Tier | Train Applicants | Train Share | Test Applicants | Test Share | Share Delta | Test Projected ECL (45% LGD) | Train vs. Test Bureau PSI |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **Medium Risk** | 70,672 | 41.28% | 24,556 | 39.93% | -1.35 pp | $301.04M | 0.00525 |
| **High Risk** | 44,148 | 25.79% | 16,339 | 26.57% | +0.78 pp | $467.65M | 0.00525 |
| **Low Risk** | 35,802 | 20.91% | 12,088 | 19.66% | -1.25 pp | $92.12M | 0.00525 |
| **Critical Risk** | 20,580 | 12.02% | 8,517 | 13.85% | +1.83 pp | $418.83M | 0.00525 |

### 2. Synthetic Cohort Stability Segmentation (`gold_cohort_stability`)
> **Methodology Note:** Because Home Credit's anonymized dataset does not contain loan origination dates, borrowers are partitioned into 8 deterministic slices (`Cohort-01` through `Cohort-08` via `hash(SK_ID_CURR) mod 8`) to verify cross-slice PD monotonicity and feature stability—not temporal vintage backtesting.

Across all 8 synthetic partitions, composite bureau score PSI remains `< 0.001` (`0.00000` to `0.00072`) and the `Critical > High > Medium > Low` default gradient holds monotonically (`is_monotonic_gradient = true`) in every slice.

### 3. Macroeconomic Stress Scenarios (`gold_macro_stress_scenarios`)
Quantifies borrower-level capital reserve sensitivity ($\sum_i \text{EAD}_i \times \min(\text{PD}_i \times m, 1) \times \text{LGD}_{\text{stress}}$) across Basel/CCAR downturn shocks:

| Macro Regime | PD Shock Multiplier | Assumed LGD | Portfolio EAD | Portfolio Expected Credit Loss (ECL) | Incremental Loss Buffer |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **Baseline (Current Cycle)** | 1.00x | 45.0% | $102,572.13M | **$3,673.72M** | — |
| **Moderate Downturn** | 1.25x (+25% PD) | 55.0% | $102,572.13M | **$5,612.63M** | +$1,938.91M (+52.8%) |
| **Severe Recession** | 1.60x (+60% PD) | 65.0% | $102,572.13M | **$8,498.37M** | +$4,824.65M (+131.3%) |

---

## Project Structure

```mermaid
flowchart LR
    ROOT["credit-risk-lakehouse/"]
    ROOT --> CFG["Root Config & Infra<br/>• databricks.yml (Parameterized host)<br/>• Dockerfile & docker-compose.yml<br/>• pyproject.toml & LICENSE"]
    ROOT --> SRC["src/<br/>• __init__.py<br/>• risk_engine.py (Offline scoring, ECL & PSI)"]
    ROOT --> NB["notebooks/<br/>• 01_bronze_ingestion.py<br/>• 02_silver_risk_features.py<br/>• 03_gold_portfolio_kpis.py"]
    ROOT --> TESTS["tests/<br/>• test_unit_risk_engine.py (5 offline unit tests)<br/>• test_databricks_integration.py (6 live UC tests)"]
    ROOT --> DOCS["docs/<br/>• index.html (GitHub Pages Simulator)"]
```

---

## Quickstart

### 1. Run Offline Unit Tests (No Databricks Credentials Required)
```bash
uv sync
uv run pytest -m "not integration" -v
```

### 2. Run Medallion ETL & Full Databricks Integration Suite
```bash
# Optional: set workspace host for Databricks Asset Bundle deployment
export BUNDLE_VAR_databricks_host="https://<your-workspace>.cloud.databricks.com"

# Execute Medallion pipeline on Databricks Serverless Compute
uv run python notebooks/01_bronze_ingestion.py
uv run python notebooks/02_silver_risk_features.py
uv run python notebooks/03_gold_portfolio_kpis.py

# Run all 11 tests (5 offline unit + 6 live Unity Catalog integration tests)
uv run pytest -v
```

### 3. Containerized Execution (Docker Compose)
```bash
# Preview the interactive simulator at http://localhost:8080
docker compose up simulator-preview

# Run the remote Databricks Connect pytest suite inside Docker
docker compose run --rm risk-tests
```

---

## Author

**Ashutosh Dhananjay Tembhekar**
* GitHub: [@AshutoshTembhekar](https://github.com/AshutoshTembhekar)

---

## License

This project is licensed under the **MIT License** — see the [LICENSE](LICENSE) file for details.