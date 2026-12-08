# Credit Risk Lakehouse
### End-to-End Credit Underwriting & Portfolio Risk Analytics on Databricks

An end-to-end credit-risk lakehouse built using **Databricks, Unity Catalog, Delta Lake and PySpark**. The project implements a Medallion data architecture to process borrower applications, engineer financial risk indicators, calibrate risk tiers, estimate Expected Credit Loss (ECL), benchmark an unlabeled out-of-sample population, and explore macroeconomic stress scenarios.

The pipeline processes **171,202 labeled training applications** representing approximately **$102.57 billion in Exposure at Default (EAD)**, alongside **61,500 unlabeled out-of-sample applications**.

It also includes an interactive browser-based underwriting and portfolio stress simulator.

**[Explore the Interactive Underwriting & Stress Simulator](https://ashutoshtembhekar.github.io/credit-risk-lakehouse/)**

---

## Project Overview

Credit-risk analysis requires more than assigning a risk label to an individual borrower. Financial institutions also need to understand portfolio exposure, identify concentrations of risk, estimate potential losses and assess how changing economic conditions could affect their lending book.

This project explores that workflow through a Databricks-based lakehouse.

The implementation combines:

- Medallion architecture for structured data processing.
- PySpark transformations and financial feature engineering.
- Borrower-level risk-tier assignment and PD calibration.
- Portfolio-level exposure and Expected Credit Loss analysis.
- Out-of-sample population benchmarking.
- Synthetic cohort stability analysis.
- Macroeconomic stress scenario modelling.
- An interactive underwriting simulator.
- Automated unit and Databricks integration tests.

The objective is to demonstrate how a structured data pipeline can transform raw borrower records into reusable financial risk analytics.

## Key Project Metrics

| Metric | Result |
|---|---:|
| Labeled training applications | 171,202 |
| Unlabeled test applications | 61,500 |
| Total training EAD | $102.57B |
| Observed training default rate | 7.94% |
| Training portfolio ECL | $3.67B |
| Risk tiers | 4 |
| Offline unit tests | 5 |
| Databricks integration tests | 6 |

*Financial values are derived from the processed project dataset and stated modelling assumptions. ECL is an analytical estimate, not a regulatory capital or accounting provision.*

---

## 1. Technology Stack

| Category | Technologies |
|---|---|
| Cloud Data Platform | Databricks |
| Data Processing | PySpark, Python |
| Lakehouse Storage | Delta Lake |
| Data Governance | Unity Catalog |
| Compute | Databricks Serverless Compute |
| Local Development | Databricks Connect |
| Dependency Management | uv |
| Testing | Pytest |
| Containerization | Docker, Docker Compose |
| Deployment Configuration | Databricks Asset Bundles |
| Interactive Application | HTML, CSS, JavaScript |
| Hosting | GitHub Pages |

---

## 2. Lakehouse Architecture

The project follows the Medallion architecture, separating raw ingestion, transformation and analytical outputs into distinct layers.

### Architecture Diagram

```mermaid
flowchart TD
    A["Source Data<br/>train.csv — 171,202 rows<br/>test.csv — 61,500 rows"]
    
    subgraph UC["Databricks Unity Catalog"]
        B1["Bronze Training Table"]
        B2["Bronze Test Table"]
        
        subgraph SILVER["Silver Layer — PySpark Transformations"]
            C1["Training Applicant Features"]
            C2["Test Applicant Features"]
            C3["Frozen Training PD Calibration"]
        end
        
        subgraph GOLD["Gold Layer — Portfolio Analytics"]
            D1["Risk Tier Summary"]
            D2["Segment Performance"]
            D3["High-Risk Watchlist"]
            D4["Train vs Test Benchmark"]
            D5["Synthetic Cohort Stability"]
            D6["Macroeconomic Stress Scenarios"]
        end
    end
    
    subgraph QA["Quality Assurance"]
        E1["Offline Unit Tests"]
        E2["Databricks Integration Tests"]
    end
    
    subgraph APP["Interactive Application"]
        F1["Underwriting Simulator"]
        F2["Portfolio Risk Dashboard"]
        F3["Stress Scenario Explorer"]
    end

    A --> B1
    A --> B2
    B1 --> C1
    B2 --> C2
    C1 --> C3
    C3 -. "Frozen calibration" .-> C2
    
    C1 --> D1
    C1 --> D2
    C1 --> D3
    C1 --> D4
    C2 --> D4
    C1 --> D5
    C1 --> D6
    
    C1 --> E1
    C2 --> E1
    D1 --> E2
    D4 --> E2
    D5 --> E2
    D6 --> E2
    
    D1 --> F1
    D4 --> F2
    D6 --> F3
```

### Bronze Layer — Raw Ingestion

The Bronze layer ingests the source application datasets into Delta tables registered in Unity Catalog.

**Training data**
- 171,202 labeled borrower applications.
- 36 source columns.
- Contains the target default indicator.

**Test data**
- 61,500 unlabeled borrower applications.
- 35 source columns.
- Processed separately from the labeled training population.

Tables:

- `workspace.default.bronze_credit_train`
- `workspace.default.bronze_credit_test`

### Silver Layer — Data Quality & Feature Engineering

The Silver layer applies consistent transformations to the training and test populations.

Key operations include:

- Handling anomalous employment-day values, including the `365243` sentinel.
- Cleaning and standardizing borrower attributes.
- Engineering financial ratios and credit-risk indicators.
- Assigning underwriting risk tiers.
- Applying the training-derived PD calibration to the out-of-sample test population.

Engineered indicators include:

| Feature | Purpose |
|---|---|
| Credit-to-Income | Measures credit exposure relative to borrower income |
| Debt-to-Income (DTI) | Evaluates borrower debt burden |
| Loan-to-Value (LTV) | Measures loan exposure relative to collateral value |
| Composite Bureau Score | Combines credit-related indicators into a risk-oriented score |

The training population is used to establish the empirical risk-tier PD calibration. The resulting calibration is frozen and applied to the unlabeled test population, avoiding recalibration using the test distribution.

### Gold Layer — Portfolio Analytics

The Gold layer produces reusable analytical tables for portfolio reporting and risk exploration.

| Gold Table | Purpose |
|---|---|
| `gold_risk_tier_summary` | Risk-tier exposure, observed default rate, calibrated PD and ECL |
| `gold_segment_performance` | Risk distribution across borrower segments |
| `gold_high_risk_watchlist` | High-risk borrower exposure monitoring |
| `gold_test_distribution_benchmark` | Training versus test population comparison |
| `gold_cohort_stability` | Stability analysis across deterministic synthetic partitions |
| `gold_macro_stress_scenarios` | Portfolio loss sensitivity under assumed economic shocks |

---

## 3. Credit Risk Methodology

### Risk Tier Segmentation

Borrowers are grouped into four underwriting risk categories:

- Critical Risk
- High Risk
- Medium Risk
- Low Risk

The tier-level analysis compares borrower counts, exposure, observed default rates and calibrated PD.

The training population demonstrates a decreasing observed default-rate gradient across the four tiers.

### Portfolio Risk Findings

The following results are calculated from the labeled training population.

| Risk Tier | Applicants | Portfolio Share | Observed Default Rate | Calibrated PD |
|---|---:|---:|---:|---:|
| Critical Risk | 20,580 | 12.02% | 20.00% | 20.00% |
| High Risk | 44,148 | 25.79% | 10.56% | 10.56% |
| Medium Risk | 70,672 | 41.28% | 5.60% | 5.60% |
| Low Risk | 35,802 | 20.91% | 3.04% | 3.04% |
| **Total** | **171,202** | **100.00%** | **7.94%** | **7.94%** |

The Critical Risk tier represents approximately 12% of applications but contributes a disproportionately high observed default rate.

This demonstrates the importance of evaluating risk concentration rather than relying exclusively on portfolio-wide averages.

### Exposure at Default (EAD)

Exposure at Default represents the estimated outstanding exposure associated with borrower applications in the analyzed portfolio.

| Risk Tier | Total Exposure |
|---|---:|
| Critical Risk | $11,118.88M |
| High Risk | $26,705.74M |
| Medium Risk | $44,736.51M |
| Low Risk | $20,012.80M |
| **Total** | **$102,573.93M** |

---

## 4. Expected Credit Loss (ECL)

The project estimates Expected Credit Loss at the borrower level using:

\[
ECL = \sum_{i=1}^{n} EAD_i \times PD_i \times LGD_i
\]

Where:

- **EAD:** Exposure at Default for borrower \(i\).
- **PD:** Calibrated Probability of Default for borrower \(i\).
- **LGD:** Assumed Loss Given Default.
- **ECL:** Expected Credit Loss.

The baseline analysis uses an assumed LGD of **45%**.

The training PD calibration is derived empirically from the labeled training population's risk tiers. It is not a separately trained forward-looking default prediction model.

### Estimated Portfolio ECL

| Risk Tier | Expected Credit Loss |
|---|---:|
| Critical Risk | $1,000.70M |
| High Risk | $1,271.77M |
| Medium Risk | $1,127.44M |
| Low Risk | $273.81M |
| **Total Portfolio** | **$3,673.72M** |

The estimates are intended for analytical comparison and scenario exploration. They should not be interpreted as a validated IFRS 9 or regulatory capital calculation.

---

## 5. Out-of-Sample Population Benchmarking

The unlabeled test population contains 61,500 applications.

It is processed through the same Silver transformation logic used for training data. The training-derived PD calibration is then applied without recalibration on the test population.

This allows the project to compare risk-tier distribution and feature stability without using test outcomes that are not available.

### Training vs Test Risk Distribution

| Risk Tier | Training Share | Test Share | Difference |
|---|---:|---:|---:|
| Critical Risk | 12.02% | 13.85% | +1.83 pp |
| High Risk | 25.79% | 26.57% | +0.78 pp |
| Medium Risk | 41.28% | 39.93% | -1.35 pp |
| Low Risk | 20.91% | 19.66% | -1.25 pp |

### Population Stability Index (PSI)

The project compares the composite bureau-score distribution between training and test populations.

**Observed PSI: 0.00525**

This indicates a small distributional difference for the measured feature under the selected binning methodology.

PSI is a distribution comparison metric. It does not establish predictive accuracy or guarantee that the model will perform equally well on unseen outcomes.

Because the test population is unlabeled, actual test default rates and predictive performance cannot be calculated from this benchmark.

---

## 6. Synthetic Cohort Stability Analysis

The source dataset does not provide genuine loan origination dates.

To examine consistency across borrower partitions, the project creates eight deterministic cohorts using a hash of the borrower identifier.

The analysis evaluates:

- Composite bureau-score distribution stability.
- Risk-tier default-rate ordering.
- Consistency of the observed risk gradient across partitions.

Across the eight synthetic partitions, bureau-score PSI remains below 0.001.

The Critical → High → Medium → Low default-rate gradient remains monotonic across the reported partitions.

**Methodological limitation:** These are deterministic synthetic partitions, not chronological lending vintages. They cannot be used to claim temporal backtesting, vintage performance or real-world portfolio stability over time.

---

## 7. Macroeconomic Stress Testing

The project evaluates how portfolio ECL changes under hypothetical economic stress assumptions.

The scenarios apply different PD multipliers and LGD assumptions to borrower-level exposure.

The stressed calculation is:

\[
ECL_{stress} =
\sum_i EAD_i \times \min(PD_i \times m, 1) \times LGD_{stress}
\]

Where:

- \(m\) is the assumed PD shock multiplier.
- \(LGD_{stress}\) is the scenario-specific LGD.
- PD is capped at 100%.

### Scenario Results

| Scenario | PD Multiplier | Assumed LGD | Estimated ECL | Incremental Loss |
|---|---:|---:|---:|---:|
| Baseline | 1.00x | 45% | $3,673.72M | — |
| Moderate Downturn | 1.25x | 55% | $5,612.63M | +$1,938.91M |
| Severe Recession | 1.60x | 65% | $8,498.37M | +$4,824.65M |

The stress scenarios illustrate the sensitivity of estimated portfolio losses to changes in default probability and loss severity.

These are hypothetical analytical scenarios, not forecasts or formally calibrated regulatory stress tests.

---

## 8. Interactive Underwriting & Stress Simulator

The project includes a browser-based application hosted through GitHub Pages.

**[Launch the Interactive Simulator](https://ashutoshtembhekar.github.io/credit-risk-lakehouse/)**

The application provides an accessible interface for exploring the analytical outputs.

Key capabilities include:

- Portfolio-level risk indicators.
- Borrower risk-tier distribution.
- Exposure and Expected Credit Loss summaries.
- Training versus test population comparisons.
- Synthetic cohort stability results.
- Macroeconomic stress scenarios.
- Interactive borrower-level underwriting inputs.

The simulator connects the data engineering outputs with a practical interface for exploring credit-risk scenarios.

---

## 9. Testing & Quality Assurance

The project uses Pytest to validate core risk-engine calculations and Databricks integration outputs.

### Test Coverage

| Test Suite | Tests | Execution |
|---|---:|---|
| Offline risk-engine unit tests | 5 | Local environment |
| Databricks integration tests | 6 | Connected Databricks workspace |
| **Total** | **11** | Combined suite |

### Offline Unit Tests

The offline tests validate core analytical functions without requiring Databricks credentials.

### Databricks Integration Tests

The integration tests validate the availability and expected properties of the processed Unity Catalog tables.

These tests require a configured Databricks workspace and successfully executed pipeline.

The test suite is designed to check both isolated analytical logic and integration with the lakehouse environment.

---

## 10. Repository Structure

The repository separates infrastructure configuration, PySpark pipeline notebooks, reusable risk-engine functions, automated tests and the interactive application.

```mermaid
flowchart TD
    ROOT["credit-risk-lakehouse/"]

    ROOT --> CFG["Configuration & Infrastructure"]
    ROOT --> NB["notebooks/"]
    ROOT --> SRC["src/"]
    ROOT --> TESTS["tests/"]
    ROOT --> DOCS["docs/"]

    CFG --> DB["databricks.yml"]
    CFG --> DOCKER["Dockerfile"]
    CFG --> COMPOSE["docker-compose.yml"]
    CFG --> PYPROJECT["pyproject.toml"]
    CFG --> LOCK["uv.lock"]
    CFG --> IGNORE[".gitignore"]
    CFG --> LICENSE["LICENSE"]

    NB --> N1["01_bronze_ingestion.py"]
    NB --> N2["02_silver_risk_features.py"]
    NB --> N3["03_gold_portfolio_kpis.py"]

    SRC --> S1["__init__.py"]
    SRC --> S2["risk_engine.py"]

    TESTS --> T1["test_unit_risk_engine.py"]
    TESTS --> T2["test_databricks_integration.py"]

    DOCS --> D1["index.html"]

    ROOT --> README["README.md"]
```

### Directory Responsibilities

| Directory / File | Responsibility |
|---|---|
| `notebooks/` | Bronze, Silver and Gold pipeline execution |
| `src/` | Reusable risk-engine calculations |
| `tests/` | Offline unit tests and Databricks integration tests |
| `docs/` | Interactive simulator hosted on GitHub Pages |
| `databricks.yml` | Databricks Asset Bundle configuration |
| `Dockerfile` | Container image configuration |
| `docker-compose.yml` | Containerized simulator and test workflows |
| `pyproject.toml` | Project dependencies and configuration |
| `uv.lock` | Locked dependency versions |

---

## 11. Installation & Execution

### Prerequisites

- Python environment supported by the project configuration.
- [uv](https://docs.astral.sh/uv/)
- Docker and Docker Compose (for containerized workflows).
- Databricks workspace with Unity Catalog access.
- Databricks Connect configuration for integration execution.
- Source CSV files mounted in the configured Unity Catalog Volume.

### Step 1 — Clone the Repository

```bash
git clone https://github.com/AshutoshTembhekar/credit-risk-lakehouse.git

cd credit-risk-lakehouse
```

### Step 2 — Install Dependencies

```bash
uv sync
```

### Step 3 — Run Offline Unit Tests

```bash
uv run pytest -m "not integration" -v
```

This executes the five offline risk-engine unit tests without requiring Databricks credentials.

### Step 4 — Configure Databricks

Configure the workspace connection and required authentication using your Databricks environment.

For Asset Bundle deployment, set the workspace host:

```bash
export BUNDLE_VAR_databricks_host="https://<your-workspace>.cloud.databricks.com"
```

Ensure the source datasets are available in the Unity Catalog Volume expected by the ingestion notebook.

### Step 5 — Execute the Medallion Pipeline

Run the notebooks in sequence:

```bash
uv run python notebooks/01_bronze_ingestion.py

uv run python notebooks/02_silver_risk_features.py

uv run python notebooks/03_gold_portfolio_kpis.py
```

The pipeline creates the Bronze, Silver and Gold Delta tables in Unity Catalog.

### Step 6 — Run the Full Test Suite

```bash
uv run pytest -v
```

The full suite includes offline unit tests and Databricks integration tests. The integration tests require an accessible workspace and populated tables.

### Step 7 — Run the Simulator with Docker

```bash
docker compose up simulator-preview
```

Open the local preview at:

```text
http://localhost:8080
```

To execute the Databricks-connected test workflow in Docker:

```bash
docker compose run --rm risk-tests
```

---

## 12. Key Analytical Considerations & Limitations

The results should be interpreted in the context of the following assumptions and data constraints.

1. **PD Calibration:** The project uses empirical training-population default rates by risk tier. These are not independently trained forward-looking PD estimates.

2. **ECL Assumptions:** The baseline analysis uses a fixed 45% LGD assumption. Stress scenarios use explicitly specified alternative LGD assumptions.

3. **Unlabeled Test Population:** The test dataset does not contain observed default outcomes. The out-of-sample benchmark therefore compares population distributions and projected risk, not realized test performance.

4. **Synthetic Cohorts:** Hash-based cohorts are used for deterministic partition stability analysis. They are not chronological vintages and cannot establish temporal model stability.

5. **PSI Interpretation:** PSI evaluates distributional differences under the selected binning methodology. It does not prove model accuracy or eliminate all forms of data drift.

6. **Stress Testing:** Macroeconomic scenarios are hypothetical sensitivity assumptions. They should not be interpreted as official regulatory stress-test results or forecasts.

7. **Reproducibility:** Full pipeline execution and integration tests require a configured Databricks workspace, Unity Catalog permissions and source data in the expected location.

---

## 13. Future Improvements

Potential extensions include:

- Incorporating genuine origination dates for chronological vintage analysis, if suitable data becomes available.
- Adding independently trained and validated PD models.
- Introducing probability calibration and discrimination metrics where labeled validation data is available.
- Expanding sensitivity analysis across LGD and PD assumptions.
- Adding more detailed feature and population drift monitoring.
- Extending local unit-test coverage for data transformations and risk calculations.
- Automating deployment and scheduled pipeline execution.

---

## Project Takeaway

Credit Risk Lakehouse demonstrates how a structured Databricks lakehouse can support credit underwriting and portfolio-level risk analytics.

The project brings together **data ingestion, distributed processing, financial feature engineering, risk segmentation, Expected Credit Loss estimation, out-of-sample population benchmarking and interactive scenario exploration**.

It represents my continued development in Data Engineering, Python and financial analytics, with an emphasis on connecting technical workflows to practical business questions.

---

## Author

**Ashutosh Dhananjay Tembhekar**

- GitHub: [@AshutoshTembhekar](https://github.com/AshutoshTembhekar)
- Repository: [Credit Risk Lakehouse](https://github.com/AshutoshTembhekar/credit-risk-lakehouse)
- Interactive Simulator: [Launch Application](https://ashutoshtembhekar.github.io/credit-risk-lakehouse/)

## License

This project is licensed under the MIT License. See the [LICENSE](LICENSE) file for details.