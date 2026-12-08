import pytest
from src.risk_engine import (
    assign_risk_tier,
    clean_days_employed,
    compute_borrower_ecl,
    compute_composite_bureau_score,
    compute_portfolio_ecl,
    compute_psi,
)


def test_clean_days_employed_removes_sentinel():
    assert clean_days_employed(365243) is None
    assert clean_days_employed(None) is None
    assert clean_days_employed(-1450) == -1450


def test_composite_bureau_score_handles_partial_nulls():
    assert compute_composite_bureau_score(0.20, 0.40, 0.60) == 0.4000
    assert compute_composite_bureau_score(None, 0.30, 0.50) == 0.4000
    assert compute_composite_bureau_score(None, None, None) is None


def test_assign_risk_tier_boundaries():
    assert assign_risk_tier(0.25, 0.15) == "Critical Risk"
    assert assign_risk_tier(0.75, 0.50) == "Critical Risk"
    assert assign_risk_tier(0.40, 0.15) == "High Risk"
    assert assign_risk_tier(0.75, 0.35) == "High Risk"
    assert assign_risk_tier(0.55, 0.15) == "Medium Risk"
    assert assign_risk_tier(0.75, 0.25) == "Medium Risk"
    assert assign_risk_tier(0.72, 0.12) == "Low Risk"


def test_borrower_and_portfolio_ecl_exposure_weighting():
    # Borrower A: large loan, low PD; Borrower B: small loan, high PD
    ecl_a = compute_borrower_ecl(ead=1_000_000, pd=0.03, lgd=0.45)
    ecl_b = compute_borrower_ecl(ead=100_000, pd=0.20, lgd=0.45)
    assert ecl_a == 13500.0
    assert ecl_b == 9000.0
    assert compute_portfolio_ecl([(1_000_000, 0.03, 0.45), (100_000, 0.20, 0.45)]) == 22500.0


def test_psi_stability_calculation():
    assert compute_psi([0.25, 0.25, 0.25, 0.25], [0.25, 0.25, 0.25, 0.25]) == 0.0
    assert compute_psi([0.12, 0.26, 0.41, 0.21], [0.125, 0.255, 0.412, 0.208]) < 0.01
    with pytest.raises(ValueError):
        compute_psi([0.5, 0.5], [1.0])