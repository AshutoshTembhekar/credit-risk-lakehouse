from __future__ import annotations

import math
from typing import Iterable, Sequence

TIER_BASE_PD = {
    "Critical Risk": 0.2000,
    "High Risk": 0.1056,
    "Medium Risk": 0.0560,
    "Low Risk": 0.0304,
}


def clean_days_employed(days_employed: int | None) -> int | None:
    """Replace Home Credit's 365243 'pensioner/unemployed' sentinel with None."""
    if days_employed is None or days_employed == 365243:
        return None
    return int(days_employed)


def compute_composite_bureau_score(ext1: float | None, ext2: float | None, ext3: float | None) -> float | None:
    """Compute mean across available external credit bureau scores (EXT_SOURCE_1..3)."""
    vals = [float(v) for v in (ext1, ext2, ext3) if v is not None and not math.isnan(float(v))]
    if not vals:
        return None
    return round(sum(vals) / len(vals), 4)


def assign_risk_tier(ext_source_mean: float | None, annuity_to_income_ratio: float | None) -> str:
    """Classify borrower into 4 standardized underwriting tiers."""
    score = ext_source_mean if ext_source_mean is not None else 0.50
    dti = annuity_to_income_ratio if annuity_to_income_ratio is not None else 0.0

    if score < 0.30 or dti > 0.45:
        return "Critical Risk"
    if score < 0.45 or dti > 0.32:
        return "High Risk"
    if score < 0.60 or dti > 0.20:
        return "Medium Risk"
    return "Low Risk"


def compute_borrower_ecl(ead: float, pd: float, lgd: float = 0.45) -> float:
    """Borrower-level Expected Credit Loss: ECL_i = EAD_i * PD_i * LGD_i."""
    bounded_pd = min(max(pd, 0.0), 1.0)
    bounded_lgd = min(max(lgd, 0.0), 1.0)
    return round(max(ead, 0.0) * bounded_pd * bounded_lgd, 2)


def compute_portfolio_ecl(records: Iterable[tuple[float, float, float]]) -> float:
    """Aggregate sum_i (EAD_i * PD_i * LGD_i) across individual borrower exposures."""
    return round(sum(compute_borrower_ecl(ead, pd, lgd) for ead, pd, lgd in records), 2)


def compute_psi(expected_shares: Sequence[float], actual_shares: Sequence[float], eps: float = 1e-6) -> float:
    """Population Stability Index: sum((actual - expected) * ln(actual / expected))."""
    if len(expected_shares) != len(actual_shares):
        raise ValueError("expected_shares and actual_shares must have equal length")
    psi = 0.0
    for exp_p, act_p in zip(expected_shares, actual_shares):
        e = max(float(exp_p), eps)
        a = max(float(act_p), eps)
        psi += (a - e) * math.log(a / e)
    return round(psi, 5)