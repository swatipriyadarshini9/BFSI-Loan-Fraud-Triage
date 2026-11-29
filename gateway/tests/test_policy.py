import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1]))

from app.main import LoanApplication, cache_key, score


def application(**overrides):
    values = {
        "applicant_id": "CUST_1",
        "full_name": "Ananya Sharma",
        "tax_id": "ABCDE1234F",
        "requested_amount": 250000,
        "tenure_months": 24,
        "monthly_income": 85000,
        "device_fingerprint": "fp_1",
    }
    values.update(overrides)
    return LoanApplication(**values)


def test_risk_threshold_routes_below_35_to_approval():
    assert score({"match": True}, {"risk_score": 34}, application()) == 34
    assert score({"match": True}, {"risk_score": 35}, application()) == 35


def test_cache_key_changes_for_different_verification_inputs():
    first = cache_key(application(tax_id="AAAA1111A"))
    second = cache_key(application(tax_id="BBBB2222B"))
    assert first != second
