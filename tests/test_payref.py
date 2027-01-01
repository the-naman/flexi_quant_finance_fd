"""33a: the customer reference of a payment event (src/lh/payref.py, same file in both repos; no Spark). The SQL form
of the same rule is checked against this one on Spark in tests/scenarios/group_payments.py (BHG)."""

import hashlib

import pytest

from lh import payref
from tests.conftest import ROOT


def test_rule_comes_from_config_and_is_sane():
    r = payref.rule(str(ROOT))
    assert r == {"prefix": "CR", "salt": "lh-pay-", "digits": 16}
    assert payref.sql_params(r) == {"ref_prefix": "CR", "ref_salt": "lh-pay-", "ref_digits": 16}


def test_ref_is_a_stable_pseudonym_not_the_id():
    r = payref.rule(str(ROOT))
    cid = "001AbCdEfGhIjKlMnO"
    one = payref.ref(cid, r)
    assert one == payref.ref(cid, r) == "CR" + hashlib.sha256(b"lh-pay-001AbCdEfGhIjKlMnO").hexdigest()[:16]
    assert cid not in one and len(one) == 18
    assert payref.ref("001AbCdEfGhIjKlMnP", r) != one


@pytest.mark.parametrize("bad", [{"prefix": "", "salt": "s", "digits": 16}, {"prefix": "CR", "salt": "s", "digits": 4}])
def test_a_broken_rule_is_refused(tmp_path, bad):
    (tmp_path / "config").mkdir()
    (tmp_path / "config" / "stream.yml").write_text(f"customer_ref: {bad}\n".replace("'", '"'))
    with pytest.raises(ValueError):
        payref.rule(str(tmp_path))
