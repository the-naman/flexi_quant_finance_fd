"""33a: the customer reference of a payment event (same file in both repos; standard library only).

The FQF payment producer (stream/producer.py) sends a pseudonym of a real FQF customer id, never the id itself, the
way a payment gateway sends a token: the stream's Bronze and Silver tables carry no column masks (Databricks cannot
stream from a masked table), and customer ids are tokens everywhere else in test and prod. BHG turns the pseudonym back
into the customer for the group view with the same rule in SQL (gold/sql/group/group_payment_risk.sql):

    customer_ref = prefix + first <digits> hex characters of sha256(salt + customer_id)

The rule lives in config/stream.yml (customer_ref). It is not a secret; it only keeps real ids out of unmasked tables.
"""

import hashlib
import os

import yaml


def rule(root="."):
    """The customer_ref rule of config/stream.yml: {"prefix": ..., "salt": ..., "digits": ...}."""
    with open(os.path.join(root, "config", "stream.yml")) as f:
        r = yaml.safe_load(f)["customer_ref"]
    if not (str(r["prefix"]) and str(r["salt"]) and 8 <= int(r["digits"]) <= 64):
        raise ValueError("config/stream.yml customer_ref needs a prefix, a salt and 8..64 digits")
    return {"prefix": str(r["prefix"]), "salt": str(r["salt"]), "digits": int(r["digits"])}


def ref(customer_id, r):
    """The pseudonym of one customer id under rule r (the same value SQL computes with sha2(..., 256))."""
    digest = hashlib.sha256((r["salt"] + customer_id).encode("utf-8")).hexdigest()
    return r["prefix"] + digest[: r["digits"]]


def sql_params(r):
    """Named parameters for the SQL form of the rule (gold/sql/group/group_payment_risk.sql)."""
    return {"ref_prefix": r["prefix"], "ref_salt": r["salt"], "ref_digits": r["digits"]}
