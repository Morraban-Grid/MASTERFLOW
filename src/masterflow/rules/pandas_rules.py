"""Spec 003 business rules for pandas (batch ETL, spec 008).

Same rules, precedence and rounding as `masterflow.spark.silver` (SLV-R1..R6); the shared
constants live in `masterflow.rules.transactions`. Records are rejected, never corrected.
"""
import hashlib
from decimal import ROUND_HALF_UP, Decimal

import pandas as pd

from masterflow.rules import transactions as rules

NUMERIC_COLUMNS = ("quantity", "price", "discount_applied")
EVENT_COLUMNS = ("customer_id", "product_id", "product_category", "quantity", "price",
                 "discount_applied", "payment_method", "store_location", "transaction_date")


def normalize_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Lowercase snake_case column names without special characters."""
    out = df.copy()
    out.columns = (out.columns.str.strip().str.lower().str.replace(" ", "_")
                   .str.replace(r"[^\w_]", "", regex=True))
    return out


def convert_types(df: pd.DataFrame) -> pd.DataFrame:
    """Cast to the contract types; values that do not fit become null (and are then rejected)."""
    out = df.copy()
    if "transaction_date" in out.columns:
        out["transaction_date"] = pd.to_datetime(out["transaction_date"], errors="coerce")
    for column in NUMERIC_COLUMNS:
        if column in out.columns:
            out[column] = pd.to_numeric(out[column], errors="coerce")
    return out


def add_event_ids(df: pd.DataFrame) -> pd.DataFrame:
    """Give rows without `event_id` a deterministic one (`batch-<hash>-<n>`) derived from their content.

    Identical source rows get distinct ids (`n` counts repeats) so none is lost, and re-extracting
    the same table yields the same ids, which is what makes the batch Bronze load idempotent.
    """
    if "event_id" in df.columns:
        return df
    out = df.copy()
    if out.empty:
        out.insert(0, "event_id", pd.Series(dtype=object))
        return out
    columns = [c for c in (*EVENT_COLUMNS, "total_amount") if c in out.columns]
    joined = out[columns].map(lambda v: "" if pd.isna(v) else str(v)).apply("|".join, axis=1)
    digest = joined.map(lambda s: hashlib.sha1(s.encode()).hexdigest()[:16])
    repeat = digest.groupby(digest).cumcount()
    out.insert(0, "event_id", "batch-" + digest + "-" + repeat.astype(str))
    return out


def reject_rule(df: pd.DataFrame) -> pd.Series:
    """First violated rule per row, in precedence order R4, R1, R2, R3 (None when valid)."""
    missing = pd.Series(False, index=df.index)
    for field in rules.MANDATORY_FIELDS:
        missing |= df[field].isna()
    verdict = pd.Series(None, index=df.index, dtype=object)
    checks = [
        (rules.R4_MANDATORY_FIELDS, missing),
        (rules.R1_QUANTITY_POSITIVE, ~(df["quantity"] > 0)),
        (rules.R2_PRICE_POSITIVE, ~(df["price"] > 0)),
        (rules.R3_DISCOUNT_IN_RANGE, ~df["discount_applied"].between(rules.MIN_DISCOUNT, rules.MAX_DISCOUNT)),
    ]
    for rule, violated in checks:
        verdict = verdict.mask(verdict.isna() & violated, rule)
    return verdict


def _round_half_up(value: float) -> float:
    """Half-up rounding on the shortest repr of the double, as Spark's `round` does."""
    if pd.isna(value):
        return value
    return float(Decimal(repr(float(value))).quantize(Decimal(1).scaleb(-rules.AMOUNT_DECIMALS), ROUND_HALF_UP))


def total_amount(df: pd.DataFrame) -> pd.Series:
    """SLV-R5: round(quantity * price * (1 - discount / 100), 2), always recomputed."""
    raw = df["quantity"] * df["price"] * (1 - df["discount_applied"] / 100)
    return raw.map(_round_half_up)


def split_valid_rejected(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Apply SLV-R1..R6 to raw rows with an `event_id`; returns (valid, rejected)."""
    flagged = df.assign(reject_rule=reject_rule(df))
    rejected = flagged[flagged["reject_rule"].notna()].reset_index(drop=True)
    valid = flagged[flagged["reject_rule"].isna()].drop(columns="reject_rule")
    valid = valid.drop_duplicates(subset="event_id", keep="first").copy()  # SLV-R6: earliest record wins
    valid["total_amount"] = total_amount(valid)
    valid["transaction_day"] = valid["transaction_date"].dt.date
    return valid.reset_index(drop=True), rejected
