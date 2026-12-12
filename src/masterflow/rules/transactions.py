"""Business rules for retail transactions: the single source of truth (spec 003, CON-07).

Engine-agnostic constants shared by the Spark (Silver) and pandas (batch) implementations.
"""

# Rule identifiers, in precedence order: when a record breaks several rules, the first one is reported.
R4_MANDATORY_FIELDS = "SLV-R4"
R1_QUANTITY_POSITIVE = "SLV-R1"
R2_PRICE_POSITIVE = "SLV-R2"
R3_DISCOUNT_IN_RANGE = "SLV-R3"

MANDATORY_FIELDS = ("event_id", "customer_id", "product_id", "transaction_date")

MIN_DISCOUNT = 0.0
MAX_DISCOUNT = 100.0
AMOUNT_DECIMALS = 2  # SLV-R5: total_amount = round(quantity * price * (1 - discount / 100), 2)
