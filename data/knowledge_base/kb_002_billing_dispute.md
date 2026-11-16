# Duplicate invoice charge

Category: billing

## Symptoms

Customer reports two identical charges on the same monthly billing cycle.

## Resolution steps

1. Inspect invoice transaction IDs in the billing ledger for duplicate timestamps.
2. Confirm whether one charge is a pending authorization that drops within 48 hours.
3. If both charges settled, log a billing adjustment action and escalate to billing operations.
