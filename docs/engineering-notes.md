# Engineering notes

## Reliability roadmap
- Replace direct append loads with batch-scoped staging and MERGE on claim/provider ID. Snowflake file load history is not a business-key deduplication guarantee.
- Capture COPY results, rejected rows, source counts and batch IDs. Gate publication on reconciliation.
- Prevent overlapping master runs; use immutable input paths and controlled replay.
- Add source freshness only when reliable ingestion timestamps exist.
- Use fixed-point NUMBER columns in raw tables for monetary precision (original DDL uses FLOAT).
- Separate build and publish schemas if failed tests must prevent consumer access.
- Replace the placeholder admission fact with genuine admission/discharge records and validated clinical definitions.
- Use least privilege, managed secrets and appropriate governance before handling any real health data.

These are proposed improvements, not implemented production features. The supplied code is an educational batch prototype.
