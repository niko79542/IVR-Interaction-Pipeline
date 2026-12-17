Add tests covering these scenarios.
- Identical duplicate deliveries.
- Out-of-order event arrivals.
- Reprocessed corrections with older timestamps.
- Multiple corrections for the same event.
- Conflicting records with identical timestamps.
- Malformed corrections that should enter the DLQ.
- Identical results after shuffling input order.
You could then confidently describe the project on your resume as:
Built a PySpark ETL pipeline simulating Genesys-style IVR telemetry, implementing correction-aware deterministic deduplication, schema drift detection, dead-letter quarantine, and automated reconciliation across 7,600+ synthetic event records.