# Data quality (Great Expectations) — TODO

Add the gates between layers:

- **Bronze:** schema and completeness.
- **Silver:** valid MMSI, coordinates, speed and timestamps.
- **Gold:** join coverage and feature ranges.

Failed batches are quarantined and shown on the quality dashboard.
