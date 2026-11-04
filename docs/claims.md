# Claims ledger

Generated 2026-11-04 from the repo's own README Status checklist.

| Claim | Tag | Evidence |
|---|---|---|
| Bronze->silver->gold ingestion, orchestrated in Airflow, tested in CI | Demonstrated | README Status, CI badge |
| Constituents (503), yfinance, Tiingo, FRED (4 series), OpenFIGI ingestion confirmed against live data | Demonstrated | README Status checklist |
| Adjusted-close agrees with yfinance to ~0.002% on AAPL (Tiingo reconciliation) | Demonstrated, flagged "see reconciliation note before comparing any other field" — correctly scoped, not a blanket claim | README reconciliation note |
| Quality suite: 8/8 sources clean on live data | Demonstrated; committed 2026-09-07 report predates the HUBB bad-print handling — README already flags this as historical, not current | README Status |
| Partition-date fix (future-dated rows traced to `date.today()` in ingest functions, not the partition's own date) | Demonstrated per lakehouse-governance's live gate findings; code written 2 Nov 2026 per portfolio-products-plan.md, Bud to run tests/re-ingest/re-gate | lakehouse-governance's `claims.md`, portfolio-products-plan.md P0-09 |

## Action
No overclaim found in the README. The one open item — P0-09's partition-date fix — is written but not yet run/re-gated per the plan doc; don't let a downstream repo's README imply this is fixed until that re-gate happens.
