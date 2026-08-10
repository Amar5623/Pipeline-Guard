# PipelineGuard — Sample Runs

Three real, end-to-end runs against a local DataHub instance (v1.5.0.6), loaded with
the fiction-retail and healthcare datapacks. Every artifact under `artifacts/` (CLI
logs, generated SQL/DAG files, write-back screenshots) is real run output, not a mock.

| # | Example | What it proves | Judging criteria it targets |
|---|---|---|---|
| 1 | [Healthcare quality-gate flip](./01-healthcare-quality-gate-flip.md) | Same source tables, same generated SQL — DAG halts on `mart_billing` (tagged `critical`) but only warns on `mart_demographics`, driven entirely by real DataHub tags | Use of DataHub (meaningful read shaping generated *behavior*), Real-World Usefulness, Originality |
| 2 | [Fiction-retail dbt join](./02-fiction-retail-dbt-join.md) | Schema/lineage/PII-tag-grounded SQL generation, a real PII safety report, and write-back (tag + lineage) on a clean schema | Use of DataHub (write-back), Technical Execution |
| 3 | [Freshness SLA check, all three directions](./03-fiction-retail-freshness-mismatch.md) | Generated DAG check compares requested schedule against DataHub's real `Data Freshness SLA` — including a real bug we found and fixed mid-build (the "stale" direction was silently missed) | Use of DataHub, Technical Execution |

## How to read these

Each example links into `artifacts/` for the raw evidence: the exact CLI log
(`cli_output.log`), the generated `.sql`/`.py` files, and a DataHub UI screenshot
showing the write-back (tag + lineage) for that asset.

## Honesty boundary (stated here, and again in the project README and demo video)

The DAG-level checks (freshness, quality-severity) are **generation-time policy gates**
computed from data already sitting in DataHub at generation time — not live warehouse
checks. This project has no warehouse credentials, and a real investigation of the
DataHub GraphQL schema found no reliable live last-ingested/quality-signal exposed via
the MCP server in this environment. We say so explicitly rather than overclaiming.

## A bug we found and fixed along the way

The freshness check originally only caught DAGs scheduled *more often* than their SLA
guaranteed fresh data. It silently missed the opposite (more common) case — a DAG
scheduled *less often* than the SLA, meaning stale data gets served. Caught while
building example 3, fixed same day, re-verified live in all three directions. See
[example 3](./03-fiction-retail-freshness-mismatch.md) for the before/after.
