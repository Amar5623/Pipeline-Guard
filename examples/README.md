# PipelineGuard — Sample Runs

Three real, end-to-end runs against a local DataHub instance (v1.5.0.6), loaded with
the fiction-retail and healthcare datapacks. Every artifact below (schema/tags/glossary
context, generated code, write-back confirmation) is a real run output, not a mock.

| # | Example | What it proves | Judging criteria it targets |
|---|---|---|---|
| 1 | [Healthcare quality-gate flip](./01-healthcare-quality-gate-flip.md) | Same source tables, same generated SQL — DAG halts on `mart_billing` (tagged `critical`) but only warns on `mart_demographics`, driven entirely by real DataHub tags | Use of DataHub (meaningful read shaping generated *behavior*, not just text), Real-World Usefulness, Originality |
| 2 | [Fiction-retail dbt join](./02-fiction-retail-dbt-join.md) | Baseline: schema/lineage/PII-tag-grounded SQL generation + write-back (tag + lineage) on a clean schema | Use of DataHub (write-back), Technical Execution |
| 3 | [Freshness SLA mismatch](./03-fiction-retail-freshness-mismatch.md) | Generated DAG check compares requested schedule against DataHub's real `Data Freshness SLA` structured property and raises when they disagree | Use of DataHub, Technical Execution |

## How to read these

Each example follows the same shape:
1. **Request** — the natural-language ask given to the CLI
2. **Command** — exact `cli.py` invocation
3. **DataHub context fetched** — what came back from the MCP Server calls (real payload fragments)
4. **Generated output** — the actual `.sql` / `.py` produced
5. **Write-back confirmation** — what changed in DataHub (tag + lineage edge), with a screenshot
6. **Why it matters** — one line tying it to the judging rubric

## Honesty boundary (stated here, and again in the README and demo video)

The DAG-level checks (freshness, quality-severity) are **generation-time policy gates**
computed from data already sitting in DataHub at generation time — not live warehouse
checks. This project has no warehouse credentials, and a real investigation of the
DataHub GraphQL schema found no reliable live last-ingested/quality-signal exposed via
the MCP server in this environment. We say so explicitly rather than overclaiming.
