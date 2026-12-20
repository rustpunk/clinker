# Clinker Examples

This directory collects runnable example pipelines, end-to-end scenario suites,
and a multi-tenant channel/group overlay workspace.

## Directory Overview

- [`pipelines/`](pipelines/) — Standalone single-file and composition ETL
  examples covering CSV/JSON/XML/multi-value formats, joins, SCD Type 2,
  windowed aggregations, correlation-key retraction (`retract-demo/`), and
  per-source correlation keys (`per-source-ck/`).
- [`scenarios/`](scenarios/) — End-to-end scenario suites (`01-storefront-orders`,
  `02-product-feed-normalize`, `03-support-triage`, `04-ordering-contract`).
  See [`scenarios/README.md`](scenarios/README.md) for scenario details.
- [`multitenant/`](multitenant/) — Example workspace demonstrating typed
  `clinker.toml` catalogs, channel manifests, selector-derived groups, and
  per-target overlays. See [`multitenant/README.md`](multitenant/README.md) for
  walkthrough commands.

## Quick Commands

```bash
# Inspect an execution plan without reading input data
clinker run examples/pipelines/customer_etl.yaml --explain

# Validate config, DAG, and CXL types without opening inputs or sinks
clinker run examples/pipelines/customer_etl.yaml --dry-run

# Preview the first 5 records to stdout
clinker run examples/pipelines/customer_etl.yaml --dry-run -n 5

# Run the example pipeline
clinker run examples/pipelines/customer_etl.yaml
```
