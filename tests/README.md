# Tests

Test suites for InsightStream code (generator, Databricks/PySpark, dbt helpers, etc.).

## Status

⏳ Planned. No tests exist yet — added alongside the code they cover, as each phase is built.

## Structure

```
tests/
├── unit/            # Unit tests for individual functions/modules
├── integration/     # Integration tests across components (e.g., pipeline stages)
└── data-quality/    # Data-quality checks/tests over generated or processed data
```

## Principles

- Tests live alongside the corresponding implementation phase; this directory is not pre-filled
  with placeholder tests.
- `data-quality/` tests are distinct from dbt's built-in tests (which live in `dbt/tests/`) —
  this directory covers cross-cutting or pre-dbt data-quality checks (e.g., on the data generator
  output, or on Bronze/Silver Delta tables).
