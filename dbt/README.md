# dbt

Business/data modeling on top of the Gold layer.

## Status

⏳ Planned. No dbt models exist yet. `dbt_project.yml` will be added once the project is
initialized with a real target warehouse/lakehouse connection.

## Structure

```
dbt/
├── models/
│   ├── staging/        # 1:1 with Gold source tables, light renaming/typing
│   ├── intermediate/   # Reusable intermediate transformations
│   └── marts/          # Business-facing models (Customer 360, analytics marts)
├── tests/               # Custom data tests
├── macros/               # Reusable Jinja/SQL macros
├── seeds/                 # Static reference data
└── snapshots/             # Slowly changing dimension snapshots
```

## Scope

Per [ADR-005](../architecture/decisions/ADR-005-dbt-business-modeling.md), dbt owns SQL-based
business transformations, tests, documentation, and lineage — reading from Gold Delta tables
produced by Databricks, following staging → intermediate → marts layering.

## Principles

- No fabricated models — models are added as each corresponding Gold source becomes available.
- Every mart model should have accompanying tests (uniqueness, not-null, referential integrity,
  accepted values) and documentation.
- Connection profiles (`profiles.yml`) are never committed with real credentials; use
  `DBT_PROFILES_DIR` and environment variables (see `.env.example`).
