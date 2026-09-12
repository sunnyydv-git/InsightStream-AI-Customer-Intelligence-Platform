# CI/CD Workflows

GitHub Actions workflows for InsightStream.

## Status

⏳ Planned. No workflows are implemented yet — this directory documents the intended future
pipeline only.

## Intended Future Pipeline

```
Pull Request
    ↓
Lint
    ↓
Unit Tests
    ↓
Data/SQL Tests
    ↓
Terraform Validation
    ↓
Build
    ↓
Deploy to Dev
    ↓
Test
    ↓
Promote
```

Each stage will be added incrementally as the corresponding component is built:

- **Lint**: Python (ruff/black), SQL (dbt/sqlfluff), Terraform (`terraform fmt`/`validate`)
- **Unit Tests**: `tests/unit/` (generator, Databricks/PySpark modules)
- **Data/SQL Tests**: dbt tests, `tests/data-quality/`
- **Terraform Validation**: `terraform validate` / `plan` against `infrastructure/terraform/environments/dev`
  (validation only — `apply` remains a deliberate, manual/reviewed action)
- **Build**: package generator/Databricks source as needed
- **Deploy to Dev**: deploy ADF/Databricks/dbt artifacts to the `dev` environment
- **Test**: post-deploy smoke tests
- **Promote**: promotion to `test`/`prod` once those environments exist

## Principles

- No secrets are stored in workflow files; secrets are managed via GitHub Actions secrets backed
  by Azure Key Vault / managed identity federation (OIDC), once implemented.
- Workflows are added only as the corresponding pipeline stage becomes real, not fabricated ahead
  of time.
