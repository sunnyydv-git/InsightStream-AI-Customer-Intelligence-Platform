# Infrastructure

Infrastructure as Code (IaC) for InsightStream, using **Terraform**.

## Status

⏳ Planned. Only the directory structure exists. No Terraform resources are defined or applied yet.
The current `dev` Azure resources were provisioned manually via the Azure Portal for learning and
validation; Terraform will progressively take over management of these resources.

## Structure

```
infrastructure/
└── terraform/
    ├── modules/                  # Reusable Terraform modules (storage, ADF, Databricks, etc.)
    └── environments/
        └── dev/                  # Environment-specific configuration (dev only, for now)
```

`test` and `prod` environment folders will be added under `environments/` when those environments
are introduced.

## Intended Scope (Future Work)

Terraform will eventually manage:

- Resource Group
- ADLS Gen2 (storage account + containers per medallion zone)
- Azure Data Factory
- Azure Key Vault
- Azure Databricks workspace
- Azure Event Hubs
- RBAC role assignments
- Relevant networking (private endpoints, etc., if/when needed)

## Principles

- Environment-specific values (resource names, regions, SKUs) are parameterized via `.tfvars` per
  environment — never hardcoded into shared modules.
- No secrets are stored in Terraform state or configuration; secrets are managed via Azure Key
  Vault.
- `terraform apply` is a deliberate, reviewed action — it is not run automatically from this
  repository, and has not yet been run for this project.
- Modules are built incrementally, aligned with the [development roadmap](../README.md#7-development-roadmap).
