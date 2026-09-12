# Streaming

Streaming ingestion configuration and stream-processing code for InsightStream, using
**Azure Event Hubs**.

## Status

⏳ Planned. No streaming configuration or processing code exists yet.

## Structure

```
streaming/
├── event-hubs/    # Event Hub / consumer group configuration and schemas
└── processing/    # Structured Streaming job code (Databricks) for real-time domains
```

## Scope

Event Hubs provides the streaming ingestion path (e.g., web events, usage events, transactions)
that lands data into ADLS Gen2 Raw alongside the ADF batch path (see
[architecture.md](../architecture/architecture.md)). Actual stream processing logic (Structured
Streaming jobs) lives here and/or in [databricks/](../databricks/), depending on how the code is
organized as it's built.

## Principles

- Event Hubs connection strings and credentials are never hardcoded — see `.env.example` and Key
  Vault integration.
- Streaming and batch paths converge at Raw; downstream processing (Bronze/Silver/Gold) treats
  them uniformly where possible.
