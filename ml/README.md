# ML

Feature engineering, training, models, and evaluation for InsightStream's predictive layer
("Predict" in the Ingest → Unify → Understand → Predict → Reason → Act flow).

## Status

⏳ Planned. No feature pipelines, training code, or models exist yet.

## Structure

```
ml/
├── features/     # Feature engineering built on Gold ML Features
├── training/      # Model training code
├── models/        # Model artifacts / references (tracked via MLflow, not committed directly)
└── evaluation/     # Model evaluation and validation
```

## Scope

ML consumes the Gold-layer ML Features tables (produced by Databricks) to train and evaluate
models addressing customer-outcome predictions (e.g., churn, fraud risk, lifetime value — exact
scope to be defined when this phase is implemented). Experiment tracking is intended to use
MLflow / Azure ML where appropriate.

## Principles

- No fake/placeholder models are committed; this directory is empty of implementation until the
  corresponding phase is built.
- Trained model artifacts are tracked via MLflow (or equivalent), not committed as binary files to
  Git.
