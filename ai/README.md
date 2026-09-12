# AI

Prompts, agents, and evaluation for InsightStream's AI reasoning/action layer ("Reason → Act" in
the core flow), built on the Azure AI / Azure OpenAI ecosystem.

## Status

⏳ Planned. No prompts, agents, or evaluation harnesses exist yet.

## Structure

```
ai/
├── prompts/       # Prompt templates for reasoning over Customer 360 + predictions
├── agents/        # Agent implementations that recommend or trigger actions
└── evaluation/    # Evaluation harnesses for prompts/agents
```

## Scope

The AI layer reasons over Gold-layer Customer 360 data and ML predictions to help businesses make
decisions and take action — e.g., recommending next-best actions, summarizing customer risk, or
triggering downstream workflows. Exact agent scope will be defined when this phase is implemented.

## Principles

- No fabricated agents or prompts are committed ahead of implementation.
- API keys/endpoints for Azure OpenAI are never hardcoded — see `.env.example` and Key Vault
  integration.
- Prompt and agent behavior should be evaluated (via `evaluation/`) before being considered
  production-ready, even within this portfolio project.
