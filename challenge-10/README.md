# Challenge 10: Power Rationing on Deck Four

Python Dapr Workflow implementation of runtime-enforced workflow concurrency limits (`spec.workflow.activityConcurrencyLimits` capping `assemble` at `maxConcurrent: 3` in `config.yaml`) combined with child workflows (`assemble_crate`), fan-out/fan-in (`when_all`), `RetryPolicy`, and Dapr state store attempt tracking.

## Run locally

```bash
dapr run --app-id challenge-10 --resources-path ./components --config ./config.yaml -- python app.py
```
