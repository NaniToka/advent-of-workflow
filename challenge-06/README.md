# Challenge 06: Vacuum Tube Failure

Python Dapr Workflow implementation combining fan-out/fan-in (`when_all`), SDK-managed activity `RetryPolicy` backed by a Dapr state store (`statestore`), and non-retryable failure handling (`order_replacement` without a retry policy).

## Run locally

```bash
dapr run --app-id challenge-06 --resources-path ./components -- python app.py
```
