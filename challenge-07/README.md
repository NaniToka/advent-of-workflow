# Challenge 07: Sleigh Bay Rollback

Python Dapr Workflow implementation of the Saga compensation pattern (`book_sleigh_run`): chains four reservation activities with `RetryPolicy`, and when `assign_pilot` exhausts its retries, runs `release_sleigh_bay`, `release_wrapping_line`, and `release_stock` in reverse order of completion.

## Run locally

```bash
dapr run --app-id challenge-07 --resources-path ./components -- python app.py
```
