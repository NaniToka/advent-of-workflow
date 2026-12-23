# Challenge 08: Mission Control

Python Dapr Workflow + FastAPI implementation of the launch sequence (`launch_sequence` + `run_stage` child workflow) with async HTTP API start and management endpoints (`status`, `pause`, `resume`, `terminate`, `events/go-no-go`, `rerun`, `purge`).

## Run locally

```bash
dapr run --app-id challenge-08 --app-port 8000 --resources-path ./components -- .venv/bin/python app.py
```
