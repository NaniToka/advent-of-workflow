# Challenge 11: The Second Workshop

Python Dapr multi-app Workflow implementation:
- **`southern-workshop`** (`southern_workshop.py`): hosts `paint` (tracks per-instance/per-toy attempts in Dapr `statestore`, failing on first attempt for `KITE`) and `quality_check`.
- **`station`** (`station.py`): hosts `ship_toys` workflow, fanning out `paint` cross-app activity calls (`app_id="southern-workshop"`) with `RetryPolicy`, racing `shipment-confirmed` against a durable timer (`when_any`), and calling `quality_check` cross-app (`app_id="southern-workshop"`).

## Run locally

```bash
dapr run -f .
```
