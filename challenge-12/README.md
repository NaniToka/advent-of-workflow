# Challenge 12: Christmas Eve Launch (Capstone)

Python Dapr multi-app Workflow capstone across `station` and `hangar`:
- **`hangar`** (`hangar.py`): hosts only the `fuel-sleigh` activity (`90 kg` per sleigh load).
- **`station`** (`station.py`): hosts `christmas_eve_launch` + `plan_district` child workflow + FastAPI workflow management API (`POST /launches`, `GET /launches/{id}`, `pause`, `resume`, `events/go-no-go`, `DELETE /launches/{id}`), composing **fan-out/fan-in (`when_all`)**, **child workflows**, **cross-app activity call with `RetryPolicy`**, **external event raced against a durable timer (`when_any`)**, and **async HTTP management API**.

## Run locally

```bash
dapr run -f .
```
