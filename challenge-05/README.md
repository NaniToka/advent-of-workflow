# Challenge 05: The District Relay

Python Dapr Workflow implementation of the parent + child workflow fan-out/fan-in pattern (`plan_station` -> `plan_district` -> `load_roster` -> `allocate_capacity` -> `seal_manifest`).

## Run locally

```bash
dapr run --app-id challenge-05 --resources-path ./components -- python app.py
```
