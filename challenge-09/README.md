# Challenge 09: Firmware Upgrade, Engines Running

Python Dapr Workflow implementation of workflow versioning (`plan_route_v1` and `plan_route_v2` registered side by side): an in-flight `plan_route_v1` instance survives an app restart and firmware upgrade to `plan_route_v2`, while new instances run `plan_route_v2` with child workflows (`plan_region_child`) and `check_airspace` protected by `RetryPolicy` + Dapr state store attempt tracking.

## Run locally

```bash
dapr run --app-id challenge-09 --resources-path ./components -- python app.py
```
