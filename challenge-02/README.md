# Challenge 02: Assembly Bay Seven

Python Dapr Workflow implementing the **fan-out / fan-in** pattern:

1. `build_crate` schedules one `manufacture` activity per toy in parallel (`when_all`).
2. After all six activities finish, `build_crate` aggregates the manifest (`totalWeightGrams: 5000`, `defectiveToys: ["YOYO"]`).

## Run Locally

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

dapr run \
  --app-id challenge-02 \
  --resources-path ./components \
  -- python app.py
```
