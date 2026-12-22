# Challenge 04: Reindeer Telemetry Array

Python Dapr Workflow implementing the **Monitor (`continue_as_new`)** pattern:

1. `read_telemetry` reads one cycle of Comet's telemetry.
2. Checks `heartRate > 85` and `harnessTension > 400` and appends alerts.
3. Stops on `flightReady` (`flight-ready`) or `cycle == cycleBudget` (`budget-exhausted`), otherwise waits on a durable timer (`create_timer`) and calls `continue_as_new` with `cycle + 1` and accumulated `alerts`.

## Run Locally

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

dapr run \
  --app-id challenge-04 \
  --resources-path ./components \
  -- python app.py
```
