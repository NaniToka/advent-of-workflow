# Challenge 03: The Nice List Terminal

Python Dapr Workflow combining **external events** (`wait_for_external_event("verdict")`) and a **durable timer** (`create_timer`) raced via `when_any`:

- **Run A:** Raises `verdict` (`{"verdict": "naughty"}`) before the 10s timer fires → `decidedBy: "operator"`, `giftBudget: 0`.
- **Run B:** Lets the 10s durable timer fire → `decidedBy: "timeout"`, `giftBudget: 100`.

## Run Locally

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

dapr run \
  --app-id challenge-03 \
  --resources-path ./components \
  -- python app.py
```
