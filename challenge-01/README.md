# Challenge 01: The Pneumatic Letter Tube

Python Dapr Workflow implementing sequential task chaining across three activities:

1. `extract_wishes` — extracts wish codes from the letter text in catalogue order
2. `check_nice_list` — looks up the child's nice-list score (`niceScore`)
3. `assign_gift` — assigns `GIFT-<first_wish>-<digits>` when `niceScore >= 70`, else `COAL-<digits>`

## Run Locally

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

dapr run \
  --app-id challenge-01 \
  --resources-path ./components \
  -- python app.py
```
