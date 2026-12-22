from datetime import timedelta
import os
import time

from dapr.ext.workflow import (
    DaprWorkflowClient,
    DaprWorkflowContext,
    WorkflowActivityContext,
    WorkflowRuntime,
    when_any,
)

SAMPLE_CHILD = {
    "childId": "C-104",
    "child": "Bo",
    "deeds": [
        {"deed": "shared sledge", "points": 20},
        {"deed": "fed reindeer", "points": 15},
        {"deed": "snowball at elf", "points": -10},
        {"deed": "tidied workshop", "points": 25},
    ],
}

VERDICT_TIMEOUT_SECONDS = 10

wfr = WorkflowRuntime()


@wfr.activity(name="score_conduct")
def score_conduct(ctx: WorkflowActivityContext, payload: dict) -> int:
    """Sum the child's deed points."""
    return sum(item["points"] for item in payload["deeds"])


def classify_band(score: int) -> str:
    if score < 40:
        return "naughty"
    if score <= 60:
        return "grey"
    return "nice"


@wfr.workflow(name="evaluate_conduct")
def evaluate_conduct(ctx: DaprWorkflowContext, payload: dict) -> dict:
    """Score conduct and, if in the grey band, race verdict event against a durable timer."""
    score = yield ctx.call_activity(score_conduct, input=payload)
    band = classify_band(score)

    if band == "grey":
        verdict_task = ctx.wait_for_external_event("verdict")
        timer_task = ctx.create_timer(timedelta(seconds=VERDICT_TIMEOUT_SECONDS))
        winner = yield when_any([verdict_task, timer_task])

        if winner == verdict_task:
            event_payload = verdict_task.get_result() or {}
            verdict = event_payload.get("verdict", "nice")
            decided_by = "operator"
        else:
            verdict = "nice"
            decided_by = "timeout"
    else:
        verdict = band
        decided_by = "automatic"

    gift_budget = 100 if verdict == "nice" else 0
    return {
        "childId": payload["childId"],
        "child": payload["child"],
        "score": score,
        "band": band,
        "verdict": verdict,
        "decidedBy": decided_by,
        "giftBudget": gift_budget,
    }


def main() -> None:
    wfr.start()
    try:
        wf_client = DaprWorkflowClient()

        # Run A: operator raises verdict = {"verdict": "naughty"} before timer fires.
        run_a_id = wf_client.schedule_new_workflow(
            workflow=evaluate_conduct,
            input=SAMPLE_CHILD,
        )
        print(f"Run A started: {run_a_id}", flush=True)
        time.sleep(2)
        wf_client.raise_workflow_event(
            instance_id=run_a_id,
            event_name="verdict",
            data={"verdict": "naughty"},
        )
        run_a_state = wf_client.wait_for_workflow_completion(run_a_id, timeout_in_seconds=30)
        if run_a_state is None:
            raise RuntimeError(f"Run A {run_a_id} did not return state")
        print(f"Run A status: {run_a_state.runtime_status.name}", flush=True)
        print(f"Run A output: {run_a_state.serialized_output}", flush=True)

        # Run B: raise nothing and let the durable timer fire.
        run_b_id = wf_client.schedule_new_workflow(
            workflow=evaluate_conduct,
            input=SAMPLE_CHILD,
        )
        print(f"Run B started: {run_b_id}", flush=True)
        run_b_state = wf_client.wait_for_workflow_completion(run_b_id, timeout_in_seconds=40)
        if run_b_state is None:
            raise RuntimeError(f"Run B {run_b_id} did not return state")
        print(f"Run B status: {run_b_state.runtime_status.name}", flush=True)
        print(f"Run B output: {run_b_state.serialized_output}", flush=True)

        keep_alive = int(os.environ.get("KEEP_ALIVE_SECONDS", "2"))
        if keep_alive > 0:
            time.sleep(keep_alive)
    finally:
        wfr.shutdown()


if __name__ == "__main__":
    main()
