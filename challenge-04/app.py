from datetime import timedelta
import os
import time

from dapr.ext.workflow import (
    DaprWorkflowClient,
    DaprWorkflowContext,
    WorkflowActivityContext,
    WorkflowRuntime,
)

COMET_TELEMETRY = {
    1: {"heartRate": 62, "harnessTension": 310, "flightReady": False},
    2: {"heartRate": 91, "harnessTension": 320, "flightReady": False},
    3: {"heartRate": 70, "harnessTension": 455, "flightReady": False},
    4: {"heartRate": 66, "harnessTension": 300, "flightReady": True},
}

INITIAL_STATE = {
    "reindeer": "Comet",
    "cycle": 1,
    "cycleBudget": 6,
    "alerts": [],
}

HEART_RATE_THRESHOLD = 85
HARNESS_TENSION_THRESHOLD = 400
POLL_INTERVAL_SECONDS = 2

wfr = WorkflowRuntime()


@wfr.activity(name="read_telemetry")
def read_telemetry(ctx: WorkflowActivityContext, req: dict) -> dict:
    """Return the telemetry row for the reindeer and cycle number."""
    if req["reindeer"] != "Comet":
        raise ValueError(f"Unknown reindeer: {req['reindeer']}")
    return COMET_TELEMETRY[req["cycle"]]


@wfr.workflow(name="monitor_reindeer")
def monitor_reindeer(ctx: DaprWorkflowContext, state: dict) -> dict | None:
    """Monitor one telemetry cycle per generation using continue_as_new."""
    cycle = state["cycle"]
    cycle_budget = state["cycleBudget"]
    alerts = list(state["alerts"])

    reading = yield ctx.call_activity(
        read_telemetry,
        input={"reindeer": state["reindeer"], "cycle": cycle},
    )

    if reading["heartRate"] > HEART_RATE_THRESHOLD:
        alerts.append({"cycle": cycle, "metric": "heartRate", "value": reading["heartRate"]})
    if reading["harnessTension"] > HARNESS_TENSION_THRESHOLD:
        alerts.append({"cycle": cycle, "metric": "harnessTension", "value": reading["harnessTension"]})

    if reading["flightReady"]:
        return {
            "reindeer": state["reindeer"],
            "status": "flight-ready",
            "cyclesRun": cycle,
            "alertCount": len(alerts),
            "alerts": alerts,
        }

    if cycle >= cycle_budget:
        return {
            "reindeer": state["reindeer"],
            "status": "budget-exhausted",
            "cyclesRun": cycle,
            "alertCount": len(alerts),
            "alerts": alerts,
        }

    yield ctx.create_timer(timedelta(seconds=POLL_INTERVAL_SECONDS))
    ctx.continue_as_new(
        {
            "reindeer": state["reindeer"],
            "cycle": cycle + 1,
            "cycleBudget": cycle_budget,
            "alerts": alerts,
        }
    )
    return None


def main() -> None:
    wfr.start()
    try:
        wf_client = DaprWorkflowClient()
        instance_id = wf_client.schedule_new_workflow(
            workflow=monitor_reindeer,
            input=INITIAL_STATE,
        )
        print(f"Started workflow instance: {instance_id}", flush=True)

        final_state = wf_client.wait_for_workflow_completion(
            instance_id,
            timeout_in_seconds=45,
        )
        if final_state is None:
            raise RuntimeError(f"Workflow {instance_id} did not return state")

        print(f"Workflow status: {final_state.runtime_status.name}", flush=True)
        print("Workflow output:", flush=True)
        print(final_state.serialized_output, flush=True)

        keep_alive = int(os.environ.get("KEEP_ALIVE_SECONDS", "2"))
        if keep_alive > 0:
            time.sleep(keep_alive)
    finally:
        wfr.shutdown()


if __name__ == "__main__":
    main()
