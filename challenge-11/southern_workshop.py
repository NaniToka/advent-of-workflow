import signal
import time

from dapr.clients import DaprClient
from dapr.ext.workflow import WorkflowActivityContext, WorkflowRuntime

STATE_STORE_NAME = "statestore"
WORKSHOP_APP_ID = "southern-workshop"


def paint(ctx: WorkflowActivityContext, payload: dict) -> dict:
    instance_id = payload["instanceId"]
    toy = payload["toy"]
    colour = payload["colour"]
    key = f"paint-attempts:{instance_id}:{toy}"

    with DaprClient() as dapr_client:
        state = dapr_client.get_state(store_name=STATE_STORE_NAME, key=key)
        attempt = int(state.data.decode()) + 1 if state.data else 1
        dapr_client.save_state(store_name=STATE_STORE_NAME, key=key, value=str(attempt))

    if toy == "KITE" and attempt == 1:
        raise RuntimeError(f"paint failed on attempt 1 for {toy} in {instance_id}")

    return {
        "toy": toy,
        "colour": colour,
        "paintedBy": WORKSHOP_APP_ID,
        "attempts": attempt,
    }


def quality_check(ctx: WorkflowActivityContext, payload: dict) -> dict:
    painted_toys = payload.get("toys", [])
    expected_colour = payload.get("colour", "red")
    passed = all(item.get("colour") == expected_colour for item in painted_toys)
    return {
        "passed": passed,
        "checkedBy": WORKSHOP_APP_ID,
    }


def main():
    runtime = WorkflowRuntime()
    runtime.register_activity(paint, name="paint")
    runtime.register_activity(quality_check, name="quality_check")
    runtime.start()

    stop = False

    def _handle_sig(*_):
        nonlocal stop
        stop = True

    signal.signal(signal.SIGINT, _handle_sig)
    signal.signal(signal.SIGTERM, _handle_sig)

    print("southern-workshop ready", flush=True)
    try:
        while not stop:
            time.sleep(1)
    finally:
        runtime.shutdown()


if __name__ == "__main__":
    main()
