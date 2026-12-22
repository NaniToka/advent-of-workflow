from datetime import timedelta
import os
import time

from dapr.clients import DaprClient
from dapr.ext.workflow import (
    DaprWorkflowClient,
    DaprWorkflowContext,
    RetryPolicy,
    WorkflowActivityContext,
    WorkflowRuntime,
    when_all,
)
from dapr.ext.workflow._durabletask.task import TaskFailedError

STATE_STORE_NAME = "statestore"

TUBE_RETRY_POLICY = RetryPolicy(
    first_retry_interval=timedelta(milliseconds=200),
    max_number_of_attempts=4,
    backoff_coefficient=2.0,
    max_retry_interval=timedelta(seconds=2),
)

BANK_INPUT = {
    "bankId": "B-3",
    "tubes": [
        {"tubeId": "T1", "failFirst": 2},
        {"tubeId": "T2", "failFirst": 0},
        {"tubeId": "T3", "failFirst": 1},
        {"tubeId": "T4", "failFirst": 0},
        {"tubeId": "T5", "failFirst": 2},
        {"tubeId": "T6", "failFirst": 0},
    ],
    "supplier": "closed",
}


class SupplierClosedError(Exception):
    """Non-retryable error raised when the replacement supplier is closed."""


def test_tube(ctx: WorkflowActivityContext, tube_input: dict) -> dict:
    tube_id = tube_input["tubeId"]
    fail_first = int(tube_input["failFirst"])
    state_key = f"{ctx.workflow_id}:{tube_id}"

    with DaprClient() as dapr:
        existing = dapr.get_state(STATE_STORE_NAME, state_key)
        attempts = (int(existing.text()) if existing.data else 0) + 1
        dapr.save_state(STATE_STORE_NAME, state_key, str(attempts))

    if attempts <= fail_first:
        raise RuntimeError(f"Tube {tube_id} flickered on attempt {attempts}")

    return {"tubeId": tube_id, "attempts": attempts}


def order_replacement(ctx: WorkflowActivityContext, order_input: dict) -> dict:
    if order_input.get("supplier") == "closed":
        raise SupplierClosedError("supplier closed")

    return {
        "status": "ordered",
        "tubes": order_input.get("wornTubes", []),
    }


def test_tube_bank(ctx: DaprWorkflowContext, bank_input: dict):
    tasks = [
        ctx.call_activity(
            test_tube,
            input=tube,
            retry_policy=TUBE_RETRY_POLICY,
        )
        for tube in bank_input["tubes"]
    ]
    tube_results = yield when_all(tasks)

    total_attempts = sum(item["attempts"] for item in tube_results)
    worn_tubes = [item["tubeId"] for item in tube_results if item["attempts"] > 1]

    try:
        replacement_order = yield ctx.call_activity(
            order_replacement,
            input={
                "bankId": bank_input["bankId"],
                "wornTubes": worn_tubes,
                "supplier": bank_input["supplier"],
            },
        )
    except TaskFailedError as err:
        reason = err.details.message if err.details and err.details.message else str(err)
        replacement_order = {
            "status": "failed",
            "reason": reason,
            "tubes": worn_tubes,
        }

    return {
        "bankId": bank_input["bankId"],
        "tubes": tube_results,
        "totalAttempts": total_attempts,
        "wornTubes": worn_tubes,
        "wornCount": len(worn_tubes),
        "replacementOrder": replacement_order,
    }


def main() -> None:
    runtime = WorkflowRuntime()
    runtime.register_workflow(test_tube_bank)
    runtime.register_activity(test_tube)
    runtime.register_activity(order_replacement)
    runtime.start()

    try:
        client = DaprWorkflowClient()
        instance_id = client.schedule_new_workflow(
            workflow=test_tube_bank,
            input=BANK_INPUT,
        )
        print(f"Started workflow instance: {instance_id}", flush=True)

        state = client.wait_for_workflow_completion(instance_id, timeout_in_seconds=60)
        if state is None:
            raise RuntimeError("Workflow did not complete within 60 seconds.")

        print(f"Workflow status: {state.runtime_status.name}", flush=True)
        print("Workflow output:", flush=True)
        print(state.serialized_output, flush=True)

        keep_alive_seconds = int(os.environ.get("KEEP_ALIVE_SECONDS", "0"))
        if keep_alive_seconds > 0:
            time.sleep(keep_alive_seconds)
    finally:
        runtime.shutdown()


if __name__ == "__main__":
    main()
