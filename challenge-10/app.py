from datetime import timedelta
import json
import os
import time
import uuid

from dapr.clients import DaprClient
from dapr.ext.workflow import (
    DaprWorkflowClient,
    DaprWorkflowContext,
    RetryPolicy,
    WorkflowActivityContext,
    WorkflowRuntime,
    when_all,
)

STATE_STORE_NAME = "statestore"

TOY_WEIGHTS = {
    "TRAIN": 1200,
    "DOLL": 450,
    "KITE": 300,
    "ROBOT": 2100,
    "DRUM": 950,
    "BLOCKS": 600,
    "PUZZLE": 350,
}

BATCH_INPUT = {
    "batchId": "BATCH-19",
    "crates": [
        {"crateId": "C1", "toys": ["TRAIN", "DOLL", "KITE", "ROBOT"]},
        {"crateId": "C2", "toys": ["DRUM", "BLOCKS", "PUZZLE", "DOLL"]},
        {"crateId": "C3", "toys": ["ROBOT", "TRAIN", "BLOCKS", "KITE"]},
    ],
}

ASSEMBLE_RETRY_POLICY = RetryPolicy(
    first_retry_interval=timedelta(milliseconds=200),
    max_number_of_attempts=3,
    backoff_coefficient=2.0,
    max_retry_interval=timedelta(seconds=2),
)


def assemble(ctx: WorkflowActivityContext, payload: dict) -> dict:
    child_id = payload["childInstanceId"]
    toy = payload["toy"]
    key = f"assemble-attempts:{child_id}:{toy}"

    with DaprClient() as dapr_client:
        state = dapr_client.get_state(store_name=STATE_STORE_NAME, key=key)
        attempt = int(state.data.decode()) + 1 if state.data else 1
        dapr_client.save_state(store_name=STATE_STORE_NAME, key=key, value=str(attempt))

    if toy == "ROBOT" and attempt == 1:
        raise RuntimeError(f"ROBOT assembly failed on attempt 1 in {child_id}")

    return {
        "toy": toy,
        "weightGrams": TOY_WEIGHTS[toy],
    }


def assemble_crate(ctx: DaprWorkflowContext, crate: dict):
    toys = crate.get("toys", [])
    tasks = [
        ctx.call_activity(
            assemble,
            input={"childInstanceId": ctx.instance_id, "toy": toy},
            retry_policy=ASSEMBLE_RETRY_POLICY,
        )
        for toy in toys
    ]
    results = yield when_all(tasks)
    total_weight = sum(item["weightGrams"] for item in results)
    return {
        "crateId": crate["crateId"],
        "itemCount": len(results),
        "weightGrams": total_weight,
        "items": results,
    }


def assemble_batch(ctx: DaprWorkflowContext, batch: dict):
    crates = batch.get("crates", [])
    crate_tasks = [ctx.call_child_workflow(assemble_crate, input=crate) for crate in crates]
    crate_results = yield when_all(crate_tasks)
    return {
        "batchId": batch.get("batchId", "BATCH-19"),
        "crates": crate_results,
        "totalItems": sum(crate["itemCount"] for crate in crate_results),
        "totalWeightGrams": sum(crate["weightGrams"] for crate in crate_results),
    }


def main():
    runtime = WorkflowRuntime()
    runtime.register_workflow(assemble_batch)
    runtime.register_workflow(assemble_crate)
    runtime.register_activity(assemble)
    runtime.start()

    client = DaprWorkflowClient()
    instance_id = os.environ.get("BATCH_INSTANCE_ID", f"batch-19-{uuid.uuid4().hex[:8]}")

    try:
        client.schedule_new_workflow(
            workflow=assemble_batch,
            input=BATCH_INPUT,
            instance_id=instance_id,
        )
        state = client.wait_for_workflow_completion(
            instance_id,
            fetch_payloads=True,
            timeout_in_seconds=60,
        )
        print(f"INSTANCE_ID={instance_id}", flush=True)
        print("BATCH_OUTPUT=" + (state.serialized_output or "{}"), flush=True)

        while True:
            time.sleep(10)
    finally:
        client.close()
        runtime.shutdown()


if __name__ == "__main__":
    main()
