from datetime import timedelta
import os
import time
import uuid

from dapr.ext.workflow import (
    DaprWorkflowClient,
    DaprWorkflowContext,
    RetryPolicy,
    WorkflowRuntime,
    when_all,
    when_any,
)

WORKSHOP_APP_ID = "southern-workshop"

SHIPMENT_INPUT = {
    "shipmentId": "SH-21",
    "toys": ["TRAIN", "DOLL", "KITE"],
    "colour": "red",
}

PAINT_RETRY_POLICY = RetryPolicy(
    first_retry_interval=timedelta(milliseconds=200),
    max_number_of_attempts=3,
    backoff_coefficient=2.0,
    max_retry_interval=timedelta(seconds=2),
)


def ship_toys(ctx: DaprWorkflowContext, shipment: dict):
    toys = shipment.get("toys", [])
    colour = shipment.get("colour", "red")

    paint_tasks = [
        ctx.call_activity(
            "paint",
            input={
                "instanceId": ctx.instance_id,
                "toy": toy,
                "colour": colour,
            },
            retry_policy=PAINT_RETRY_POLICY,
            app_id=WORKSHOP_APP_ID,
        )
        for toy in toys
    ]
    painted_toys = yield when_all(paint_tasks)

    event_task = ctx.wait_for_external_event("shipment-confirmed")
    timer_task = ctx.create_timer(timedelta(seconds=30))
    winner = yield when_any([event_task, timer_task])

    if winner == event_task:
        event_payload = event_task.get_result() or {}
        carrier = event_payload.get("carrier", "unconfirmed")
    else:
        carrier = "unconfirmed"

    qc_result = yield ctx.call_activity(
        "quality_check",
        input={"toys": painted_toys, "colour": colour},
        app_id=WORKSHOP_APP_ID,
    )

    paint_attempts = sum(item["attempts"] for item in painted_toys)
    return {
        "shipmentId": shipment.get("shipmentId", "SH-21"),
        "toys": painted_toys,
        "paintAttempts": paint_attempts,
        "carrier": carrier,
        "qualityCheck": qc_result,
    }


def main():
    runtime = WorkflowRuntime()
    runtime.register_workflow(ship_toys)
    runtime.start()

    # Give southern-workshop a moment to register its activities with its sidecar
    time.sleep(3)

    client = DaprWorkflowClient()
    instance_id = os.environ.get("SHIPMENT_INSTANCE_ID", f"sh-21-{uuid.uuid4().hex[:8]}")

    try:
        client.schedule_new_workflow(
            workflow=ship_toys,
            input=SHIPMENT_INPUT,
            instance_id=instance_id,
        )
        client.wait_for_workflow_start(instance_id, timeout_in_seconds=15)

        # Wait for paint fan-out + KITE retry before raising shipment-confirmed
        time.sleep(3)
        client.raise_workflow_event(
            instance_id=instance_id,
            event_name="shipment-confirmed",
            data={"carrier": "polar-express"},
        )

        state = client.wait_for_workflow_completion(
            instance_id,
            fetch_payloads=True,
            timeout_in_seconds=45,
        )
        print(f"INSTANCE_ID={instance_id}", flush=True)
        print("SHIPMENT_OUTPUT=" + (state.serialized_output or "{}"), flush=True)

        while True:
            time.sleep(10)
    finally:
        client.close()
        runtime.shutdown()


if __name__ == "__main__":
    main()
