from datetime import timedelta
import json
import os
import time

from dapr.clients import DaprClient
from dapr.ext.workflow import (
    DaprWorkflowClient,
    DaprWorkflowContext,
    RetryPolicy,
    WorkflowActivityContext,
    WorkflowRuntime,
)

STATE_STORE_NAME = "statestore"

REGION_LEGS = {
    "north": 4,
    "east": 3,
    "south": 5,
    "west": 2,
}

ROUTE_INPUT = {
    "routeId": "R-9",
    "regions": ["north", "east"],
}

AIRSPACE_RETRY_POLICY = RetryPolicy(
    first_retry_interval=timedelta(milliseconds=200),
    max_number_of_attempts=3,
    backoff_coefficient=2.0,
    max_retry_interval=timedelta(seconds=2),
)


def plan_region(ctx: WorkflowActivityContext, region: str) -> dict:
    return {
        "region": region,
        "legs": REGION_LEGS[region],
    }


def check_airspace(ctx: WorkflowActivityContext, instance_id: str) -> str:
    key = f"airspace-attempts:{instance_id}"
    with DaprClient() as dapr_client:
        state = dapr_client.get_state(store_name=STATE_STORE_NAME, key=key)
        attempt = int(state.data.decode()) + 1 if state.data else 1
        dapr_client.save_state(store_name=STATE_STORE_NAME, key=key, value=str(attempt))

    if attempt == 1:
        raise RuntimeError(f"airspace check failed on attempt 1 for {instance_id}")
    return "clear"


def plan_route_v1(ctx: DaprWorkflowContext, payload: dict):
    yield ctx.wait_for_external_event("dispatch")

    planned: list[dict] = []
    for region in payload.get("regions", []):
        result = yield ctx.call_activity(plan_region, input=region)
        planned.append(result)

    total_legs = sum(item["legs"] for item in planned)
    return {
        "routeId": payload.get("routeId", "R-9"),
        "version": "v1",
        "regions": planned,
        "totalLegs": total_legs,
    }


def plan_region_child(ctx: DaprWorkflowContext, region: str):
    result = yield ctx.call_activity(plan_region, input=region)
    return result


def plan_route_v2(ctx: DaprWorkflowContext, payload: dict):
    yield ctx.wait_for_external_event("dispatch")

    planned: list[dict] = []
    for region in payload.get("regions", []):
        result = yield ctx.call_child_workflow(plan_region_child, input=region)
        planned.append(result)

    airspace = yield ctx.call_activity(
        check_airspace,
        input=ctx.instance_id,
        retry_policy=AIRSPACE_RETRY_POLICY,
    )

    total_legs = sum(item["legs"] for item in planned)
    return {
        "routeId": payload.get("routeId", "R-9"),
        "version": "v2",
        "regions": planned,
        "airspace": airspace,
        "totalLegs": total_legs,
    }


def main():
    runtime = WorkflowRuntime()
    runtime.register_workflow(plan_route_v1)
    runtime.register_workflow(plan_route_v2)
    runtime.register_workflow(plan_region_child)
    runtime.register_activity(plan_region)
    runtime.register_activity(check_airspace)
    runtime.start()

    client = DaprWorkflowClient()
    mode = os.environ.get("RUN_MODE", "upgrade_and_run")
    v1_id = os.environ.get("V1_INSTANCE_ID", "r9-v1-inflight")
    v2_id = os.environ.get("V2_INSTANCE_ID", "r9-v2-run")

    try:
        if mode == "start_v1":
            client.schedule_new_workflow(
                workflow=plan_route_v1,
                input=ROUTE_INPUT,
                instance_id=v1_id,
            )
            client.wait_for_workflow_start(v1_id, timeout_in_seconds=15)
            time.sleep(2)
        elif mode == "upgrade_and_run":
            try:
                client.purge_workflow("r9-v2-run")
            except Exception:
                pass

            client.schedule_new_workflow(
                workflow=plan_route_v2,
                input=ROUTE_INPUT,
                instance_id=v2_id,
            )
            client.wait_for_workflow_start(v2_id, timeout_in_seconds=15)

            v1_curr = client.get_workflow_state(v1_id)
            if v1_curr and v1_curr.runtime_status.name in ("RUNNING", "PENDING"):
                client.raise_workflow_event(v1_id, "dispatch", data={})
            client.raise_workflow_event(v2_id, "dispatch", data={})

            v1_state = client.wait_for_workflow_completion(v1_id, fetch_payloads=True, timeout_in_seconds=30)
            v2_state = client.wait_for_workflow_completion(v2_id, fetch_payloads=True, timeout_in_seconds=30)

            print("V1_OUTPUT=" + (v1_state.serialized_output or "{}"), flush=True)
            print("V2_OUTPUT=" + (v2_state.serialized_output or "{}"), flush=True)

            # Keep app alive so the Dapr Dev Dashboard can inspect both instances
            while True:
                time.sleep(10)
    finally:
        client.close()
        runtime.shutdown()


if __name__ == "__main__":
    main()
