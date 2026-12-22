import json
import math
import os
import time

from dapr.ext.workflow import (
    DaprWorkflowClient,
    DaprWorkflowContext,
    WorkflowActivityContext,
    WorkflowRuntime,
    when_all,
)

HOUSEHOLDS_PER_SLEIGH = 50

PLAN_INPUT = {
    "planId": "PLAN-24",
    "districts": [
        {"district": "north-ridge", "households": 120},
        {"district": "glacier-bay", "households": 75},
        {"district": "aurora-flats", "households": 210},
    ],
}


def load_roster(ctx: WorkflowActivityContext, district_input: dict) -> int:
    return int(district_input["households"])


def allocate_capacity(ctx: WorkflowActivityContext, households: int) -> int:
    return math.ceil(households / HOUSEHOLDS_PER_SLEIGH)


def seal_manifest(ctx: WorkflowActivityContext, district_name: str) -> str:
    return f"MAN-{district_name}"


def plan_district(ctx: DaprWorkflowContext, district_input: dict):
    households = yield ctx.call_activity(load_roster, input=district_input)
    sleigh_loads = yield ctx.call_activity(allocate_capacity, input=households)
    manifest_id = yield ctx.call_activity(seal_manifest, input=district_input["district"])
    return {
        "district": district_input["district"],
        "households": households,
        "sleighLoads": sleigh_loads,
        "manifestId": manifest_id,
    }


def plan_station(ctx: DaprWorkflowContext, plan_input: dict):
    child_tasks = [
        ctx.call_child_workflow(plan_district, input=district)
        for district in plan_input["districts"]
    ]
    district_plans = yield when_all(child_tasks)

    return {
        "planId": plan_input["planId"],
        "districts": district_plans,
        "totalHouseholds": sum(item["households"] for item in district_plans),
        "totalSleighLoads": sum(item["sleighLoads"] for item in district_plans),
    }


def main() -> None:
    runtime = WorkflowRuntime()
    runtime.register_workflow(plan_station)
    runtime.register_workflow(plan_district)
    runtime.register_activity(load_roster)
    runtime.register_activity(allocate_capacity)
    runtime.register_activity(seal_manifest)
    runtime.start()

    try:
        client = DaprWorkflowClient()
        instance_id = client.schedule_new_workflow(
            workflow=plan_station,
            input=PLAN_INPUT,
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
