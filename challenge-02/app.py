import os
import time

from dapr.ext.workflow import (
    DaprWorkflowClient,
    DaprWorkflowContext,
    WorkflowActivityContext,
    WorkflowRuntime,
    when_all,
)

TOY_CATALOGUE = {
    "TRAIN": {"weightGrams": 1200, "defective": False},
    "DOLL": {"weightGrams": 450, "defective": False},
    "KITE": {"weightGrams": 300, "defective": False},
    "ROBOT": {"weightGrams": 2100, "defective": False},
    "DRUM": {"weightGrams": 950, "defective": False},
    "BLOCKS": {"weightGrams": 600, "defective": False},
    "PUZZLE": {"weightGrams": 350, "defective": False},
    "YOYO": {"weightGrams": 80, "defective": True},
}

SAMPLE_CRATE = {
    "crateId": "CR-7",
    "toys": ["TRAIN", "DOLL", "KITE", "ROBOT", "YOYO", "DRUM"],
}

wfr = WorkflowRuntime()


@wfr.activity(name="manufacture")
def manufacture(ctx: WorkflowActivityContext, toy_code: str) -> dict:
    """Look up a toy in the catalogue and return its weight and defect flag."""
    spec = TOY_CATALOGUE[toy_code]
    return {
        "toy": toy_code,
        "weightGrams": spec["weightGrams"],
        "defective": spec["defective"],
    }


@wfr.workflow(name="build_crate")
def build_crate(ctx: DaprWorkflowContext, crate: dict) -> dict:
    """Fan out manufacture activities in parallel and fan in the crate manifest."""
    tasks = [ctx.call_activity(manufacture, input=toy) for toy in crate["toys"]]
    results = yield when_all(tasks)

    defective_toys = [item["toy"] for item in results if item["defective"]]
    total_weight = sum(
        item["weightGrams"] for item in results if not item["defective"]
    )

    return {
        "crateId": crate["crateId"],
        "totalToys": len(results),
        "builtToys": len(results) - len(defective_toys),
        "defectiveToys": defective_toys,
        "totalWeightGrams": total_weight,
    }


def main() -> None:
    wfr.start()
    try:
        wf_client = DaprWorkflowClient()
        instance_id = wf_client.schedule_new_workflow(
            workflow=build_crate,
            input=SAMPLE_CRATE,
        )
        print(f"Started workflow instance: {instance_id}", flush=True)

        state = wf_client.wait_for_workflow_completion(
            instance_id,
            timeout_in_seconds=30,
        )
        if state is None:
            raise RuntimeError(f"Workflow {instance_id} did not return state")

        print(f"Workflow status: {state.runtime_status.name}", flush=True)
        print("Workflow output:", flush=True)
        print(state.serialized_output, flush=True)

        keep_alive = int(os.environ.get("KEEP_ALIVE_SECONDS", "2"))
        if keep_alive > 0:
            time.sleep(keep_alive)
    finally:
        wfr.shutdown()


if __name__ == "__main__":
    main()
