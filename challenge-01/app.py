import os
import re
import time

from dapr.ext.workflow import (
    DaprWorkflowClient,
    DaprWorkflowContext,
    WorkflowActivityContext,
    WorkflowRuntime,
)

CATALOGUE = [
    ("bicycle", "BIK"),
    ("chemistry set", "CHM"),
    ("kite", "KIT"),
    ("puppy", "PUP"),
]

NICE_LIST = {
    "Ada": 92,
    "Bo": 50,
    "Cy": 31,
}

SAMPLE_LETTER = {
    "letterId": "L-0042",
    "child": "Ada",
    "text": "Dear Santa, I would like a Bicycle, a Chemistry Set and a puppy. Love, Ada",
}

wfr = WorkflowRuntime()


@wfr.activity(name="extract_wishes")
def extract_wishes(ctx: WorkflowActivityContext, letter: dict) -> dict:
    """Return matching wish codes from the letter text in catalogue order."""
    lowered = letter["text"].lower()
    wishes = [code for keyword, code in CATALOGUE if keyword in lowered]
    return {
        "letterId": letter["letterId"],
        "child": letter["child"],
        "wishes": wishes,
    }


@wfr.activity(name="check_nice_list")
def check_nice_list(ctx: WorkflowActivityContext, payload: dict) -> dict:
    """Look up the child's nice-list score and forward it with the wishes."""
    score = NICE_LIST.get(payload["child"], 0)
    return {
        "letterId": payload["letterId"],
        "child": payload["child"],
        "wishes": payload["wishes"],
        "niceScore": score,
    }


@wfr.activity(name="assign_gift")
def assign_gift(ctx: WorkflowActivityContext, payload: dict) -> dict:
    """Assign a gift code from the first wish and score, or coal below 70."""
    digits_match = re.search(r"\d+", payload["letterId"])
    digits = digits_match.group(0) if digits_match else payload["letterId"]

    wishes = payload["wishes"]
    score = payload["niceScore"]

    if score >= 70 and wishes:
        gift_code = f"GIFT-{wishes[0]}-{digits}"
    else:
        gift_code = f"COAL-{digits}"

    return {
        "letterId": payload["letterId"],
        "child": payload["child"],
        "wishes": wishes,
        "niceScore": score,
        "giftCode": gift_code,
    }


@wfr.workflow(name="process_letter")
def process_letter(ctx: DaprWorkflowContext, letter: dict) -> dict:
    """Process a letter through extract_wishes -> check_nice_list -> assign_gift."""
    extracted = yield ctx.call_activity(extract_wishes, input=letter)
    scored = yield ctx.call_activity(check_nice_list, input=extracted)
    assignment = yield ctx.call_activity(assign_gift, input=scored)
    return assignment


def main() -> None:
    wfr.start()
    try:
        wf_client = DaprWorkflowClient()
        instance_id = wf_client.schedule_new_workflow(
            workflow=process_letter,
            input=SAMPLE_LETTER,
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

        # Keep the worker alive when requested so Dev Dashboard can inspect Event History.
        keep_alive = int(os.environ.get("KEEP_ALIVE_SECONDS", "2"))
        if keep_alive > 0:
            time.sleep(keep_alive)
    finally:
        wfr.shutdown()


if __name__ == "__main__":
    main()
