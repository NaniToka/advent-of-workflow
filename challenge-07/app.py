from datetime import timedelta
import os
import time

from dapr.ext.workflow import (
    DaprWorkflowClient,
    DaprWorkflowContext,
    RetryPolicy,
    WorkflowActivityContext,
    WorkflowRuntime,
)
from dapr.ext.workflow._durabletask.task import TaskFailedError

BOOKING_RETRY_POLICY = RetryPolicy(
    first_retry_interval=timedelta(milliseconds=200),
    max_number_of_attempts=3,
    backoff_coefficient=2.0,
    max_retry_interval=timedelta(seconds=2),
)

BOOKING_INPUT = {
    "bookingId": "BK-12",
    "toy": "TRAIN",
    "quantity": 40,
    "wrappingLine": "WL-2",
    "sleighBay": "BAY-4",
    "pilot": "Rudolph",
    "pilotAvailable": False,
}


def reserve_stock(ctx: WorkflowActivityContext, booking: dict) -> str:
    return f"reserved:{booking['quantity']}:{booking['toy']}"


def reserve_wrapping_line(ctx: WorkflowActivityContext, booking: dict) -> str:
    return f"reserved:{booking['wrappingLine']}"


def reserve_sleigh_bay(ctx: WorkflowActivityContext, booking: dict) -> str:
    return f"reserved:{booking['sleighBay']}"


def assign_pilot(ctx: WorkflowActivityContext, booking: dict) -> str:
    if not booking.get("pilotAvailable", False):
        raise RuntimeError(f"pilot unavailable: {booking['pilot']}")
    return f"assigned:{booking['pilot']}"


def release_stock(ctx: WorkflowActivityContext, booking: dict) -> str:
    return f"released:{booking['quantity']}:{booking['toy']}"


def release_wrapping_line(ctx: WorkflowActivityContext, booking: dict) -> str:
    return f"released:{booking['wrappingLine']}"


def release_sleigh_bay(ctx: WorkflowActivityContext, booking: dict) -> str:
    return f"released:{booking['sleighBay']}"


def book_sleigh_run(ctx: DaprWorkflowContext, booking: dict):
    completed_steps: list[str] = []
    pending_compensations: list[tuple[str, object]] = []

    steps = [
        ("reserve_stock", reserve_stock, ("release_stock", release_stock)),
        ("reserve_wrapping_line", reserve_wrapping_line, ("release_wrapping_line", release_wrapping_line)),
        ("reserve_sleigh_bay", reserve_sleigh_bay, ("release_sleigh_bay", release_sleigh_bay)),
        ("assign_pilot", assign_pilot, None),
    ]

    for step_name, activity, compensation in steps:
        try:
            yield ctx.call_activity(
                activity,
                input=booking,
                retry_policy=BOOKING_RETRY_POLICY,
            )
            completed_steps.append(step_name)
            if compensation is not None:
                pending_compensations.append(compensation)
        except TaskFailedError as err:
            reason = err.details.message if err.details and err.details.message else str(err)
            compensations_ran: list[str] = []
            for comp_name, comp_activity in reversed(pending_compensations):
                yield ctx.call_activity(comp_activity, input=booking)
                compensations_ran.append(comp_name)

            return {
                "bookingId": booking["bookingId"],
                "status": "compensated",
                "failedStep": step_name,
                "failureReason": reason,
                "completedSteps": completed_steps,
                "compensations": compensations_ran,
                "compensationsRun": len(compensations_ran),
            }

    return {
        "bookingId": booking["bookingId"],
        "status": "booked",
        "completedSteps": completed_steps,
        "compensations": [],
        "compensationsRun": 0,
    }


def main() -> None:
    runtime = WorkflowRuntime()
    runtime.register_workflow(book_sleigh_run)
    runtime.register_activity(reserve_stock)
    runtime.register_activity(reserve_wrapping_line)
    runtime.register_activity(reserve_sleigh_bay)
    runtime.register_activity(assign_pilot)
    runtime.register_activity(release_stock)
    runtime.register_activity(release_wrapping_line)
    runtime.register_activity(release_sleigh_bay)
    runtime.start()

    try:
        client = DaprWorkflowClient()
        instance_id = client.schedule_new_workflow(
            workflow=book_sleigh_run,
            input=BOOKING_INPUT,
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
