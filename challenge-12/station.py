from contextlib import asynccontextmanager
from datetime import timedelta
import json
import math
import os
from typing import Optional

import grpc
from dapr.ext.workflow import (
    DaprWorkflowClient,
    DaprWorkflowContext,
    RetryPolicy,
    WorkflowActivityContext,
    WorkflowRuntime,
    when_all,
    when_any,
)
from fastapi import FastAPI, HTTPException, Request, status
from fastapi.responses import JSONResponse
from pydantic import BaseModel
import uvicorn

HANGAR_APP_ID = "hangar"

DEFAULT_LAUNCH_INPUT = {
    "launchId": "XMAS-EVE-26",
    "districts": [
        {"district": "north-ridge", "households": 120},
        {"district": "glacier-bay", "households": 75},
        {"district": "aurora-flats", "households": 210},
    ],
}

FUEL_RETRY_POLICY = RetryPolicy(
    first_retry_interval=timedelta(milliseconds=200),
    max_number_of_attempts=3,
    backoff_coefficient=2.0,
    max_retry_interval=timedelta(seconds=2),
)


def compute_district_load(ctx: WorkflowActivityContext, item: dict) -> dict:
    district = item["district"]
    households = int(item["households"])
    return {
        "district": district,
        "sleighLoads": math.ceil(households / 50),
        "manifestId": f"MAN-{district}",
    }


def plan_district(ctx: DaprWorkflowContext, item: dict):
    result = yield ctx.call_activity(compute_district_load, input=item)
    return result


def christmas_eve_launch(ctx: DaprWorkflowContext, payload: dict):
    launch_id = payload.get("launchId", "XMAS-EVE-26")
    districts = payload.get("districts", [])

    # 1. Fan-out / fan-in over districts using child workflows
    district_tasks = [ctx.call_child_workflow(plan_district, input=d) for d in districts]
    planned_districts = yield when_all(district_tasks)
    total_sleigh_loads = sum(d["sleighLoads"] for d in planned_districts)

    # 2. Cross-app activity call to hangar with RetryPolicy
    fuel_result = yield ctx.call_activity(
        "fuel-sleigh",
        input=total_sleigh_loads,
        retry_policy=FUEL_RETRY_POLICY,
        app_id=HANGAR_APP_ID,
    )

    # 3. External event (go-no-go) raced against a durable timer
    event_task = ctx.wait_for_external_event("go-no-go")
    timer_task = ctx.create_timer(timedelta(seconds=60))
    winner = yield when_any([event_task, timer_task])

    decision = "no-go"
    if winner == event_task:
        ev = event_task.get_result() or {}
        decision = ev.get("decision", "no-go")

    final_status = "launched" if decision == "go" else "scrubbed"
    return {
        "launchId": launch_id,
        "status": final_status,
        "districts": planned_districts,
        "totalSleighLoads": total_sleigh_loads,
        "fuelKg": fuel_result["fuelKg"],
        "fueledBy": fuel_result["fueledBy"],
    }


wf_runtime = WorkflowRuntime()
wf_runtime.register_workflow(christmas_eve_launch)
wf_runtime.register_workflow(plan_district)
wf_runtime.register_activity(compute_district_load)

wf_client: Optional[DaprWorkflowClient] = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global wf_client
    wf_runtime.start()
    wf_client = DaprWorkflowClient()
    try:
        yield
    finally:
        if wf_client is not None:
            wf_client.close()
        wf_runtime.shutdown()


app = FastAPI(title="Station Launch Control API", lifespan=lifespan)


class DistrictInput(BaseModel):
    district: str
    households: int


class StartLaunchRequest(BaseModel):
    launchId: str = DEFAULT_LAUNCH_INPUT["launchId"]
    districts: list[DistrictInput] = [DistrictInput(**d) for d in DEFAULT_LAUNCH_INPUT["districts"]]
    instanceId: Optional[str] = None


class GoNoGoRequest(BaseModel):
    decision: str = "go"


def _require_client() -> DaprWorkflowClient:
    if wf_client is None:
        raise HTTPException(status_code=503, detail="Workflow client not initialized")
    return wf_client


def _handle_grpc_error(exc: grpc.RpcError):
    code = exc.code()
    detail = exc.details() or str(exc)
    if code == grpc.StatusCode.NOT_FOUND:
        raise HTTPException(status_code=404, detail=detail)
    if code in (grpc.StatusCode.FAILED_PRECONDITION, grpc.StatusCode.INVALID_ARGUMENT):
        raise HTTPException(status_code=400, detail=detail)
    raise HTTPException(status_code=500, detail=detail)


@app.post("/launches", status_code=status.HTTP_202_ACCEPTED)
def start_launch(body: StartLaunchRequest, request: Request):
    client = _require_client()
    payload = {
        "launchId": body.launchId,
        "districts": [d.model_dump() for d in body.districts],
    }
    instance_id = client.schedule_new_workflow(
        workflow=christmas_eve_launch,
        input=payload,
        instance_id=body.instanceId,
    )
    status_url = str(request.url_for("get_launch_status", instance_id=instance_id))
    return JSONResponse(
        status_code=status.HTTP_202_ACCEPTED,
        content={"instanceId": instance_id, "statusUrl": status_url},
    )


@app.get("/launches/{instance_id}", name="get_launch_status")
def get_launch_status(instance_id: str):
    client = _require_client()
    state = client.get_workflow_state(instance_id, fetch_payloads=True)
    if state is None:
        raise HTTPException(status_code=404, detail=f"Instance '{instance_id}' not found")
    return {
        "instanceId": state.instance_id,
        "name": state.name,
        "runtimeStatus": state.runtime_status.name,
        "input": json.loads(state.serialized_input) if state.serialized_input else None,
        "output": json.loads(state.serialized_output) if state.serialized_output else None,
    }


@app.post("/launches/{instance_id}/pause")
def pause_launch(instance_id: str):
    client = _require_client()
    try:
        client.pause_workflow(instance_id)
    except grpc.RpcError as exc:
        _handle_grpc_error(exc)
    return {"instanceId": instance_id, "action": "paused"}


@app.post("/launches/{instance_id}/resume")
def resume_launch(instance_id: str):
    client = _require_client()
    try:
        client.resume_workflow(instance_id)
    except grpc.RpcError as exc:
        _handle_grpc_error(exc)
    return {"instanceId": instance_id, "action": "resumed"}


@app.post("/launches/{instance_id}/events/go-no-go")
def raise_go_no_go(instance_id: str, body: GoNoGoRequest):
    client = _require_client()
    try:
        client.raise_workflow_event(
            instance_id=instance_id,
            event_name="go-no-go",
            data={"decision": body.decision},
        )
    except grpc.RpcError as exc:
        _handle_grpc_error(exc)
    return {"instanceId": instance_id, "event": "go-no-go", "decision": body.decision}


@app.delete("/launches/{instance_id}")
def purge_launch(instance_id: str):
    client = _require_client()
    try:
        client.purge_workflow(instance_id)
    except grpc.RpcError as exc:
        _handle_grpc_error(exc)
    return {"instanceId": instance_id, "action": "purged"}


if __name__ == "__main__":
    port = int(os.environ.get("APP_PORT", "8000"))
    uvicorn.run(app, host="127.0.0.1", port=port)
