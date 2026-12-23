from contextlib import asynccontextmanager
from datetime import timedelta
import json
import os
from typing import Any, Optional

import grpc
from dapr.ext.workflow import (
    DaprWorkflowClient,
    DaprWorkflowContext,
    WorkflowRuntime,
)
from fastapi import FastAPI, HTTPException, Request, status
from fastapi.responses import JSONResponse
from pydantic import BaseModel
import uvicorn

DEFAULT_LAUNCH_INPUT = {
    "missionId": "XMAS-26",
    "stages": ["fuel", "align-gyros", "warm-engines"],
    "holdSeconds": 30,
}


def run_stage(ctx: DaprWorkflowContext, stage: str):
    """Child workflow representing a single launch stage."""
    if False:
        yield
    return {"stage": stage, "status": "complete"}


def launch_sequence(ctx: DaprWorkflowContext, payload: dict):
    """Parent launch workflow: child stages with durable timers, then go-no-go gate and ignite."""
    mission_id = payload.get("missionId", "XMAS-26")
    stages = payload.get("stages", [])
    hold_seconds = int(payload.get("holdSeconds", 30))

    completed: list[dict[str, str]] = []
    for idx, stage in enumerate(stages):
        stage_result = yield ctx.call_child_workflow(run_stage, input=stage)
        completed.append(stage_result)
        if idx < len(stages) - 1 and hold_seconds > 0:
            yield ctx.create_timer(timedelta(seconds=hold_seconds))

    decision_payload = yield ctx.wait_for_external_event("go-no-go")
    decision = (
        decision_payload.get("decision")
        if isinstance(decision_payload, dict)
        else decision_payload
    )

    if decision == "go":
        ignite_result = yield ctx.call_child_workflow(run_stage, input="ignite")
        completed.append(ignite_result)
        final_status = "launched"
    else:
        final_status = "scrubbed"

    return {
        "missionId": mission_id,
        "status": final_status,
        "stagesCompleted": len(completed),
        "stages": completed,
    }


wf_runtime = WorkflowRuntime()
wf_runtime.register_workflow(launch_sequence)
wf_runtime.register_workflow(run_stage)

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


app = FastAPI(title="Mission Control Launch API", lifespan=lifespan)


class StartLaunchRequest(BaseModel):
    missionId: str = DEFAULT_LAUNCH_INPUT["missionId"]
    stages: list[str] = DEFAULT_LAUNCH_INPUT["stages"]
    holdSeconds: int = DEFAULT_LAUNCH_INPUT["holdSeconds"]
    instanceId: Optional[str] = None


class GoNoGoRequest(BaseModel):
    decision: str = "go"


class RerunRequest(BaseModel):
    eventId: int
    newInstanceId: Optional[str] = None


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
        "missionId": body.missionId,
        "stages": body.stages,
        "holdSeconds": body.holdSeconds,
    }
    instance_id = client.schedule_new_workflow(
        workflow=launch_sequence,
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
        "createdAt": state.created_at.isoformat() if state.created_at else None,
        "lastUpdatedAt": state.last_updated_at.isoformat() if state.last_updated_at else None,
        "input": json.loads(state.serialized_input) if state.serialized_input else None,
        "output": json.loads(state.serialized_output) if state.serialized_output else None,
        "failureDetails": str(state.failure_details) if state.failure_details else None,
    }


@app.get("/launches/{instance_id}/history")
def get_launch_history(instance_id: str):
    client = _require_client()
    try:
        history = client.get_workflow_history(instance_id)
    except grpc.RpcError as exc:
        _handle_grpc_error(exc)
    return {
        "instanceId": instance_id,
        "events": [
            {
                "eventId": ev.event_id,
                "eventType": ev.event_type.name,
                "timestamp": ev.timestamp.isoformat() if ev.timestamp else None,
                "isRerunnable": ev.is_rerunnable,
            }
            for ev in history
        ],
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


@app.post("/launches/{instance_id}/terminate")
def terminate_launch(instance_id: str):
    client = _require_client()
    try:
        client.terminate_workflow(instance_id)
    except grpc.RpcError as exc:
        _handle_grpc_error(exc)
    return {"instanceId": instance_id, "action": "terminated"}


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


@app.post("/launches/{instance_id}/rerun")
def rerun_launch(instance_id: str, body: RerunRequest):
    client = _require_client()
    state = client.get_workflow_state(instance_id, fetch_payloads=False)
    if state is None:
        raise HTTPException(status_code=404, detail=f"Instance '{instance_id}' not found")
    if state.runtime_status.name in ("RUNNING", "PENDING", "SUSPENDED"):
        raise HTTPException(
            status_code=400,
            detail=f"Instance '{instance_id}' must be finished before rerunning (status={state.runtime_status.name})",
        )
    try:
        history = client.get_workflow_history(instance_id)
        matching = [ev for ev in history if ev.event_id == body.eventId and ev.is_rerunnable]
        if not matching:
            raise HTTPException(
                status_code=404,
                detail=f"Rerunnable eventId {body.eventId} not found in instance '{instance_id}'",
            )
        new_id = client.rerun_workflow_from_event(
            instance_id=instance_id,
            event_id=body.eventId,
            new_instance_id=body.newInstanceId,
        )
    except grpc.RpcError as exc:
        _handle_grpc_error(exc)
    return {"sourceInstanceId": instance_id, "eventId": body.eventId, "newInstanceId": new_id}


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
