import signal
import time

from dapr.ext.workflow import WorkflowActivityContext, WorkflowRuntime


def fuel_sleigh(ctx: WorkflowActivityContext, total_sleigh_loads: int) -> dict:
    return {
        "fuelKg": 90 * int(total_sleigh_loads),
        "fueledBy": "hangar",
    }


def main():
    runtime = WorkflowRuntime()
    runtime.register_activity(fuel_sleigh, name="fuel-sleigh")
    runtime.start()

    stop = False

    def _handle_sig(*_):
        nonlocal stop
        stop = True

    signal.signal(signal.SIGINT, _handle_sig)
    signal.signal(signal.SIGTERM, _handle_sig)

    print("hangar ready", flush=True)
    try:
        while not stop:
            time.sleep(1)
    finally:
        runtime.shutdown()


if __name__ == "__main__":
    main()
