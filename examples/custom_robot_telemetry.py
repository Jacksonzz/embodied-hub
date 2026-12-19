"""Minimal example: integrate any Python / MuJoCo / LeRobot / ROS 2 robot script with Embodied Hub.

Run the hub first:
    embodied-hub serve

Then run this script:
    python examples/custom_robot_telemetry.py
"""
from __future__ import annotations

import math
import time

from embodied_hub.telemetry import LiveTelemetryClient
from embodied_hub.state import make_placeholder_jpeg


def main() -> None:
    hub_url = "http://127.0.0.1:8788"
    with LiveTelemetryClient(hub_url, source="custom_robot") as telemetry:
        telemetry.start_session(
            "Custom Pick & Place",
            steps=[
                {"id": "locate", "label": "Locate Object"},
                {"id": "grasp", "label": "Grasp"},
                {"id": "place", "label": "Place"},
            ],
        )
        sample_jpeg = make_placeholder_jpeg()
        telemetry.push_step("locate", "running")

        for i in range(40):
            err_mm = round(max(0.5, 10.0 - i * 0.22), 2)
            torque_nm = round(1.2 + 0.3 * math.sin(i * 0.3), 2)
            # Non-blocking (<0.05 ms on control thread)
            telemetry.push_frame(sample_jpeg, channel="head", fps=10.0)
            telemetry.push_metric(
                [
                    {"key": "residual_mm", "label": "Alignment Residual", "value": err_mm, "unit": "mm"},
                    {"key": "torque_nm", "label": "Gripper Torque", "value": torque_nm, "unit": "N·m"},
                ]
            )
            if i == 12:
                telemetry.push_step("locate", "done")
                telemetry.push_step("grasp", "running")
            elif i == 28:
                telemetry.push_step("grasp", "done")
                telemetry.push_step("place", "running")
            time.sleep(0.1)

        telemetry.push_step("place", "done")
        telemetry.push_event("Task finished cleanly", level="info")


if __name__ == "__main__":
    main()
