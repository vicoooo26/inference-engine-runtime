"""Engine-agnostic serving-gate callbacks for service-discovery stacks.

The persistent serving state lives in the Pod label ``patio.com/serving``;
discovery Services select on it, so removing the label drops this Pod from
the router's EndpointSlice view without touching any operator resource.
"""

from __future__ import annotations

from patio.events.registry import register_callback
from patio.lifecycle.pod_labels import KubernetesPodLabelClient
from patio.lifecycle.telemetry import LifecycleTelemetry, SERVING_LABEL_KEY


def register_discovery_callbacks(
    pod_client: KubernetesPodLabelClient,
    telemetry: LifecycleTelemetry,
) -> None:
    @register_callback("discovery_offboard")
    async def discovery_offboard() -> None:
        # Merge patch is idempotent: removing an absent label is a no-op success.
        await pod_client.patch_labels({SERVING_LABEL_KEY: None})
        await telemetry.refresh_gate_state(pod_client)

    @register_callback("discovery_onboard")
    async def discovery_onboard() -> None:
        await pod_client.patch_labels({SERVING_LABEL_KEY: "true"})
        await telemetry.refresh_gate_state(pod_client)