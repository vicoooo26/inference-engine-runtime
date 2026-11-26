# Contract tests for the folded FPM observation plane (src/patio/metrics/fpm.py).
# Frames are produced with the vendored encode() and sent over a real ZMQ IPC
# PUB socket, mirroring the SGLang scheduler wire format (topic, 8B BE seq, msgpack).

import shutil
import tempfile
import time

import pytest
import zmq
from prometheus_client import REGISTRY, CollectorRegistry

from patio.app import _resolve_fpm_enabled
from patio.metrics.forward_pass_metrics import (
    ForwardPassMetrics,
    QueuedRequestMetrics,
    ScheduledRequestMetrics,
    encode,
)
from patio.metrics.fpm import FpmBridge

LABELS = {"worker_id": "w1", "dp_rank": "0"}


def make_frame(counter: int, wall_time: float = 0.25) -> bytes:
    return encode(
        ForwardPassMetrics(
            worker_id="w1",
            dp_rank=0,
            counter_id=counter,
            wall_time=wall_time,
            scheduled_requests=ScheduledRequestMetrics(
                num_prefill_requests=2,
                sum_prefill_tokens=100,
                sum_prefill_kv_tokens=1714,
                num_decode_requests=5,
                sum_decode_kv_tokens=3121,
                var_prefill_length=1.5,
                var_decode_kv_tokens=2.5,
            ),
            queued_requests=QueuedRequestMetrics(
                num_prefill_requests=1,
                num_decode_requests=3,
                sum_prefill_tokens=50,
                sum_decode_kv_tokens=400,
                var_prefill_length=0.5,
                var_decode_kv_tokens=0.25,
            ),
        )
    )


def wait_sample(registry, name, labels, pred, timeout=5.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        v = registry.get_sample_value(name, labels)
        if v is not None and pred(v):
            return v
        time.sleep(0.02)
    raise AssertionError(
        f"{name}{labels} never satisfied predicate; last={registry.get_sample_value(name, labels)}"
    )


@pytest.fixture()
def bridge_env():
    # short path: ZMQ IPC sun_path limit (~104 bytes)
    directory = tempfile.mkdtemp(prefix="fpmtest")
    ipc_base = f"ipc://{directory}/fpm"
    registry = CollectorRegistry()
    bridge = FpmBridge(registry, ipc_base=ipc_base, dp_ranks="0", max_age=15.0)
    ctx = zmq.Context()
    pub = ctx.socket(zmq.PUB)
    pub.bind(f"{ipc_base}.0")
    bridge.start()
    time.sleep(0.3)  # PUB/SUB slow joiner
    yield bridge, registry, pub
    pub.close()
    ctx.term()
    shutil.rmtree(directory, ignore_errors=True)


def send(pub, payload: bytes, seq: int) -> None:
    pub.send_multipart([b"", seq.to_bytes(8, "big"), payload])
    time.sleep(0.02)


def test_business_frame_updates_gauges(bridge_env):
    bridge, registry, pub = bridge_env
    send(pub, make_frame(1), 1)
    wait_sample(registry, "sglang_fpm_wall_time_seconds", LABELS, lambda v: v == 0.25)
    assert registry.get_sample_value("sglang_fpm_scheduled_num_prefill_requests", LABELS) == 2
    assert registry.get_sample_value("sglang_fpm_scheduled_sum_prefill_kv_tokens", LABELS) == 1714
    assert registry.get_sample_value("sglang_fpm_scheduled_num_decode_requests", LABELS) == 5
    assert registry.get_sample_value("sglang_fpm_scheduled_sum_decode_kv_tokens", LABELS) == 3121
    assert registry.get_sample_value("sglang_fpm_queued_num_prefill_requests", LABELS) == 1
    assert registry.get_sample_value("sglang_fpm_queued_num_decode_requests", LABELS) == 3
    assert registry.get_sample_value("sglang_fpm_stale", LABELS) == 0
    assert registry.get_sample_value("sglang_fpm_frame_timestamp_seconds", LABELS) > 0


def test_heartbeat_only_refreshes_timestamp(bridge_env):
    bridge, registry, pub = bridge_env
    send(pub, make_frame(1), 1)
    ts1 = wait_sample(registry, "sglang_fpm_frame_timestamp_seconds", LABELS, lambda v: v > 0)
    time.sleep(0.05)
    send(pub, make_frame(2, wall_time=0.0), 2)
    wait_sample(registry, "sglang_fpm_frame_timestamp_seconds", LABELS, lambda v: v > ts1)
    assert registry.get_sample_value("sglang_fpm_wall_time_seconds", LABELS) == 0.25
    assert registry.get_sample_value("sglang_fpm_scheduled_num_decode_requests", LABELS) == 5


def test_gap_counted(bridge_env):
    bridge, registry, pub = bridge_env
    send(pub, make_frame(1), 1)
    wait_sample(registry, "sglang_fpm_frame_timestamp_seconds", LABELS, lambda v: v > 0)
    send(pub, make_frame(5), 5)
    wait_sample(registry, "sglang_fpm_frame_gaps_total", LABELS, lambda v: v == 3)


def test_restart_rebase_no_gap(bridge_env):
    bridge, registry, pub = bridge_env
    send(pub, make_frame(5), 5)
    wait_sample(registry, "sglang_fpm_frame_timestamp_seconds", LABELS, lambda v: v > 0)
    send(pub, make_frame(2), 2)
    wait_sample(registry, "sglang_fpm_wall_time_seconds", LABELS, lambda v: v == 0.25)
    assert registry.get_sample_value("sglang_fpm_frame_gaps_total", LABELS) is None


def test_unknown_version_counted(bridge_env):
    bridge, registry, pub = bridge_env
    send(pub, b"not-msgpack", 1)
    wait_sample(registry, "sglang_fpm_unknown_version_total", None, lambda v: v == 1)
    bad_version = encode(ForwardPassMetrics(version=99, worker_id="w1"))
    send(pub, bad_version, 2)
    wait_sample(registry, "sglang_fpm_unknown_version_total", None, lambda v: v == 2)


def test_malformed_multipart_counted(bridge_env):
    bridge, registry, pub = bridge_env
    pub.send_multipart([b"", b"seq-only"])
    wait_sample(registry, "sglang_fpm_unknown_version_total", None, lambda v: v == 1)


def test_stale_and_recovery():
    directory = tempfile.mkdtemp(prefix="fpmtest")
    ipc_base = f"ipc://{directory}/fpm"
    registry = CollectorRegistry()
    bridge = FpmBridge(registry, ipc_base=ipc_base, dp_ranks="0", max_age=0.3)
    ctx = zmq.Context()
    pub = ctx.socket(zmq.PUB)
    pub.bind(f"{ipc_base}.0")
    bridge.start()
    time.sleep(0.3)
    try:
        send(pub, make_frame(1), 1)
        wait_sample(registry, "sglang_fpm_stale", LABELS, lambda v: v == 0)
        # ticker runs every 1s; stale flips within ~1.5s of silence
        wait_sample(registry, "sglang_fpm_stale", LABELS, lambda v: v == 1, timeout=6.0)
        send(pub, make_frame(2), 2)
        wait_sample(registry, "sglang_fpm_stale", LABELS, lambda v: v == 0)
    finally:
        pub.close()
        ctx.term()
        shutil.rmtree(directory, ignore_errors=True)


def test_registry_isolation(bridge_env):
    bridge, registry, pub = bridge_env
    send(pub, make_frame(1), 1)
    wait_sample(registry, "sglang_fpm_wall_time_seconds", LABELS, lambda v: v == 0.25)
    assert REGISTRY.get_sample_value("sglang_fpm_wall_time_seconds", LABELS) is None


@pytest.mark.parametrize(
    "flag,env,expected",
    [
        ("on", "false", True),
        ("off", "true", False),
        (None, "true", True),
        (None, "false", False),
        (None, None, False),
    ],
)
def test_resolve_fpm_enabled(monkeypatch, flag, env, expected):
    if env is None:
        monkeypatch.delenv("PATIO_FPM_ENABLED", raising=False)
    else:
        monkeypatch.setenv("PATIO_FPM_ENABLED", env)
    assert _resolve_fpm_enabled(flag) is expected