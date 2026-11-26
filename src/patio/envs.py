# -*- coding: utf-8 -*-
# @Author: zibai.gj

# -*- coding: utf-8 -*-
# @Author: zibai.gj
# @Time  : 2025-03-07

import os

from patio.config import DEFAULT_PATIO_PORT

# Inference Engine Config
INFERENCE_ENGINE = os.getenv("INFERENCE_ENGINE", "sglang")
INFERENCE_ENGINE_VERSION = os.getenv("INFERENCE_ENGINE_VERSION", "v0.5.3")
INFERENCE_ENGINE_ENDPOINT = os.getenv("INFERENCE_ENGINE_ENDPOINT")

# Prometheus
PROMETHEUS_MULTIPROC_DIR = os.getenv("PROMETHEUS_MULTIPROC_DIR", "/tmp/patio/metrics/")

# Standard Inference Engine Metrics
METRIC_SCRAPE_PATH = os.getenv("METRIC_SCRAPE_PATH", "/metrics")

# Topo
TOPO_TYPE = os.getenv("TOPO_TYPE")
TOPO_CONFIG_FILE = os.getenv("TOPO_CONFIG_FILE", "/etc/patio/instance-config.yaml")
ROUTER_ROLE_NAME = os.getenv("ROUTER_ROLE_NAME") or os.getenv("SGL_ROUTER_ROLE_NAME")
ROUTER_PORT = os.getenv("ROUTER_PORT") or os.getenv("SGL_ROUTER_PORT")
TOPO_CONNECT_TIMEOUT = float(os.getenv("TOPO_CONNECT_TIMEOUT", "3"))
TOPO_HEALTH_CHECK_TIMEOUT = float(os.getenv("TOPO_HEALTH_CHECK_TIMEOUT", "30"))
TOPO_REGISTER_TIMEOUT = float(os.getenv("TOPO_REGISTER_TIMEOUT", "10"))
SCHEDULER_ROLE_NAME = os.getenv("SCHEDULER_ROLE_NAME")
_topo_register_endpoint = os.getenv("TOPO_REGISTER_ENDPOINT")

# Patio config
HEALTH_CHECK_INTERVAL = os.getenv("HEALTH_CHECK_INTERVAL", 300)
HEARTBEAT_INTERVAL = os.getenv("HEARTBEAT_INTERVAL", 10)

# RBG Env
GROUP_NAME = os.getenv("RBG_GROUP_NAME")
ROLE_NAME = os.getenv("RBG_ROLE_NAME")
ROLE_INDEX = os.getenv("RBG_ROLE_INDEX")

LWS_GROUP_SIZE = os.getenv("LWS_GROUP_SIZE")


# FPM observation plane (read at call time, not import time, so --fpm can override env)
def get_fpm_settings() -> dict:
    return {
        "enabled": os.getenv("PATIO_FPM_ENABLED", "false"),
        "ipc_base": os.getenv("FPM_IPC_BASE"),
        "dp_ranks": os.getenv("FPM_DP_RANKS", "0"),
        "max_age_seconds": float(os.getenv("FPM_MAX_AGE_SECONDS", "15")),
    }


# Load observation plane (read at call time, same discipline as FPM)
def get_load_settings() -> dict:
    return {
        "enabled": os.getenv("PATIO_LOAD_ENABLED", "false"),
        "engine_endpoint": os.getenv(
            "INFERENCE_ENGINE_ENDPOINT", "http://localhost:30000"
        ),
        "interval_seconds": float(os.getenv("LOAD_POLL_INTERVAL_SECONDS", "5")),
        "max_age_seconds": float(os.getenv("LOAD_MAX_AGE_SECONDS", "15")),
    }


# KV observation plane (read at call time, same discipline as FPM)
def get_kv_settings() -> dict:
    return {
        "enabled": os.getenv("PATIO_KV_ENABLED", "false"),
        "sub_endpoint": os.getenv("KV_EVENTS_ENDPOINT", "tcp://127.0.0.1:5557"),
        "relay_endpoint": os.getenv("KV_RELAY_ENDPOINT", "tcp://*:5558"),
    }


def get_topo_register_endpoint() -> str | None:
    if _topo_register_endpoint:
        return _topo_register_endpoint
    if SCHEDULER_ROLE_NAME and GROUP_NAME:
        return f"http://{GROUP_NAME}-{SCHEDULER_ROLE_NAME}-0.{GROUP_NAME}-{SCHEDULER_ROLE_NAME}:{DEFAULT_PATIO_PORT}"
    return None
