# Patio 实现汇总

> 本文 consolidation `src/patio` 的**实际实现**，基线 **`feat/fpm-fold` @ 468aecb**
> （「fold FPM/load/KV bridges into Patio」+「discovery gating callbacks with OTel spans and metrics」）。
> 基座分支（main / feat/role-clip）只有 topo client + EngineCollector + LoRA，**不含**本文的执行器/门控/三桥/遥测。
> 路径相对 `src/patio/`。dynamo `design/e2e-observability/form-d-rbg-native.md` 的现网验收即基于本增强构建。

## 1. 定位与双模式

FastAPI + uvicorn sidecar，默认端口 **9091**（`config.py:15`）。`app.py:303-310` 双模式：

- **增强模式**：传 `--instance-info` + `--events-config` → `PatioApplication`（`application.py`），
  FastAPI startup/shutdown 挂钩（`app.py:163-169`）。注册插件 + discovery 回调、hook 经 `telemetry.wrap_hook`
  包装、启动后 `refresh_gate_state`、心跳仅在 start 含 `router_onboard` 时启用、offboard 信号处理后停心跳。
- **旧模式**：否则走 `run_topo_client`（wait_engine_ready → register → SIGTERM unregister → 心跳线程，`app.py:119-139`）。

三个观测面开关 `--fpm` / `--load` / `--kv`（flag > env > 默认 off，`app.py:177-228,294-301`）。
信号源选择（`application.py:130-144`）：有 `LIFECYCLE_RI_NAME` + K8s 时按 `LIFECYCLE_SIGNAL_SOURCE`
（默认 kubernetes，可选 file），否则 MemorySignalSource。

## 2. 生命周期执行器（`events/`）

串行执行器（`executor.py`）：

- start/end 带重试（默认 60 次 × 3s，`:79-117`）；`run_once` 每轮至多执行 **1 个 hook**（`:133-242`）；
  同信号最小间隔 `signal_interval`（`:129-131,74`）；清除前重读信号防竞态（`:198-211`）；
  `run_forever` 轮询失败不退出（`:244-262`）。
- `loader.py:59` 强制 YAML 顶层仅 `event_callbacks`；`models.py:30-44` 信号必须 `key=value`；
  `registry.py:16` `register_callback` 装饰器。

**回调**（plugins/）：sglang / vllm 各 `engine_wait_ready` / `router_onboard` / `router_offboard`
（`plugins/sglang.py:16-29`，vllm 同构）；`discovery.py:19-28` 新增 `discovery_offboard`（删 Pod label）/
`discovery_onboard`（置 "true"），均刷新 gate gauge。

## 3. serving 门控与信号源（`lifecycle/`）

信号 = label `key=value`：

- `signal_label.py:13`：读/清 RoleInstance（默认 `workloads.x-k8s.io/v1alpha2/roleinstances`，`:38-44`），
  merge-patch 置 None 清除（`:101-120`）。
- `signal_file.py:28`：读 downwardAPI 文件（默认 `/etc/patio/pod-labels`，`:37`），清除仍走 API。
- `pod_labels.py:15`：get/patch 本 Pod labels。
- serving label **`patio.com/serving`**（`telemetry.py:39`），== "true" 置 gate=1（`:105-107`）。

## 4. 生命周期遥测（`lifecycle/telemetry.py`）

**OTel span**（唯一 OTel 位置，`:52-62` 自建 TracerProvider，`OTEL_EXPORTER_OTLP_ENDPOINT` 存在时
OTLP gRPC BatchSpanProcessor，tracer 名 `patio.lifecycle`）：

- root span **`patio.reconcile.pass`**，attrs `patio.signal` / `patio.marker.key` / `patio.marker.value` / `patio.outcome`（`:70-77`）；
- 子 span = 回调名，attr `patio.callback` / `patio.outcome`（`:79-81`），outcome=success|fail。

**Prometheus 指标**（注册于 `patio_registry`，无 OTel meter）：

| 指标 | 类型 | labels |
|---|---|---|
| `patio_reconcile_pass_total` | Counter | outcome |
| `patio_reconcile_callback_duration_seconds` | Histogram | callback, outcome |
| `patio_serving_gate_state` | Gauge | —（1=带 serving label，0=否） |

## 5. 观测桥（`metrics/`）

### FPM 桥（`fpm.py` / `forward_pass_metrics.py`）

ZMQ SUB 连 `{FPM_IPC_BASE}.{rank}`（`:174`），labels `worker_id,dp_rank`。`forward_pass_metrics.py`
msgspec schema v1，`is_idle()`（`:197`）。wall_time==0 心跳只刷活性（`:139`）；stale > max_age（`:149-159`）。

- gauge：`sglang_fpm_wall_time_seconds`、`sglang_fpm_scheduled_{7 字段}`、`sglang_fpm_queued_{6 字段}`、
  `sglang_fpm_frame_timestamp_seconds`、`sglang_fpm_stale`
- counter：`sglang_fpm_frame_gaps_total`、`sglang_fpm_unknown_version_total`

### KV 事件桥（`kv_events.py` / `kv_events_schema.py`）

labels `dp_rank`；SUB 5557 → PUB 5558 中继（原始字节先转发再解码，`:129-131`）；schema vendored SGLang v0.5.21。

- counter：`sglang_kv_blocks_stored_total` / `blocks_removed_total` / `cache_clears_total` / `seq_gaps_total` / `decode_errors_total`
- gauge：`sglang_kv_cached_blocks`（stored−removed 钳 0）、`sglang_kv_last_event_timestamp_seconds`（无 stale）

### 负载快照桥（`load_snapshot.py`）

GET `/v1/loads?include=core`（`:117`），13 个 `sglang_load_*` gauge（`:27-41`）+
`sglang_load_snapshot_timestamp_seconds` / `sglang_load_stale` / `sglang_load_poll_errors_total`。

### 引擎指标抓取 + 标准化（`engine_collector.py` / `standard_rules.py` / `engine_metric_rules.py`）

HTTP 拉引擎 `/metrics`，按规则**只改名**（保留 samples/labels/exemplar）统一到 `patio:*`：
`patio:num_requests_running` / `num_requests_waiting` / `time_to_first_token_seconds` /
`time_per_output_token_seconds` / `inter_token_latency_seconds` / `e2e_request_latency_seconds` /
`gpu_cache_usage_perc`（vLLM 7 条、SGLang 6 条）。

### Patio 自身 HTTP 指标（`metrics.py`）

`http_requests_total`（Counter）、`http_request_latency_seconds`（Histogram），独立 `patio_registry`，
middleware 采集（`app.py:40-59`，`/metrics` 自身排除）。

## 6. adapters（`adapters/`）

- **router**（`router/base.py` add/remove/query(MembershipState)）：sglang POST `/workers`（202+worker_id，`:50-69`），
  remove 按 URL 查 id 再 DELETE（DNS 消失/404 视为成功，`:94-122`）；vllm POST `/instances/add|remove`（`:61-81`）。
- **engine probe**：ready（sglang `/health`，vllm 复用旧 client）；**quiescent** = 引擎 `/metrics` 中
  running+waiting/queue 全 0（sglang.py:60-66、vllm.py:48-54）。
- LoRA 不在 adapters，在 `engine/` + `api/lora_router`。

## 7. HTTP API（`api/`）

`GET /` / `/metrics` / `/health`（`server_router.py:15-33`）；`POST /load_lora_adapter` / `/unload_lora_adapter`
（`lora_router.py:18,33`）。**无新增 topo/callback/lifecycle HTTP 端点**——topo 注册走 `topo/` 客户端线程，非 HTTP API。

## 8. 配置与 env 开关（`config.py` / `envs.py` / `application.py`）

端口 9091。关键 env（默认值）：

- 执行器：`EVENT_POLL_INTERVAL=1`、`EVENT_CALLBACK_RETRY_TIMES=60`、`EVENT_CALLBACK_RETRY_INTERVAL=3`、
  `EVENT_SIGNAL_INTERVAL=1`、`EVENTS_CONFIG`。
- 生命周期：`LIFECYCLE_RI_NAME` / `RI_NAMESPACE` / `RI_API_GROUP` / `RI_API_VERSION` / `RI_PLURAL` /
  `API_TIMEOUT=10` / `SIGNAL_SOURCE=kubernetes` / `SIGNAL_FILE=/etc/patio/pod-labels`。
- FPM：`PATIO_FPM_ENABLED=false` + `FPM_IPC_BASE` / `FPM_DP_RANKS=0` / `FPM_MAX_AGE_SECONDS=15`。
- load：`PATIO_LOAD_ENABLED=false` + `LOAD_POLL_INTERVAL_SECONDS=5` / `LOAD_MAX_AGE_SECONDS=15`。
- KV：`PATIO_KV_ENABLED=false` + `KV_EVENTS_ENDPOINT=tcp://127.0.0.1:5557` / `KV_RELAY_ENDPOINT=tcp://*:5558`。
- 其他：`HEARTBEAT_INTERVAL=10`、`POD_IP`、`INFERENCE_ENGINE=sglang`、`METRIC_SCRAPE_PATH=/metrics`。

## 9. doc/ 现状与差距

现有 doc（README / api_protocol / engine / metrics / examples / topo）**只覆盖基座**：
api_protocol 仅数据模型、engine 仅 LoRA 接口、metrics 仅 HTTP 指标 + EngineCollector + SGLang 改名表、
examples 仅 env+启动（K8s "Coming soon"）、**topo.md 为空文件**。

**本文补齐的增强（此前未入 doc）**：events 执行器与 5 回调、最小间隔/心跳停用语义、lifecycle 信号源
（RI label / downwardAPI）与 `patio.com/serving` 门控、OTel span 与 `patio_reconcile_*` / `patio_serving_gate_state`、
FPM/KV/load 三桥全部 `sglang_fpm_*` / `sglang_kv_*` / `sglang_load_*` 指标与 `PATIO_*_ENABLED` env、
adapters 与 quiescent 判定、`--events-config/--fpm/--load/--kv` CLI。

## 10. 来源

- `src/patio/{app,application}.py`、`events/`、`lifecycle/`、`metrics/`、`adapters/`、`api/`、`config.py`、`envs.py`
- 基线 `feat/fpm-fold` @ 468aecb（commit 294868b fold bridges、468aecb discovery gating OTel）
- dynamo `design/e2e-observability/patio-inference-kit-iteration-direction.md` / `form-d-rbg-native.md`（现网验收映射）