#!/usr/bin/env bash
set -euo pipefail

# Stage 5 控制变量消融压测脚本（必须在 Release -O3 构建下运行）
# 注意：WAL 临时文件必须放在真实 ext4 磁盘目录（build_release/），绝不能放 /tmp（WSL2 下 /tmp 为 tmpfs 内存盘，会让 fdatasync 变成空操作！）
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SERVER_BIN="${ROOT_DIR}/build_release/lightning_server"
BENCH_BIN="${ROOT_DIR}/build_release/kv_bench"
PORT="${BENCH_PORT:-16379}"
TMP_WAL="${ROOT_DIR}/build_release/.bench_ext4_wal_$$.wal"
SERVER_PID=""

if [[ ! -x "${SERVER_BIN}" || ! -x "${BENCH_BIN}" ]]; then
    echo "Error: build_release/lightning_server or build_release/kv_bench not found." >&2
    echo "Please run: cmake --build build_release" >&2
    exit 1
fi

cleanup() {
    if [[ -n "${SERVER_PID}" ]] && kill -0 "${SERVER_PID}" 2>/dev/null; then
        kill -INT "${SERVER_PID}" 2>/dev/null || true
        wait "${SERVER_PID}" 2>/dev/null || true
    fi
    rm -f "${TMP_WAL}"
}
trap cleanup EXIT

wait_for_port() {
    local port="$1"
    python3 - "$port" << 'PY'
import socket, sys, time
port = int(sys.argv[1])
deadline = time.monotonic() + 3.0
while time.monotonic() < deadline:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=0.2):
            sys.exit(0)
    except OSError:
        time.sleep(0.02)
sys.exit(1)
PY
}

run_case() {
    local label="$1"
    local workers="$2"
    local shards="$3"
    local wal_arg="$4"     # "-" 表示关闭 WAL，否则传 ext4 磁盘路径
    local sync_mode="$5"   # always | none
    local workload="$6"
    local clients="$7"
    local requests="$8"
    local pipeline="$9"
    local warmup="${10}"

    rm -f "${TMP_WAL}"

    echo "================================================================"
    echo "CASE: ${label}"
    echo "  Server: workers=${workers}, shards=${shards}, wal=${wal_arg}, sync=${sync_mode}"

    "${SERVER_BIN}" "${PORT}" "${wal_arg}" "${workers}" "${shards}" "${sync_mode}" >/dev/null 2>&1 &
    SERVER_PID=$!

    if ! wait_for_port "${PORT}"; then
        echo "Error: server failed to listen on port ${PORT}" >&2
        exit 1
    fi

    "${BENCH_BIN}" \
        --port "${PORT}" \
        --workload "${workload}" \
        --clients "${clients}" \
        --requests "${requests}" \
        --pipeline "${pipeline}" \
        --warmup "${warmup}"

    kill -INT "${SERVER_PID}"
    wait "${SERVER_PID}"
    SERVER_PID=""
    rm -f "${TMP_WAL}"
}

echo "==================== Stage 5 Benchmark Environment ===================="
echo "Date   : $(date '+%Y-%m-%d %H:%M:%S %Z')"
echo "Kernel : $(uname -srm)"
echo "CPU    : $(lscpu | awk -F: '/Model name/{gsub(/^[ \t]+/, "", $2); print $2; exit}') ($(nproc) vCPUs)"
echo "GCC    : $(g++ --version | head -n 1)"
echo "WAL FS : $(df -T "${ROOT_DIR}/build_release" | awk 'NR==2{print $2 " on " $1}')"
echo "Build  : Release (-O3 -DNDEBUG)"
echo "======================================================================="
echo

# 组 A：KV 混合读写（50% GET / 50% SET），Pipeline=1（单请求端到端 RTT 尾延迟）
run_case "A1. KV mixed P=1  | Baseline (1W, 1S)"            1  1  "-"        always kv_mixed     16  100000  1  50
run_case "A2. KV mixed P=1  | Full Sharded (4W, 64S)"       4 64  "-"        always kv_mixed     16  100000  1  50

# 组 B：KV 混合读写，Pipeline=64（打满 CPU 饱和态，清晰暴露单锁瓶颈与多核+64分片扩展性）
run_case "B1. KV mixed P=64 | Baseline (1W, 1S)"            1  1  "-"        always kv_mixed     32 1000000 64  50
run_case "B2. KV mixed P=64 | SingleLock (4W, 1S)"          4  1  "-"        always kv_mixed     32 1000000 64  50
run_case "B3. KV mixed P=64 | Full 4W (4W, 64S)"            4 64  "-"        always kv_mixed     32 1000000 64  50
run_case "B4. KV mixed P=64 | Full 8W (8W, 64S)"            8 64  "-"        always kv_mixed     32 1000000 64  50

# 组 C：ZSet 64 榜（90% 读 / 10% 写，Pipeline=32，验证 64 分片锁与 Multi-Reactor 扩展）
run_case "C1. ZSet 64B P=32 | 1 Worker (1W, 64S)"           1 64  "-"        always zset_sharded 32  500000 32  50
run_case "C2. ZSet 64B P=32 | SingleLock (4W, 1S)"          4  1  "-"        always zset_sharded 32  500000 32  50
run_case "C3. ZSet 64B P=32 | Full 4W (4W, 64S)"            4 64  "-"        always zset_sharded 32  500000 32  50
run_case "C4. ZSet 64B P=32 | Full 8W (8W, 64S)"            8 64  "-"        always zset_sharded 32  500000 32  50

# 组 D：单热点榜 ZSet（90% 读 / 10% 写，揭示单热键下 shared_mutex 缓存行抖动与写锁阻塞）
run_case "D1. ZSet Hot P=32 | 1 Worker (1W, 64S)"           1 64  "-"        always zset_hot     32  300000 32  50
run_case "D2. ZSet Hot P=32 | 4 Workers (4W, 64S)"          4 64  "-"        always zset_hot     32  300000 32  50

# 组 E：真实 ext4 磁盘 WAL 持久化代价（纯 SET，Pipeline=1）
run_case "E1. Pure SET P=1  | Memory Only (wal=off)"        4 64  "-"        always kv_set        8   40000  1  50
run_case "E2. Pure SET P=1  | ext4 WAL (sync=none)"         4 64  "${TMP_WAL}" none   kv_set      8   40000  1  50
run_case "E3. Pure SET P=1  | ext4 WAL (sync=always)"       4 64  "${TMP_WAL}" always kv_set      8    1000  1  10

echo "================================================================"
echo "ALL STAGE 5 ABLATION BENCHMARKS COMPLETED!"
