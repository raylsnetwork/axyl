#!/usr/bin/env bash
#
# Live reproduction: one committee member floods the other validators with `ReportBatch` requests
# of forged transactions, and each receiver recovers a signer for every entry, as many batches at
# once as the member sends. See README.md in this directory.
#
# Starts four validators (f = 1). Validator 4 is the attacker: built with the `report-flood-hook`
# cargo feature, it keeps reported batches of about 190,000 forged 10-byte entries in flight to
# chosen validators. Phases: baseline, flood validator 1, flood validators 1, 2 and 3 (every honest
# validator), attacker stopped. Each phase measures block production, per-node CPU, and the
# targets' memory and thread counts, and the script checks the targets' logs for any ban or
# reputation disconnect.
#
# With -c the attacker is armed exactly the same way but never switched on (honest control).
#
# Exit status: 0 healthy (no crash, block rate held; bug absent or fixed, or the control run),
# 1 the issue is reproduced (block production stalled or a target died or ran out of memory, with
# no ban of the attacker), 2 the run was inconclusive or could not start.

set -uo pipefail

usage() {
    cat <<EOF
Usage: $0 [-c] [-w SECS] [-k N] [-M MIB] [-A MIB] [-P] [-b BINARY] [-B BINARY] [-d WORKDIR] [-i INSTANCE_BASE]

  -c  honest control: the attacker is armed but never switched on
  -w  seconds per phase (default 120)
  -k  requests kept in flight per target (default 16)
  -M  watchdog: kill a target whose resident memory passes this many MiB (default 16384)
  -A  watchdog: kill the targets when host available memory drops below this many MiB
      (default 3072)
  -P  do not pin nodes to CPUs (by default, on 20+ cores, validators 1, 2 and 3 get 5 cores each)
  -b  attacker's node binary, built with --features report-flood-hook
      (default: build target/release/rayls-network from this checkout with the feature)
  -B  node binary of the honest validators 1, 2 and 3 (default: the attacker's binary)
  -d  directory for datadirs and logs (default: target/report-batch-flood/<timestamp>)
  -i  first --instance number, which sets the ports (default 80)
EOF
    exit 2
}

CONTROL=0
PHASE_SECS=120
CONCURRENCY=16
RSS_CAP_MB=16384
HOST_FLOOR_MB=3072
PIN=1
BIN=""
HONEST_BIN=""
WORKDIR=""
INSTANCE_BASE=80
while getopts "cw:k:M:A:Pb:B:d:i:h" opt; do
    case "$opt" in
        c) CONTROL=1 ;;
        w) PHASE_SECS=$OPTARG ;;
        k) CONCURRENCY=$OPTARG ;;
        M) RSS_CAP_MB=$OPTARG ;;
        A) HOST_FLOOR_MB=$OPTARG ;;
        P) PIN=0 ;;
        b) BIN=$OPTARG ;;
        B) HONEST_BIN=$OPTARG ;;
        d) WORKDIR=$OPTARG ;;
        i) INSTANCE_BASE=$OPTARG ;;
        *) usage ;;
    esac
done
for value in "$PHASE_SECS" "$CONCURRENCY" "$RSS_CAP_MB" "$HOST_FLOOR_MB" "$INSTANCE_BASE"; do
    [[ $value =~ ^[0-9]+$ ]] || { echo "not a number: $value"; usage; }
done

REPO=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
RUN=${WORKDIR:-$REPO/target/report-batch-flood/$(date -u +%Y%m%dT%H%M%SZ)}

N=4            # committee validators, f = 1
ATTACKER=4     # the flooding member
TARGETS=(1 2 3)
WARMUP_BLOCKS=20
DEV_ACCOUNT=0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266
# Well-known local development key of DEV_ACCOUNT, funded at genesis. Local test network only.
DEV_KEY=0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80
CLK_TCK=$(getconf CLK_TCK)
export RL_BLS_PASSPHRASE="report-batch-flood-local-only"

for tool in curl bc; do
    command -v "$tool" >/dev/null || { echo "missing required tool: $tool"; exit 2; }
done
HAVE_CAST=0
command -v cast >/dev/null && HAVE_CAST=1

if [[ -z $BIN ]]; then
    echo "building rayls-network (release) with --features report-flood-hook"
    (cd "$REPO" && flock /tmp/axyl-cargo.lock nice -n 19 cargo build --release -p rayls-network \
        --features report-flood-hook -j 4) || exit 2
    BIN=$REPO/target/release/rayls-network
fi
HONEST_BIN=${HONEST_BIN:-$BIN}
[[ -x $BIN ]] || { echo "not executable: $BIN"; exit 2; }
[[ -x $HONEST_BIN ]] || { echo "not executable: $HONEST_BIN"; exit 2; }

# CPU layout: validators 1, 2 and 3 (the targets) get 5 dedicated cores each; the attacker gets the
# rest. Rayon sizes its pool from the cores a process may use, so each target runs 3 rayon threads
# (cores minus 2).
declare -A CPUS
CORES=$(nproc)
if [[ $PIN -eq 1 && $CORES -ge 20 ]]; then
    CPUS=([1]=0-4 [2]=5-9 [3]=10-14 [4]=15-$((CORES - 1)))
else
    PIN=0
fi

addr_of() { printf '0x%040x' $((0x5eed0000 + $1)); }
rpc_port() { echo $((8546 - (INSTANCE_BASE + $1))); }
node_dir() { echo "$RUN/validator-$1"; }
node_log() { echo "$(node_dir "$1").log"; }

declare -A PIDS
log() { echo "$(date -u +%T) $*" | tee -a "$RUN/summary.txt"; }
fail() { log "INCONCLUSIVE: $*"; echo "logs and datadirs: $RUN"; exit 2; }

rpc() {
    curl -s -m 3 -H 'content-type: application/json' -d "$2" "http://127.0.0.1:$(rpc_port "$1")" \
        2>/dev/null
}

height() {
    local out
    out=$(rpc "$1" '{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}') || return 0
    [[ $out =~ \"result\":\"0x([0-9a-fA-F]+)\" ]] && echo $((16#${BASH_REMATCH[1]}))
}

# Highest block among the validators in $MEASURED: those not flooded in the current phase, or all of
# them when every honest validator is flooded. A saturated node may not answer within 3 s, so retry
# for up to 60 s before giving up.
MEASURED="1 2 3 4"
chain_height() {
    local best=-1 h v
    for _ in $(seq 1 60); do
        for v in $MEASURED; do h=$(height "$v"); [[ -n $h && $h -gt $best ]] && best=$h; done
        [[ $best -ge 0 ]] && break
        sleep 1
    done
    echo "$best"
}

alive() { kill -0 "${PIDS[$1]}" 2>/dev/null; }

# CPU ticks (utime+stime) used by a pid so far, fields 14 and 15 of /proc/<pid>/stat.
cpu_ticks() {
    local stat rest f
    stat=$(cat "/proc/$1/stat" 2>/dev/null) || { echo 0; return; }
    rest=${stat#*) }
    # shellcheck disable=SC2206
    f=($rest)
    echo $(( ${f[11]:-0} + ${f[12]:-0} ))
}

rss_mb() { awk '/^VmRSS:/ {printf "%.0f", $2/1024; exit}' "/proc/$1/status" 2>/dev/null; }
threads() { ls "/proc/$1/task" 2>/dev/null | wc -l; }
rayon_threads() { cat /proc/"$1"/task/*/comm 2>/dev/null | grep -c '^rl-rayon'; }

start_node() {
    local seq=$1
    local args=(node --datadir "$(node_dir "$seq")" --network local
        --instance $((INSTANCE_BASE + seq)) --log.stdout.format log-fmt --full --storage.v2
        --db.growth-step 1MB --consensus-db.growth-step 1MB --txpool.minimal-protocol-fee 0
        --gpo.default-suggested-fee 0 -vvv --http --http.addr 127.0.0.1 --http.api all)
    local envs=() pin=() bin=$HONEST_BIN
    if [[ $seq -eq $ATTACKER ]]; then
        bin=$BIN
        envs+=(RL_REPORT_FLOOD=1 RL_REPORT_TRIGGER="$RUN/flood"
            RL_REPORT_TARGET_ADDRS="$(addr_of 1),$(addr_of 2),$(addr_of 3)"
            RL_REPORT_CONCURRENCY="$CONCURRENCY")
    fi
    [[ $PIN -eq 1 ]] && pin=(taskset -c "${CPUS[$seq]}")
    env "${envs[@]}" "${pin[@]}" "$bin" "${args[@]}" >>"$(node_log "$seq")" 2>&1 &
    PIDS[$seq]=$!
}

stop_pid() {
    local pid=$1
    [[ -z $pid ]] && return 0
    kill -TERM "$pid" 2>/dev/null
    for _ in $(seq 1 20); do kill -0 "$pid" 2>/dev/null || break; sleep 1; done
    kill -KILL "$pid" 2>/dev/null
    return 0
}

stop_all() {
    local seq
    [[ -n ${WATCHDOG_PID:-} ]] && kill "$WATCHDOG_PID" 2>/dev/null
    [[ -n ${SENDER_PID:-} ]] && kill "$SENDER_PID" 2>/dev/null
    for seq in "${!PIDS[@]}"; do kill -TERM "${PIDS[$seq]}" 2>/dev/null; done
    for seq in "${!PIDS[@]}"; do stop_pid "${PIDS[$seq]}"; done
    PIDS=()
}
trap stop_all EXIT

wait_for() {
    local secs=$1
    shift
    for _ in $(seq 1 "$secs"); do "$@" && return 0; sleep 1; done
    return 1
}
reached() { local h; h=$(height "$1"); [[ -n $h && $h -ge $2 ]]; }

switch_on() { [[ $CONTROL -eq 1 ]] || touch "$RUN/flood-$(addr_of "$1")"; }
switch_all_off() { rm -f "$RUN"/flood-0x*; }

# The attacker's progress counters as "ok busy rejected timed_out dropped failed entries" (zeros
# before the first progress line).
attacker_counters() {
    local line
    line=$(grep -a 'REPORT FLOOD progress' "$(node_log "$ATTACKER")" 2>/dev/null | tail -1)
    local key out=""
    for key in ok busy rejected timed_out dropped failed entries; do
        out="$out $(grep -oE " $key=[0-9]+" <<<"$line" | cut -d= -f2 | grep . || echo 0)"
    done
    echo $out
}

# Kills a target before it takes the host down. Writes the reason to watchdog.txt.
watchdog() {
    local avail seq pid rss biggest biggest_rss
    while sleep 2; do
        biggest=""
        biggest_rss=0
        for seq in "${TARGETS[@]}"; do
            pid=${PIDS[$seq]}
            kill -0 "$pid" 2>/dev/null || continue
            rss=$(rss_mb "$pid")
            [[ -n $rss ]] || continue
            if [[ $rss -gt $RSS_CAP_MB ]]; then
                echo "$(date -u +%T) killed validator-$seq at ${rss} MiB resident (cap $RSS_CAP_MB)" \
                    >>"$RUN/watchdog.txt"
                kill -KILL "$pid"
            elif [[ $rss -gt $biggest_rss ]]; then
                biggest=$seq
                biggest_rss=$rss
            fi
        done
        # Out of host memory: kill the largest target, as the kernel's OOM killer would.
        avail=$(awk '/^MemAvailable:/ {printf "%.0f", $2/1024}' /proc/meminfo)
        if [[ -n $biggest && $avail -lt $HOST_FLOOR_MB ]]; then
            echo "$(date -u +%T) killed validator-$biggest at ${biggest_rss} MiB resident: host" \
                "available memory ${avail} MiB (floor $HOST_FLOOR_MB)" >>"$RUN/watchdog.txt"
            kill -KILL "${PIDS[$biggest]}"
        fi
    done
}

# How a target ended, if it did: its crash message, or the watchdog's reason.
death_of() {
    local seq=$1 why
    why=$(grep -aE 'overflowed its stack|fatal runtime error|panicked at' "$(node_log "$seq")" \
        | head -2 | tr '\n' ' ')
    [[ -z $why ]] && why=$(grep -a "validator-$seq" "$RUN/watchdog.txt" 2>/dev/null | head -1)
    echo "${why:-exited with no crash message}"
}

# --- setup ---------------------------------------------------------------------------------------
rm -rf "$RUN"
mkdir -p "$RUN/genesis/validators"
for seq in $(seq 1 "$N"); do
    "$HONEST_BIN" keytool generate validator --datadir "$RUN/validator-$seq" \
        --address "$(addr_of "$seq")" >/dev/null 2>&1 || fail "keytool validator $seq"
    cp "$RUN/validator-$seq/node-info.yaml" "$RUN/genesis/validators/validator-$seq.yaml"
done
"$HONEST_BIN" genesis --datadir "$RUN" --chain-id 0x1e7 --epoch-duration-in-secs 3600 \
    --dev-funded-account $DEV_ACCOUNT --max-header-delay-ms 1000 --min-header-delay-ms 500 \
    --consensus-registry-owner $DEV_ACCOUNT --network-admin $DEV_ACCOUNT >/dev/null 2>&1 \
    || fail "genesis"
for d in $(seq 1 "$N" | sed "s|^|$RUN/validator-|"); do
    mkdir -p "$d/genesis"
    cp "$RUN/genesis/genesis.yaml" "$RUN/genesis/committee.yaml" "$d/genesis/"
    cp "$RUN/parameters.yaml" "$d/"
done

log "repo $(git -C "$REPO" rev-parse --short HEAD 2>/dev/null), attacker binary $BIN, honest binary $HONEST_BIN"
log "$([[ $CONTROL -eq 1 ]] && echo 'CONTROL (attacker armed, never switched on), ')phase ${PHASE_SECS}s, $CONCURRENCY in flight per target"
for seq in $(seq 1 "$N"); do start_node "$seq"; done
wait_for 300 reached 1 "$WARMUP_BLOCKS" || fail "chain did not reach block $WARMUP_BLOCKS"
grep -aq 'REPORT FLOOD armed' "$(node_log "$ATTACKER")" \
    || fail "validator $ATTACKER did not arm the flood hook (binary built without --features report-flood-hook?)"
for seq in $(seq 1 "$N"); do
    log "node $seq cpus ${CPUS[$seq]:-all}, rayon threads $(rayon_threads "${PIDS[$seq]}")"
done
log "attacker: $(grep -a 'REPORT FLOOD armed' "$(node_log "$ATTACKER")" | head -1 \
    | grep -oE '(targets|entries|request_bytes|epoch)=[0-9]+' | tr '\n' ' ')"
log "all up at height $(chain_height)"

watchdog &
WATCHDOG_PID=$!

# Honest transfers through validator 1, one a second, logged with their send time; a send the node
# refuses or does not answer within 10 s is logged as FAILED.
SENT=$RUN/sent.txt
: >"$SENT"
if [[ $HAVE_CAST -eq 1 ]]; then
    (
        nonce=$(rpc 1 "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"eth_getTransactionCount\",\"params\":[\"$DEV_ACCOUNT\",\"latest\"]}" \
            | grep -oE '"result":"0x[0-9a-fA-F]+"' | grep -oE '0x[0-9a-fA-F]+')
        nonce=$((nonce))
        while true; do
            if out=$(timeout 10 cast send --async --nonce "$nonce" \
                --rpc-url "http://127.0.0.1:$(rpc_port 1)" --private-key $DEV_KEY \
                0x00000000000000000000000000000000000000aa --value 1 2>/dev/null); then
                echo "$(date +%s) $out" >>"$SENT"
                nonce=$((nonce + 1))
            else
                echo "$(date +%s) FAILED" >>"$SENT"
            fi
            sleep 1
        done
    ) &
    SENDER_PID=$!
else
    log "cast not found: no honest transfers"
fi

PHASES=$RUN/phases.txt
: >"$PHASES"
declare -A RATE=()
declare -A DIED=()

# "ok A, busy B, ..." from two attacker_counters snapshots.
counter_deltas() {
    local -a before=($1) after=($2)
    local names=(ok busy rejected "timed out" "closed unanswered" failed) i out=""
    for i in 0 1 2 3 4 5; do out="$out${out:+, }${names[i]} $((after[i] - before[i]))"; done
    echo "$out"
}

# One measurement window: block rate on the validators in $MEASURED, CPU of every node, memory and
# threads of the targets, and the attacker's requests in the window.
phase() {
    local label=$1 h0 h1 t0 t1 s secs cpu="" a0 a1
    declare -A c0
    for s in $(seq 1 "$N"); do c0[$s]=$(cpu_ticks "${PIDS[$s]}"); done
    a0=($(attacker_counters))
    h0=$(chain_height)
    t0=$(date +%s.%N)
    echo "$label $(date +%s)" >>"$PHASES"
    sleep "$PHASE_SECS"
    h1=$(chain_height)
    t1=$(date +%s.%N)
    secs=$(echo "$t1 - $t0" | bc)
    for s in $(seq 1 "$N"); do
        if alive "$s"; then
            cpu="$cpu $(( ($(cpu_ticks "${PIDS[$s]}") - ${c0[$s]}) * 100 / CLK_TCK / ${secs%.*} ))%"
        else
            cpu="$cpu dead"
        fi
    done
    RATE[$label]=$(echo "scale=2; ($h1 - $h0) / $secs" | bc)
    log "[$label] blocks $h0->$h1 on validators $MEASURED = ${RATE[$label]} blk/s; CPU v1..v4:$cpu"
    for s in "${TARGETS[@]}"; do
        if alive "$s"; then
            log "[$label]   validator-$s rss $(rss_mb "${PIDS[$s]}") MiB, threads $(threads "${PIDS[$s]}")"
        elif [[ -z ${DIED[$s]:-} ]]; then
            DIED[$s]=$label
            log "[$label]   validator-$s DIED: $(death_of "$s")"
        fi
    done
    a1=($(attacker_counters))
    # A failed request (refused or closed connection) never carried the payload.
    local sent=$(( (a1[0] + a1[1] + a1[2] + a1[3] + a1[4]) - (a0[0] + a0[1] + a0[2] + a0[3] + a0[4]) ))
    log "[$label]   attacker requests delivered ~$sent of ${a1[6]} entries each ($(counter_deltas "${a0[*]}" "${a1[*]}"))"
}

MEASURED="1 2 3 4"
phase baseline
switch_on 1
MEASURED="2 3 4"
phase "flood v1"
switch_on 2
switch_on 3
# every honest validator is flooded: measure them all
MEASURED="1 2 3 4"
phase "flood v1+v2+v3"
switch_all_off
stop_pid "${PIDS[$ATTACKER]}"
log "attacker stopped"
MEASURED="1 2 3"
phase "attacker stopped"
echo "end $(date +%s)" >>"$PHASES"
[[ -n ${SENDER_PID:-} ]] && kill "$SENDER_PID" 2>/dev/null
SENDER_PID=""
sleep 20

# --- honest transfers per phase: how many were included ------------------------------------------
if [[ $HAVE_CAST -eq 1 ]]; then
    mapfile -t BOUNDS <"$PHASES"
    for ((i = 0; i < ${#BOUNDS[@]} - 1; i++)); do
        name=${BOUNDS[i]% *}
        from=${BOUNDS[i]##* }
        to=${BOUNDS[i + 1]##* }
        inc=0
        miss=0
        refused=0
        while read -r ts hash; do
            ((ts >= from && ts < to)) || continue
            [[ $hash == FAILED ]] && { refused=$((refused + 1)); continue; }
            out=$(rpc 1 "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"eth_getTransactionReceipt\",\"params\":[\"$hash\"]}")
            if [[ $out == *blockNumber* ]]; then inc=$((inc + 1)); else miss=$((miss + 1)); fi
        done <"$SENT"
        log "[$name] honest transfers included $inc, not included $miss, send failed $refused"
    done
fi

# --- verdict -------------------------------------------------------------------------------------
# Any ban or reputation disconnect on the targets; and those naming one of the attacker's peer ids.
TARGET_LOGS=()
for s in "${TARGETS[@]}"; do TARGET_LOGS+=("$(node_log "$s")"); done
ATTACKER_IDS=$(grep -aoE '(local_peer_id|this_node)=[^ ]*12D3[A-Za-z0-9]+' "$(node_log "$ATTACKER")" \
    | grep -oE '12D3[A-Za-z0-9]+' | sort -u)
BAN_RE='peer banned|penalty resulted in ban|disconnected for reputation|penalizing inbound failure'
BANS=$(cat "${TARGET_LOGS[@]}" | grep -acE "$BAN_RE")
ATTACKER_BANS=0
for id in $ATTACKER_IDS; do
    ATTACKER_BANS=$((ATTACKER_BANS + $(cat "${TARGET_LOGS[@]}" | grep -aE "$BAN_RE" | grep -ac "$id")))
done
log "bans or reputation disconnects on validators 1-3: $BANS, naming the attacker: $ATTACKER_BANS"
[[ -s $RUN/watchdog.txt ]] && log "watchdog: $(tr '\n' ' ' <"$RUN/watchdog.txt")"

base=${RATE[baseline]}
[[ $(echo "$base > 0" | bc) -eq 1 ]] || fail "no blocks in the baseline window"
worst=${RATE["flood v1+v2+v3"]}
log "block rate: baseline $base, flood v1 ${RATE["flood v1"]}, flood v1+v2+v3 $worst, attacker stopped ${RATE["attacker stopped"]} blk/s"
stalled=$(echo "scale=4; $worst < $base / 2" | bc)
held=$(echo "${RATE["flood v1"]} >= $base * 0.7 && $worst >= $base * 0.7 && ${RATE["attacker stopped"]} >= $base * 0.7" | bc)
died=$(( ${#DIED[@]} ))

echo "logs and datadirs: $RUN"
if [[ $ATTACKER_BANS -eq 0 && ($died -gt 0 || $stalled -eq 1) ]]; then
    log "REPRODUCED: $([[ $died -gt 0 ]] && echo "a target died ($(for s in "${!DIED[@]}"; do echo -n "validator-$s during '${DIED[$s]}' "; done)); ")$([[ $stalled -eq 1 ]] && echo "block rate fell to $worst from $base blk/s; ")the attacker was never banned"
    exit 1
fi
if [[ $died -eq 0 && $held -eq 1 ]]; then
    log "HEALTHY: no target died and the block rate held within 30% of the $base blk/s baseline"
    exit 0
fi
log "INCONCLUSIVE: died=$died stalled=$stalled held=$held attacker_bans=$ATTACKER_BANS"
exit 2
