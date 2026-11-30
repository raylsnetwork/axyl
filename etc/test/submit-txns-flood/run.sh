#!/usr/bin/env bash
#
# Live reproduction: any peer floods validators with direct `SubmitTxns` requests of forged
# transactions, and the validators recover a signer for every entry with no limit. See README.md
# in this directory.
#
# Starts five validators and one extra observer that is not registered, staked, or in the
# committee. The observer is the attacker: built with the `submit-flood-hook` cargo feature, it
# keeps requests of 190,000 forged 10-byte entries in flight to chosen validators. Each phase
# measures block production, per-node CPU, and the targets' memory and thread counts, and the
# script checks the targets' logs for any ban or reputation disconnect.
#
# Modes:
#   impact  phases: baseline, flood validator 1, flood validators 1 and 2 (more than f), attacker
#           stopped
#   crash   baseline, then flood validator 1 alone until it dies or the time limit passes
# With -c the attacker is armed exactly the same way but never switched on (honest control).
#
# Exit status: 0 healthy (no crash, block rate held; bug absent or fixed, or the control run),
# 1 the issue is reproduced (block production stalled or a target died or ran out of memory, with
# no ban of the attacker), 2 the run was inconclusive or could not start.

set -uo pipefail

usage() {
    cat <<EOF
Usage: $0 [-m MODE] [-c] [-w SECS] [-l SECS] [-k N] [-M MIB] [-A MIB] [-P] [-b BINARY] [-d WORKDIR] [-i INSTANCE_BASE]

  -m  impact (default) or crash
  -c  honest control: the attacker is armed but never switched on
  -w  seconds per phase in impact mode, and of the baseline in crash mode (default 120)
  -l  crash mode: longest flood before giving up, in seconds (default 600)
  -k  requests kept in flight per target (default 16, the receiver's permit count)
  -M  watchdog: kill a target whose resident memory passes this many MiB (default 16384)
  -A  watchdog: kill the targets when host available memory drops below this many MiB
      (default 3072)
  -P  do not pin nodes to CPUs (by default, on 20+ cores, validators 1 and 2 get 8 cores each)
  -b  node binary built with --features submit-flood-hook
      (default: build target/release/rayls-network from this checkout with the feature)
  -d  directory for datadirs and logs (default: target/submit-txns-flood/<timestamp>)
  -i  first --instance number, which sets the ports (default 70)
EOF
    exit 2
}

MODE=impact
CONTROL=0
PHASE_SECS=120
LONG_SECS=600
CONCURRENCY=16
RSS_CAP_MB=16384
HOST_FLOOR_MB=3072
PIN=1
BIN=""
WORKDIR=""
INSTANCE_BASE=70
while getopts "m:cw:l:k:M:A:Pb:d:i:h" opt; do
    case "$opt" in
        m) MODE=$OPTARG ;;
        c) CONTROL=1 ;;
        w) PHASE_SECS=$OPTARG ;;
        l) LONG_SECS=$OPTARG ;;
        k) CONCURRENCY=$OPTARG ;;
        M) RSS_CAP_MB=$OPTARG ;;
        A) HOST_FLOOR_MB=$OPTARG ;;
        P) PIN=0 ;;
        b) BIN=$OPTARG ;;
        d) WORKDIR=$OPTARG ;;
        i) INSTANCE_BASE=$OPTARG ;;
        *) usage ;;
    esac
done
[[ $MODE == impact || $MODE == crash ]] || { echo "mode must be impact or crash"; usage; }
for value in "$PHASE_SECS" "$LONG_SECS" "$CONCURRENCY" "$RSS_CAP_MB" "$HOST_FLOOR_MB" "$INSTANCE_BASE"; do
    [[ $value =~ ^[0-9]+$ ]] || { echo "not a number: $value"; usage; }
done

REPO=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
RUN=${WORKDIR:-$REPO/target/submit-txns-flood/$(date -u +%Y%m%dT%H%M%SZ)}

N=5            # committee validators, f = 1
OBS=6          # the attacking observer
WARMUP_BLOCKS=20
DEV_ACCOUNT=0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266
# Well-known local development key of DEV_ACCOUNT, funded at genesis. Local test network only.
DEV_KEY=0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80
CLK_TCK=$(getconf CLK_TCK)
export RL_BLS_PASSPHRASE="submit-txns-flood-local-only"

for tool in curl ss bc; do
    command -v "$tool" >/dev/null || { echo "missing required tool: $tool"; exit 2; }
done
HAVE_CAST=0
command -v cast >/dev/null && HAVE_CAST=1

if [[ -z $BIN ]]; then
    echo "building rayls-network (release) with --features submit-flood-hook"
    (cd "$REPO" && flock /tmp/axyl-cargo.lock nice -n 19 cargo build --release -p rayls-network \
        --features submit-flood-hook -j 4) || exit 2
    BIN=$REPO/target/release/rayls-network
fi
[[ -x $BIN ]] || { echo "not executable: $BIN"; exit 2; }

# CPU layout: validators 1 and 2 (the targets) get 8 dedicated cores each, the README's minimum
# for a validator; the other nodes share the rest. Rayon sizes its pool from the cores a process
# may use, so each target runs 6 rayon threads (cores minus 2).
declare -A CPUS
CORES=$(nproc)
if [[ $PIN -eq 1 && $CORES -ge 20 ]]; then
    CPUS=([1]=0-7 [2]=8-15 [3]=16-$((CORES - 1)) [4]=16-$((CORES - 1)) [5]=16-$((CORES - 1))
        [6]=16-$((CORES - 1)))
else
    PIN=0
fi

addr_of() { printf '0x%040x' $((0x5eed0000 + $1)); }
rpc_port() { echo $((8546 - (INSTANCE_BASE + $1))); }
node_dir() { if [[ $1 -eq $OBS ]]; then echo "$RUN/observer"; else echo "$RUN/validator-$1"; fi; }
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

# Highest block among the validators that are never flooded (3..5).
chain_height() {
    local best=-1 h v
    for v in 3 4 5; do h=$(height "$v"); [[ -n $h && $h -gt $best ]] && best=$h; done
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

# A UDP port nothing on this host is bound to, at or above $1.
free_udp_port() {
    local p
    for p in $(seq "$1" $(($1 + 999))); do
        ss -Hlun "sport = :$p" 2>/dev/null | grep -q . || { echo "$p"; return 0; }
    done
    return 1
}

start_node() {
    local seq=$1
    local args=(node --datadir "$(node_dir "$seq")" --network local
        --instance $((INSTANCE_BASE + seq)) --log.stdout.format log-fmt --full --storage.v2
        --db.growth-step 1MB --consensus-db.growth-step 1MB --txpool.minimal-protocol-fee 0
        --gpo.default-suggested-fee 0 -vvv --http --http.addr 127.0.0.1 --http.api all)
    local envs=() pin=()
    if [[ $seq -eq $OBS ]]; then
        # The observer advertises only its identity: every connection it has is one it opened.
        args+=(--observer)
        envs+=(PRIMARY_LISTENER_MULTIADDR="/ip4/127.0.0.1/udp/$OBS_PRIMARY_PORT/quic-v1"
            WORKER_LISTENER_MULTIADDR="/ip4/127.0.0.1/udp/$OBS_WORKER_PORT/quic-v1"
            RL_SUBMIT_FLOOD=1 RL_SUBMIT_TRIGGER="$RUN/flood"
            RL_SUBMIT_TARGET_ADDRS="$(addr_of 1),$(addr_of 2)"
            RL_SUBMIT_CONCURRENCY="$CONCURRENCY")
    fi
    [[ $PIN -eq 1 ]] && pin=(taskset -c "${CPUS[$seq]}")
    env "${envs[@]}" "${pin[@]}" "$BIN" "${args[@]}" >>"$(node_log "$seq")" 2>&1 &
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

# The observer's progress counters as "ok shed timed_out dropped failed wire_bytes" (zeros before
# the first progress line).
attacker_counters() {
    local line
    line=$(grep -a 'SUBMIT FLOOD progress' "$(node_log "$OBS")" 2>/dev/null | tail -1)
    local key out=""
    for key in ok shed timed_out dropped failed wire_bytes; do
        out="$out $(grep -oE " $key=[0-9]+" <<<"$line" | cut -d= -f2 | grep . || echo 0)"
    done
    echo $out
}

# Kills a target before it takes the host down: its memory grows by gigabytes per minute under the
# flood. Writes the reason to watchdog.txt.
watchdog() {
    local avail seq pid rss biggest biggest_rss
    while sleep 2; do
        biggest=""
        biggest_rss=0
        for seq in 1 2; do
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
    "$BIN" keytool generate validator --datadir "$RUN/validator-$seq" --address "$(addr_of "$seq")" \
        >/dev/null 2>&1 || fail "keytool validator $seq"
    cp "$RUN/validator-$seq/node-info.yaml" "$RUN/genesis/validators/validator-$seq.yaml"
done
"$BIN" genesis --datadir "$RUN" --chain-id 0x1e7 --epoch-duration-in-secs 3600 \
    --dev-funded-account $DEV_ACCOUNT --max-header-delay-ms 1000 --min-header-delay-ms 500 \
    --consensus-registry-owner $DEV_ACCOUNT --network-admin $DEV_ACCOUNT >/dev/null 2>&1 \
    || fail "genesis"
# The attacker: an observer with a self-generated key, in no registry, committee, or trusted list.
"$BIN" keytool generate observer --datadir "$RUN/observer" \
    --address 0x0000000000000000000000000000000000000000 --advertise-identity-only \
    >/dev/null 2>&1 || fail "keytool observer"
for d in $(seq 1 "$N" | sed "s|^|$RUN/validator-|") "$RUN/observer"; do
    mkdir -p "$d/genesis"
    cp "$RUN/genesis/genesis.yaml" "$RUN/genesis/committee.yaml" "$d/genesis/"
    cp "$RUN/parameters.yaml" "$d/"
done
OBS_PRIMARY_PORT=$(free_udp_port 49000) || fail "no free UDP port"
OBS_WORKER_PORT=$(free_udp_port $((OBS_PRIMARY_PORT + 1))) || fail "no free UDP port"

log "repo $(git -C "$REPO" rev-parse --short HEAD 2>/dev/null), binary $BIN"
log "mode $MODE$([[ $CONTROL -eq 1 ]] && echo ' CONTROL (attacker armed, never switched on)'), phase ${PHASE_SECS}s, $CONCURRENCY in flight per target"
for seq in $(seq 1 "$N"); do start_node "$seq"; done
wait_for 300 reached 3 "$WARMUP_BLOCKS" || fail "chain did not reach block $WARMUP_BLOCKS"
start_node "$OBS"
wait_for 300 reached "$OBS" "$(chain_height)" || fail "observer did not catch up"
grep -aq 'SUBMIT FLOOD armed' "$(node_log "$OBS")" \
    || fail "observer did not arm the flood hook (binary built without --features submit-flood-hook?)"
for seq in $(seq 1 "$OBS"); do
    log "node $seq cpus ${CPUS[$seq]:-all}, rayon threads $(rayon_threads "${PIDS[$seq]}")"
done
log "attacker: $(grep -a 'SUBMIT FLOOD armed' "$(node_log "$OBS")" | head -1 \
    | grep -oE '(targets|entries|request_bytes|wire_bytes)=[0-9]+' | tr '\n' ' ')"
log "all up at height $(chain_height)"

watchdog &
WATCHDOG_PID=$!

# Honest transfers through validator 5, one a second, logged with their send time; a send the node
# refuses or does not answer within 10 s is logged as FAILED.
SENT=$RUN/sent.txt
: >"$SENT"
if [[ $HAVE_CAST -eq 1 ]]; then
    (
        nonce=$(rpc 5 "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"eth_getTransactionCount\",\"params\":[\"$DEV_ACCOUNT\",\"latest\"]}" \
            | grep -oE '"result":"0x[0-9a-fA-F]+"' | grep -oE '0x[0-9a-fA-F]+')
        nonce=$((nonce))
        while true; do
            if out=$(timeout 10 cast send --async --nonce "$nonce" \
                --rpc-url "http://127.0.0.1:$(rpc_port 5)" --private-key $DEV_KEY \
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

# One measurement window: block rate on the validators never flooded, CPU of every node, memory and
# threads of the targets, and the attacker's requests in the window.
phase() {
    local label=$1 h0 h1 t0 t1 s secs cpu="" a0 a1
    declare -A c0
    for s in $(seq 1 "$OBS"); do c0[$s]=$(cpu_ticks "${PIDS[$s]}"); done
    a0=($(attacker_counters))
    h0=$(chain_height)
    t0=$(date +%s.%N)
    echo "$label $(date +%s)" >>"$PHASES"
    sleep "$PHASE_SECS"
    h1=$(chain_height)
    t1=$(date +%s.%N)
    secs=$(echo "$t1 - $t0" | bc)
    for s in $(seq 1 "$OBS"); do
        if alive "$s"; then
            cpu="$cpu $(( ($(cpu_ticks "${PIDS[$s]}") - ${c0[$s]}) * 100 / CLK_TCK / ${secs%.*} ))%"
        else
            cpu="$cpu dead"
        fi
    done
    RATE[$label]=$(echo "scale=2; ($h1 - $h0) / $secs" | bc)
    log "[$label] blocks $h0->$h1 = ${RATE[$label]} blk/s; CPU v1..v5,obs:$cpu"
    for s in 1 2; do
        if alive "$s"; then
            log "[$label]   validator-$s rss $(rss_mb "${PIDS[$s]}") MiB, threads $(threads "${PIDS[$s]}")"
        elif [[ -z ${DIED[$s]:-} ]]; then
            DIED[$s]=$label
            log "[$label]   validator-$s DIED: $(death_of "$s")"
        fi
    done
    a1=($(attacker_counters))
    # A failed request (refused or closed connection) never carried the payload.
    local sent=$(( (a1[0] + a1[1] + a1[2] + a1[3]) - (a0[0] + a0[1] + a0[2] + a0[3]) ))
    log "[$label]   attacker requests delivered ~$sent ($(counter_deltas "${a0[*]}" "${a1[*]}")), ~$(echo "scale=2; $sent * ${a1[5]} * 8 / $secs / 1000000" | bc) Mbit/s upload"
}

# "ok A, shed B, ..." from two attacker_counters snapshots.
counter_deltas() {
    local -a before=($1) after=($2)
    local names=(ok shed "timed out" "closed unanswered" failed) i out=""
    for i in 0 1 2 3 4; do out="$out${out:+, }${names[i]} $((after[i] - before[i]))"; done
    echo "$out"
}

# One line per 10 s while validator 1 is flooded alone: chain height, and validator 1's state.
crash_watch() {
    local t=0 prev cur
    prev=$(cpu_ticks "${PIDS[1]}")
    echo "flood $(date +%s)" >>"$PHASES"
    local h0
    h0=$(chain_height)
    while ((t < LONG_SECS)); do
        sleep 10
        t=$((t + 10))
        if ! alive 1; then
            DIED[1]="flood"
            log "  t=${t}s height=$(chain_height) validator-1 DIED: $(death_of 1)"
            break
        fi
        cur=$(cpu_ticks "${PIDS[1]}")
        log "  t=${t}s height=$(chain_height) validator-1 rss=$(rss_mb "${PIDS[1]}")MiB cpu=$(( (cur - prev) * 100 / CLK_TCK / 10 ))% threads=$(threads "${PIDS[1]}")"
        prev=$cur
    done
    RATE[flood]=$(echo "scale=2; ($(chain_height) - $h0) / $t" | bc)
    log "[flood] ${t}s, ${RATE[flood]} blk/s on the validators not flooded; attacker $(counter_deltas "0 0 0 0 0" "$(attacker_counters)")"
}

if [[ $MODE == impact ]]; then
    phase baseline
    switch_on 1
    phase "flood v1"
    switch_on 2
    phase "flood v1+v2"
    switch_all_off
    stop_pid "${PIDS[$OBS]}"
    log "attacker stopped"
    phase "attacker stopped"
else
    phase baseline
    switch_on 1
    log "flooding validator 1 alone for up to ${LONG_SECS}s$([[ $CONTROL -eq 1 ]] && echo ' (control: switch never set)')"
    crash_watch
    switch_all_off
fi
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
            out=$(rpc 5 "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"eth_getTransactionReceipt\",\"params\":[\"$hash\"]}")
            if [[ $out == *blockNumber* ]]; then inc=$((inc + 1)); else miss=$((miss + 1)); fi
        done <"$SENT"
        log "[$name] honest transfers included $inc, not included $miss, send failed $refused"
    done
fi

# --- verdict -------------------------------------------------------------------------------------
# Any ban or reputation disconnect on the targets; and those naming one of the attacker's peer ids.
ATTACKER_IDS=$(grep -aoE 'local_peer_id=12D3[A-Za-z0-9]+' "$(node_log "$OBS")" | cut -d= -f2 | sort -u)
BAN_RE='peer banned|penalty resulted in ban|disconnected for reputation|penalizing inbound failure'
BANS=$(cat "$(node_log 1)" "$(node_log 2)" | grep -acE "$BAN_RE")
ATTACKER_BANS=0
for id in $ATTACKER_IDS; do
    ATTACKER_BANS=$((ATTACKER_BANS + $(cat "$(node_log 1)" "$(node_log 2)" | grep -aE "$BAN_RE" | grep -ac "$id")))
done
log "bans or reputation disconnects on validators 1-2: $BANS, naming the attacker: $ATTACKER_BANS"
[[ -s $RUN/watchdog.txt ]] && log "watchdog: $(tr '\n' ' ' <"$RUN/watchdog.txt")"

base=${RATE[baseline]}
[[ $(echo "$base > 0" | bc) -eq 1 ]] || fail "no blocks in the baseline window"
if [[ $MODE == impact ]]; then
    worst=${RATE["flood v1+v2"]}
    log "block rate: baseline $base, flood v1 ${RATE["flood v1"]}, flood v1+v2 $worst, attacker stopped ${RATE["attacker stopped"]} blk/s"
    stalled=$(echo "$worst < $base / 2" | bc)
    held=$(echo "${RATE["flood v1"]} >= $base * 0.7 && $worst >= $base * 0.7 && ${RATE["attacker stopped"]} >= $base * 0.7" | bc)
else
    worst=${RATE[flood]}
    log "block rate: baseline $base, during the flood $worst blk/s"
    stalled=$(echo "$worst < $base / 2" | bc)
    held=$(echo "$worst >= $base * 0.7" | bc)
fi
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
