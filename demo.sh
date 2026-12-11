#!/usr/bin/env bash
# TickToTrade demo driver (Stage 10).
#   ./demo.sh start [--no-dashboard]   exchange, lossy relay (1%), agents, client A, client B after
#                                      30 s (late join), dashboard. Logs in run/<timestamp>/
#   ./demo.sh stop                     end of day (books freeze), then SIGINT everything in reverse order
#   ./demo.sh drill <name>             loss5 | burst | blackout | late | disconnect | kill | reset-kill |
#                                      slow | slow-off | restart-exchange | clear
#   ./demo.sh verify                   book hashes + position reconcile + counters -> PASS/FAIL
#   ./demo.sh report [--out FILE]      latency tables (markdown)
#   ./demo.sh status                   one-line status of every process
#   ./demo.sh dashboard                (re)attach the dashboard
# Env: LATE_S (client B delay, default 30), INTENSITY (agents, default from config), B (bin dir).
set -u
ROOT="$(cd "$(dirname "$0")" && pwd)"
cd "$ROOT"
B="${B:-build/release/bin}"
CONF=config/demo.conf
EX_CTL=127.0.0.1:30900; RELAY_CTL=127.0.0.1:30901; AGENT_CTL=127.0.0.1:30902

latest() { cat run/LATEST 2>/dev/null || echo run; }
ctl() { "$B/ctl" "$@"; }
pid_of() { awk -v n="$1" '$1==n {p=$2} END {print p}' "$(latest)/pids" 2>/dev/null; }
alive() { [ -n "${1:-}" ] && kill -0 "$1" 2>/dev/null; }

start_client() {  # name user prefix control_port cores [extra key=value...]
    local RUN; RUN="$(latest)"
    local name=$1 user=$2 prefix=$3 port=$4 cores=$5; shift 5
    setsid "$B/client" --config "$CONF" client_name="$name" client_user="$user" client_token_prefix="$prefix" \
        client_control="127.0.0.1:$port" client_cores="$cores" log_dir="$RUN" "$@" < /dev/null > "$RUN/client_$name.out" 2>&1 &
    echo "client$name $!" >> "$RUN/pids"
    echo "started client $name (user $user, control :$port, cores $cores)"
}

start_exchange() {
    local RUN; RUN="$(latest)"
    local n; n=$(ls "$RUN"/exchange*.journal 2>/dev/null | wc -l)
    setsid "$B/exchange" --config "$CONF" journal="$RUN/exchange$n.journal" eod_file="$RUN/exchange_eod.txt" < /dev/null >> "$RUN/exchange.out" 2>&1 &
    echo "exchange $!" >> "$RUN/pids"
}

cmd_start() {
    if [ ! -x "$B/exchange" ] || [ ! -x "$B/client" ]; then make -j8 apps || exit 1; fi
    local RUN="run/$(date +%Y%m%d_%H%M%S)"
    mkdir -p "$RUN"; echo "$RUN" > run/LATEST; : > "$RUN/pids"
    echo "run directory: $RUN"
    start_exchange; sleep 0.3
    setsid "$B/lossy_relay" --config "$CONF" relay_drop_log="$RUN/relay_drops.txt" < /dev/null > "$RUN/relay.out" 2>&1 &
    echo "relay $!" >> "$RUN/pids"
    setsid "$B/agent_sim" --config "$CONF" ${INTENSITY:+agent_intensity=$INTENSITY} < /dev/null > "$RUN/agents.out" 2>&1 &
    echo "agents $!" >> "$RUN/pids"
    sleep 1
    start_client A CLA001 CA 30910 2,4,6
    setsid bash -c "sleep ${LATE_S:-30}; exec \"$0\" _client B CLB001 CB 30911 8,10,12" "$ROOT/demo.sh" < /dev/null > /dev/null 2>&1 &
    echo "lateB $!" >> "$RUN/pids"
    echo "client B joins in ${LATE_S:-30} s (late join via snapshot)"
    if [ "${1:-}" != "--no-dashboard" ] && [ -t 1 ]; then sleep 1; python3 dashboard/dashboard.py; fi
}

cmd_stop() {
    local RUN; RUN="$(latest)"
    local lb; lb=$(pid_of lateB); alive "$lb" && kill "$lb" 2>/dev/null
    echo "end of day: exchange freezes the books and publishes end-of-session"
    ctl $EX_CTL end > /dev/null 2>&1
    sleep 2   # clients apply the tail of the feed and write their end-of-day files
    for name in clientC clientB clientA agents relay; do
        local p; p=$(pid_of $name)
        alive "$p" && kill -INT "$p"
    done
    for name in clientC clientB clientA agents relay; do
        local p; p=$(pid_of $name)
        for _ in $(seq 1 50); do alive "$p" || break; sleep 0.1; done
        alive "$p" && { echo "WARNING: $name ignored SIGINT for 5 s - killing it"; kill -KILL "$p"; }
    done
    local ex; ex=$(pid_of exchange)
    for _ in $(seq 1 80); do alive "$ex" || break; sleep 0.1; done
    alive "$ex" && kill -INT "$ex"
    sleep 1; alive "$ex" && kill -KILL "$ex"
    echo "stopped. logs in $RUN"
}

cmd_drill() {
    local RUN; RUN="$(latest)"
    case "${1:-}" in
        loss5)      ctl $RELAY_CTL drop 0.05; echo "say: MoldUDP64 re-request; we never apply out of order" ;;
        burst)      ctl $RELAY_CTL burst 1.0 "${2:-3000}"; echo "say: the gap is outside the retransmit window -> snapshot fallback" ;;
        blackout)   ctl $RELAY_CTL blackout "${2:-3000}"; echo "say: the heartbeat reveals silence; risk pulls quotes when data is stale" ;;
        late)       start_client C CLC001 CC 30912 -1,-1,-1 client_spin=0; echo "say: join multicast first, buffer, then snapshot - guaranteed overlap" ;;
        disconnect) ctl 127.0.0.1:30910 drop-tcp; echo "say: SoupBinTCP sequenced replay + cancel-on-disconnect" ;;
        kill)       ctl 127.0.0.1:30910 kill; echo "say: hard kill is manual reset only" ;;
        reset-kill) ctl 127.0.0.1:30910 reset-kill ;;
        slow)       ctl 127.0.0.1:30910 slow-strategy "${2:-20000}"; echo "say: every queue has a documented full policy (md_q full -> resync)" ;;
        slow-off)   ctl 127.0.0.1:30910 slow-strategy 0 ;;
        restart-exchange)
            local ex; ex=$(pid_of exchange)
            kill -KILL "$ex"   # a crash: no end of day, no end-of-session packets
            for _ in $(seq 1 30); do alive "$ex" || break; sleep 0.1; done
            start_exchange; echo "say: session change = new sequence space; books reset via snapshot" ;;
        clear)      ctl $RELAY_CTL clear ;;
        *) echo "drills: loss5 burst blackout late disconnect kill reset-kill slow slow-off restart-exchange clear"; return 1 ;;
    esac
}

cmd_status() {
    ctl $EX_CTL status 2>/dev/null || echo "exchange: not running"
    ctl $RELAY_CTL status 2>/dev/null || echo "relay: not running"
    ctl $AGENT_CTL status 2>/dev/null | head -1 || echo "agents: not running"
    for p in 30910 30911 30912; do ctl 127.0.0.1:$p status 2>/dev/null; done
    return 0
}

case "${1:-}" in
    start) shift; cmd_start "$@" ;;
    stop) cmd_stop ;;
    drill) shift; cmd_drill "$@" ;;
    verify) python3 tools/verify.py "$(latest)" ;;
    report) shift; python3 tools/latency_report.py "$(latest)" "$@" ;;
    status) cmd_status ;;
    dashboard) python3 dashboard/dashboard.py ;;
    _client) shift; start_client "$@" ;;   # internal (late join)
    *) sed -n '2,13p' "$0"; exit 1 ;;
esac
