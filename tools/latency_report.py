#!/usr/bin/env python3
"""Latency report (Step 10.1 `demo.sh report`): turns the clients' latency files into markdown
tables (one per client), with the precise definition of every number (DD-50).

usage: latency_report.py <run_dir> [--out FILE]   (default: print to stdout)
"""
import glob
import os
import sys

DEFS = {
    "k2u": "kernel-to-user: T0 (realtime) - SO_TIMESTAMPNS kernel receive time, per packet",
    "decode": "T1 - T0: recvmmsg returned -> sequenced + decoded + pushed to md_q (per message)",
    "queue_md": "T2 - T1: md_q hand-off to the trading thread (order-causing updates)",
    "book": "T3 - T2: book update",
    "strategy": "T4 - T3: signal + desired state",
    "risk": "T5 - T4: reconcile + 11 pre-trade checks + push to order_q",
    "queue_order": "T6 - T5: order_q hand-off to the gateway thread",
    "send": "T7 - T6: OUCH encode + SoupBinTCP frame + send() returned",
    "t2t": "INTERNAL TICK-TO-TRADE = T7 - T0 (only updates that caused an order)",
    "exch_reaction": "exchange-observed reaction: OUCH Accepted.ts - triggering ITCH ts (same clock; includes relay hop, both network legs, exchange inbound)",
    "recovery": "gap detected -> gap closed (re-request round trip)",
    "snapshot": "snapshot connect -> Snapshot End processed",
    "book_all": "T2 -> book updated + strategy, every update (incl. symbols not traded)",
}


def us(ns):
    return f"{int(ns) / 1000:.2f}"


def main():
    run = sys.argv[1] if len(sys.argv) > 1 and not sys.argv[1].startswith("--") else "run"
    out = None
    if "--out" in sys.argv:
        out = sys.argv[sys.argv.index("--out") + 1]
    lines = []
    for path in sorted(glob.glob(os.path.join(run, "client_*_latency.txt"))):
        name = os.path.basename(path)[len("client_"):-len("_latency.txt")]
        lines.append(f"### Client {name} latency (µs) — `{path}`\n")
        lines.append("| segment | count | p50 | p99 | p99.9 | max | definition |")
        lines.append("|---|---:|---:|---:|---:|---:|---|")
        extra = []
        with open(path) as f:
            for row in f:
                p = row.split()
                if not p or p[0] == "segment":
                    continue
                if not p[1].isdigit():
                    extra.append(row.strip())
                    continue
                seg, cnt, p50, p99, p999, mx = p[0], int(p[1]), p[2], p[3], p[4], p[5]
                if cnt == 0:
                    continue
                lines.append(f"| {seg} | {cnt} | {us(p50)} | {us(p99)} | {us(p999)} | {us(mx)} | {DEFS.get(seg, '')} |")
        if extra:
            lines.append("")
            lines.extend(f"`{e}`" for e in extra)
        lines.append("")
    text = "\n".join(lines) if lines else f"no client_*_latency.txt files in {run}\n"
    if out:
        with open(out, "a") as f:
            f.write(text + "\n")
        print(f"appended to {out}")
    else:
        print(text)


if __name__ == "__main__":
    main()
