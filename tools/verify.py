#!/usr/bin/env python3
"""End-of-session verification (Step 5.5 bookcheck + Step 7.3 reconcile + Step 10.1 verify).

Compares every client's end-of-day file with the exchange's:
  * book hash per symbol (FNV-1a over every level)  -> MATCH / MISMATCH
  * the client applied exactly up to the exchange's last sequence number
  * the client's positions == the exchange's record of that session's positions
  * counters: unrecovered_gaps = 0, crossed_books = 0, risk_breaches = 0
Prints PASS or FAIL and exits non-zero on failure.

usage: verify.py <run_dir>
"""
import glob
import os
import sys


def parse(path):
    d = {"hash": {}, "pos": {}, "counters": {}}
    with open(path) as f:
        for line in f:
            p = line.split()
            if not p:
                continue
            if p[0] == "hash":
                d["hash"][p[1]] = p[2]
            elif p[0] == "pos":
                d["pos"][p[1]] = {p[i]: int(p[i + 1]) for i in range(2, len(p) - 1, 2)}
            elif p[0] == "counters":
                d["counters"] = {p[i]: int(p[i + 1]) for i in range(1, len(p) - 1, 2)}
            elif len(p) >= 2:
                d[p[0]] = p[1] if len(p) == 2 else p[1:]
    return d


def main():
    run = sys.argv[1] if len(sys.argv) > 1 else "run"
    ex_path = os.path.join(run, "exchange_eod.txt")
    if not os.path.exists(ex_path):
        print(f"FAIL: {ex_path} missing (did the exchange reach end of day? try: demo.sh stop)")
        return 1
    ex = parse(ex_path)
    clients = sorted(glob.glob(os.path.join(run, "client_*_eod.txt")))
    ok = True
    # every client that was started must have written an end-of-day file (a crash = FAIL)
    pids = os.path.join(run, "pids")
    if os.path.exists(pids):
        with open(pids) as f:
            started = [l.split()[0][len("client"):] for l in f if l.startswith("client")]
        for name in started:
            if not os.path.exists(os.path.join(run, f"client_{name}_eod.txt")):
                print(f"FAIL: client {name} was started but wrote no end-of-day file (crashed?)")
                ok = False
    if not clients:
        print("FAIL: no client end-of-day files")
        return 1
    print(f"exchange session {ex.get('session')} next_seq {ex.get('next_seq')}")
    for cp in clients:
        c = parse(cp)
        name, user = c.get("name"), c.get("user")
        print(f"--- client {name} (user {user})")
        # 1. books
        for sym, h in sorted(ex["hash"].items()):
            ch = c["hash"].get(sym)
            good = ch == h
            ok &= good
            print(f"  book {sym:6s} {'MATCH' if good else 'MISMATCH'}  exchange {h} client {ch}")
        # 2. sequence
        seq_ok = c.get("expected_seq") == ex.get("next_seq") and c.get("eos_seen") == "1"
        ok &= seq_ok
        print(f"  sequence {'OK' if seq_ok else 'FAIL'}: client applied up to {c.get('expected_seq')} (exchange next_seq {ex.get('next_seq')}), end-of-session seen {c.get('eos_seen')}")
        # 3. positions
        exp = ex["pos"].get(user)
        mine = c["pos"].get(name, {})
        if c.get("exchange_sessions", "1") != "1":
            print("  positions SKIPPED: the exchange restarted during the run (positions span two exchange sessions)")
        elif exp is None:
            print(f"  positions: exchange has no record of user {user} (client never logged in?)")
            ok &= all(v == 0 for v in mine.values())
        else:
            diffs = {s: (mine.get(s, 0), exp.get(s, 0)) for s in set(mine) | set(exp) if mine.get(s, 0) != exp.get(s, 0)}
            ok &= not diffs
            shown = " ".join(f"{s} {v:+d}" for s, v in sorted(exp.items()) if v)
            print(f"  positions {'RECONCILED' if not diffs else 'MISMATCH ' + str(diffs)}: {shown or 'flat'}")
        # 4. counters
        cnt = c["counters"]
        bad = {k: cnt.get(k, -1) for k in ("unrecovered_gaps", "crossed_books", "risk_breaches") if cnt.get(k, -1) != 0}
        ok &= not bad
        print(f"  counters {'OK' if not bad else 'FAIL ' + str(bad)}: " + " ".join(f"{k}={v}" for k, v in cnt.items()))
    print("PASS" if ok else "FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
