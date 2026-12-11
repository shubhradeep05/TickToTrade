#!/usr/bin/env python3
"""Live vs sim comparison (Step 9.4).

Compares the strategy's DESIRED STATES decided live (client log, DECISION lines) with those
decided by the backtester replaying the same captured feed (--decisions file). For every live
decision at feed sequence s we look up the sim's desired state as of s (its latest decision at
or before s), which makes the comparison robust to conflation. Comparison stops at the first
fill on either side: after that the position (and the inventory skew) differ and the paths
diverge by construction.

usage: compare_decisions.py <live client log> <sim decisions file> [<live log> again for fills]
"""
import bisect
import re
import sys

PAT = re.compile(r"DECISION seq=(\d+) loc=(\d+) bid=(\d+) bq=(\d+) ask=(\d+) aq=(\d+)")


def load(path):
    out, first_fill_line = [], None
    with open(path) as f:
        for i, line in enumerate(f):
            m = PAT.search(line)
            if m:
                s, loc, b, bq, a, aq = map(int, m.groups())
                if s:
                    out.append((s, loc, (b, bq, a, aq)))
            elif first_fill_line is None and "EXECUTED" in line:
                first_fill_line = len(out)  # decisions before this index precede our first fill
    return out, first_fill_line


def main():
    live, live_fill_idx = load(sys.argv[1])
    sim, _ = load(sys.argv[2])
    sim_first_fill = None
    if len(sys.argv) > 3:
        with open(sys.argv[3]) as f:
            for line in f:
                if " ev=5 " in line:  # EV_EXECUTED in the backtester order log
                    sim_first_fill = int(line.split()[0])
                    break
    per_loc = {}
    for s, loc, d in sim:
        per_loc.setdefault(loc, ([], []))
        per_loc[loc][0].append(s)
        per_loc[loc][1].append(d)
    cutoff = len(live) if live_fill_idx is None else live_fill_idx
    same = diff = missing = 0
    first_div = None
    for s, loc, d in live[:cutoff]:
        seqs, ds = per_loc.get(loc, ([], []))
        i = bisect.bisect_right(seqs, s) - 1
        if i < 0:
            missing += 1
            continue
        if ds[i] == d:
            same += 1
        else:
            diff += 1
            if first_div is None:
                first_div = (s, loc, d, ds[i])
    total = same + diff
    print(f"live decisions {len(live)}, sim decisions {len(sim)}; compared before the first live fill: {total} (+{missing} with no sim state yet)")
    if total:
        print(f"identical {same} ({100.0 * same / total:.1f}%), different {diff}")
    allsame = alltot = 0
    for s, loc, d in live:
        seqs, ds = per_loc.get(loc, ([], []))
        i = bisect.bisect_right(seqs, s) - 1
        if i >= 0:
            alltot += 1
            allsame += ds[i] == d
    if alltot:
        print(f"whole run (paths diverge after fills, for context only): {allsame}/{alltot} identical ({100.0 * allsame / alltot:.1f}%)")
    if first_div:
        s, loc, d, e = first_div
        print(f"first divergence at seq {s} loc {loc}: live {d} vs sim {e}")


if __name__ == "__main__":
    main()
