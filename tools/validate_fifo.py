#!/usr/bin/env python3
"""Validate FIFO-order uniform reliable broadcast logs (Milestone 2) written by stress.py or run_plain.sh.

usage: validate_fifo.py LOGSDIR [--crashed ID ...] [--ignore-size]
Crashed ids default to the `Sending SIGTERM to process N` lines of LOGSDIR/stress.log.
Properties: project description §1.3, Interface 2 (FRB1-FRB5).

Checks, per process p:
  - every line is `b seq` or `d sender seq`, newline-terminated;
  - b lines are exactly 1..k in order;
  - d lines of each sender s are exactly 1, 2, 3, ... in order (FRB5 FIFO, FRB2 no duplication, no gaps);
  - d s x  =>  s logged `b x` (FRB3 no creation).
Across processes:
  - uniform agreement (FRB4): whatever any process (crashed or not) delivered from s, every correct process delivered;
  - validity (FRB1) + completeness: every correct process broadcast all m and delivered all m from every correct
    sender. A failure here only (with all safety checks OK) usually means WAIT was too short.
"""
import argparse, glob, os, re, sys

MAX_BYTES = 64 << 20


def parse(path, ids, errors, pid):
    """Return (number of b lines, {sender: number of d lines}) and append format/FIFO errors."""
    data = open(path, "rb").read()
    if data and not data.endswith(b"\n"):
        errors.append(f"proc {pid}: last line not newline-terminated")
    nb, nd = 0, {}
    for n, line in enumerate(data.split(b"\n")[:-1] if data else [], 1):
        f = line.split(b" ")
        if not all(x.isdigit() for x in f[1:]):
            errors.append(f"proc {pid} line {n}: bad line {line[:40]!r}")
            return nb, nd
        if len(f) == 2 and f[0] == b"b":
            if int(f[1]) != nb + 1:
                errors.append(f"proc {pid} line {n}: `b {int(f[1])}` but expected `b {nb + 1}`")
                return nb, nd
            nb += 1
        elif len(f) == 3 and f[0] == b"d":
            s, x = int(f[1]), int(f[2])
            if s not in ids:
                errors.append(f"proc {pid} line {n}: d from unknown process {s}")
                return nb, nd
            if x != nd.get(s, 0) + 1:  # FIFO, no duplicates, no gaps
                errors.append(f"proc {pid} line {n}: `d {s} {x}` but expected `d {s} {nd.get(s, 0) + 1}` (FRB2/FRB5)")
                return nb, nd
            nd[s] = x
        else:
            errors.append(f"proc {pid} line {n}: bad line {line[:40]!r}")
            return nb, nd
    return nb, nd


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("logs")
    ap.add_argument("--crashed", type=int, nargs="*")
    ap.add_argument("--ignore-size", action="store_true", help="do not fail on the 64 MiB cap (checks the rest)")
    args = ap.parse_args()

    crashed = set(args.crashed or [])
    stress = os.path.join(args.logs, "stress.log")
    if args.crashed is None and os.path.exists(stress):
        crashed = {int(x) for x in re.findall(r"Sending SIGTERM to process (\d+)", open(stress).read())}

    m = int(open(os.path.join(args.logs, "config")).read().split()[0])
    ids = {int(l.split()[0]) for l in open(os.path.join(args.logs, "hosts")) if l.strip()}
    errors, incomplete = [], []
    bs, ds = {}, {}  # pid -> number of b lines; pid -> {sender: number delivered}

    for pid in sorted(ids):
        path = os.path.join(args.logs, f"proc{pid:02d}.output")
        if not os.path.exists(path):
            errors.append(f"proc {pid}: no output file")
            bs[pid], ds[pid] = 0, {}
            continue
        if os.path.getsize(path) > MAX_BYTES and not args.ignore_size:
            errors.append(f"proc {pid}: output > 64 MiB")
        bs[pid], ds[pid] = parse(path, ids, errors, pid)

    # No creation (FRB3): a delivered seq must have been broadcast by its sender.
    for p, nd in ds.items():
        for s, c in nd.items():
            if c > bs[s]:
                errors.append(f"proc {p}: delivered {c} msgs from {s}, but {s} only logged {bs[s]} b lines (FRB3)")

    correct = ids - crashed
    # Uniform agreement (FRB4): compare each correct process with the most any process delivered from s.
    for s in ids:
        most = max(ds[p].get(s, 0) for p in ids)
        for p in sorted(correct):
            if ds[p].get(s, 0) < most:
                incomplete.append(f"FRB4: proc {p} delivered {ds[p].get(s, 0)} from {s}, another process delivered {most}")
    # Validity (FRB1) and completeness for correct senders.
    for p in sorted(correct):
        if bs[p] != m:
            incomplete.append(f"proc {p}: correct process logged {bs[p]} of {m} b lines")
        for s in sorted(correct):
            if ds[p].get(s, 0) != m:
                incomplete.append(f"proc {p}: delivered {ds[p].get(s, 0)} of {m} from correct proc {s}")

    total = sum(sum(nd.values()) for nd in ds.values())
    print(f"procs={len(ids)} m={m} crashed={sorted(crashed)} delivered_total={total}")
    for e in errors[:20]:
        print("FAIL (safety/format):", e)
    for e in incomplete[:20]:
        print("FAIL (agreement/completeness):", e)
    if incomplete and not errors:
        print("hint: only liveness checks failed; if processes were still busy, rerun with a longer WAIT")
    print("FAILED" if errors or incomplete else "OK")
    sys.exit(1 if errors or incomplete else 0)


main()
