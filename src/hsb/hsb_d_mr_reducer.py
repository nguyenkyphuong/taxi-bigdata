#!/usr/bin/env python3
"""D1 Hadoop Streaming reducer/combiner: sums counts per key (input sorted by key)."""
import sys
cur, n = None, 0
for line in sys.stdin:
    k, v = line.rstrip("\n").split("\t")
    if k != cur:
        if cur is not None: sys.stdout.write(f"{cur}\t{n}\n")
        cur, n = k, 0
    n += int(v)
if cur is not None: sys.stdout.write(f"{cur}\t{n}\n")
