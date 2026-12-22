#!/usr/bin/env python3
"""D1 Hadoop Streaming mapper: CSV gi,gj,label -> 'k,a,b,label\t1' for quadtree levels k = 0..6 (same job as HSB B3, scheme none)."""
import sys
for line in sys.stdin:
    p = line.rstrip("\n").split(",")
    if len(p) != 3: continue
    gi, gj, lab = int(p[0]), int(p[1]), p[2]
    for k in range(7):
        sys.stdout.write(f"{k},{gi >> k},{gj >> k},{lab}\t1\n")
