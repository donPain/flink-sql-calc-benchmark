"""Independent oracle for the aggregate CSV. Python 3.9+, standard library."""
import csv
import sys
from pathlib import Path

DAY = 86400
SHIFTS = dict(live=-30, control=-30, fast=0, late=10, slow=-60, split=-30, preload=DAY)


def version(t, scenario, method):
    if method == "temporal":
        return t // 3600
    if method == "snapshot" and scenario == "split" and t >= 3600 and 30 <= t % 3600 < 35:
        return -1
    return max(0, min(23, (t + SHIFTS[scenario]) // 3600))


def oracle(scenario, method):
    changed = wrong = missing = net = absolute = 0
    first = -1
    for t in range(DAY):
        v = version(t, scenario, method)
        if v != version(t, "live", method):
            if first == -1:
                first = t
            changed += 1
        if v < 0:
            missing += 1
            continue
        expected = t // 3600
        wrong += int(v != expected)
        diff = 20 * ((v & 1) - (expected & 1))
        net += diff
        absolute += abs(diff)
    return DAY, changed, wrong, missing, net, absolute, first


def check(stream):
    remaining = {(s, m) for s in SHIFTS for m in ("snapshot", "temporal", "latest")}
    rows = csv.reader(stream)
    if next(rows) != "scenario,method,rows,changed,wrong_version,missing,net_cents,absolute_cents,first_changed_id".split(","):
        raise ValueError("Unexpected header")
    for scenario, method, *fields in rows:
        remaining.remove((scenario, method))
        expected = oracle(scenario, method)
        if tuple(map(int, fields)) != expected:
            raise ValueError((scenario, method, fields, expected))
    if remaining:
        raise ValueError(remaining)
    print("Verified all 21 aggregate rows across 7 schedules.")


if __name__ == "__main__":
    with Path(sys.argv[1] if len(sys.argv) > 1 else "results.csv").open() as src:
        check(src)
