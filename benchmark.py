"""Run the Flink Calc benchmark or audit an existing CSV. Python 3.9+."""
import argparse
import csv
import os
from pathlib import Path
from statistics import median
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parent
FORKS = dict(zip("ABCD", ("2.3.1", "2.4.0", "2.4.0", "2.3.1")))
HEADER = ["fork", "round", "query", "ns", "rows", "checksum"]
LABELS = ["Single", "Triple", "Filter"]
EXPECTED = [(500000, -6309215401944400384),
            (500000, 616159253448457503),
            (250000, -4378029658327505218)]


def summarize(records):
    times = {(v, q): [] for v in set(FORKS.values()) for q in range(3)}
    seen = set()
    for fork, rnd, query, elapsed, rows, checksum in records:
        r, q, ns = int(rnd), int(query), int(elapsed)
        key = fork, r, q
        if (fork not in FORKS or r not in range(12) or q not in range(3)
                or ns <= 0 or key in seen):
            raise ValueError(f"Invalid or duplicate observation: {key}")
        if (int(rows), int(checksum)) != EXPECTED[q]:
            raise ValueError(f"Output mismatch: {key}")
        seen.add(key)
        if r >= 3:
            times[FORKS[fork], q].append(ns / 1e6)
    if len(seen) != 144:
        raise ValueError(f"Expected 144 observations, got {len(seen)}")
    print("Query        2.3.1 ms   2.4.0 ms   Speedup")
    for q, label in enumerate(LABELS):
        a, b = (median(times[v, q]) for v in ("2.3.1", "2.4.0"))
        print(f"{label:10} {a:10.3f} {b:10.3f} {a/b:8.2f}x")


def run_fork(version, tmp):
    cpfile = tmp / f"{version}.txt"
    if not cpfile.exists():
        subprocess.run(["mvn", "-q", "-f", str(ROOT / "pom.xml"),
                        f"-Dflink={version}",
                        "org.apache.maven.plugins:maven-dependency-plugin:3.9.0:build-classpath",
                        f"-Dmdep.outputFile={cpfile}"], check=True)
    jars = cpfile.read_text().strip().split(os.pathsep)
    planner, = [p for p in jars if Path(p).name.startswith("flink-table-planner-loader-")]
    groovy, = [p for p in jars if Path(p).name == "groovy-4.0.28.jar"]
    cp = os.pathsep.join(p for p in jars if p not in (planner, groovy))
    proc = subprocess.run([
        "java", "-XX:-UsePerfData", f"-Djava.io.tmpdir={tmp}", "-Xmx1400m",
        "-cp", groovy, "groovy.ui.GroovyMain", "-e",
        (ROOT / "Loader.groovy").read_text(), planner, cp,
        (ROOT / "Calc.groovy").read_text()
    ], text=True, stdout=subprocess.PIPE, check=True)
    lines = proc.stdout.splitlines()
    calls = [int(s.split()[0].split("=")[1]) for s in lines if s.startswith("calls=")]
    if calls != ([1, 3, 3] if version == "2.3.1" else [1, 1, 1]):
        raise ValueError(f"Unexpected generated regex call sites: {calls}")
    return [line.split(",") for line in lines if line[:1].isdigit() and "," in line]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    action = parser.add_mutually_exclusive_group()
    action.add_argument("--run", type=Path, help="New CSV path, must not exist")
    action.add_argument("--check", type=Path, default=ROOT / "results.csv")
    args = parser.parse_args()
    if args.run:
        if args.run.exists():
            raise FileExistsError(args.run)
        records = []
        with tempfile.TemporaryDirectory() as folder:
            for fork, version in FORKS.items():
                print(f"Fork {fork}: Flink {version}", flush=True)
                records.extend([[fork, *row] for row in run_fork(version, Path(folder))])
        summarize(records)
        with args.run.open("x", newline="") as out:
            csv.writer(out).writerows([HEADER, *records])
    else:
        with args.check.open(newline="") as src:
            reader = csv.reader(src)
            if next(reader) != HEADER:
                raise ValueError("Unexpected CSV header")
            summarize(reader)


if __name__ == "__main__":
    main()
