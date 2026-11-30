#!/usr/bin/env python3
"""Compare a ``runtime-<version>`` extra with Microsoft's Fabric runtime inventory.

Maintainers run this when Microsoft publishes a new default image for a runtime,
then update the extra's pins in pyproject.toml to match. Inventories live in
https://github.com/microsoft/synapse-spark-runtime/tree/main/Fabric, one folder
per runtime; pass the raw URL (or a downloaded copy) of the default image's .md:

    python scripts/diff_runtime_inventory.py --runtime 2-0 \\
      "https://raw.githubusercontent.com/microsoft/synapse-spark-runtime/main/Fabric/Runtime%202.0%20(Spark%204.1)/Official-Spark4.1-default-2026-10-19.1-rc.1.md"

Exits 1 when a pin differs from the inventory.
"""
import argparse
import re
import sys
import tomllib
import urllib.request
from pathlib import Path

from packaging.requirements import Requirement

PYPROJECT = Path(__file__).resolve().parent.parent / "pyproject.toml"


def parse_inventory(text: str) -> dict[str, str]:
    """Map package name -> version from an inventory's Python Modules table.

    ``pyspark`` and ``delta-spark`` come from the System Environment header:
    the table's pyspark is Microsoft's own build, and Delta ships as a JVM
    component, not a Python module.
    """
    versions = {}
    section = None
    for line in text.splitlines():
        if line.startswith("# "):
            section = line[2:].strip()
            continue
        if section == "Python Modules" and line.startswith("|") and "-----" not in line:
            cells = [c.strip() for c in line.strip().strip("|").split("|")]
            for name, ver in zip(cells[0::2], cells[1::2]):
                if name and name != "Name":
                    versions[name.lower()] = ver
    spark = re.search(r"\*\*Apache Spark\*\*:\s*([\d.]+)", text)
    delta = re.search(r"\*\*Delta Lake\*\*:\s*(\d+\.\d+\.\d+)", text)
    if spark:
        versions["pyspark"] = spark.group(1)
    if delta:
        versions["delta-spark"] = delta.group(1)
    return versions


def diff_pins(pins: list[str], inventory: dict[str, str]) -> list[str]:
    problems = []
    for line in pins:
        req = Requirement(line)
        shipped = inventory.get(req.name.lower())
        pinned = ",".join(str(s) for s in req.specifier)
        if shipped is None:
            problems.append(f"{req.name}: pinned {pinned}, not in the inventory")
        elif not req.specifier.contains(shipped, prereleases=True):
            problems.append(f"{req.name}: pinned {pinned}, inventory ships {shipped}")
    return problems


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("inventory", help="URL or path of the runtime inventory .md")
    parser.add_argument("--runtime", default="2-0", help="extra suffix (default: 2-0)")
    args = parser.parse_args(argv)

    if args.inventory.startswith(("https://", "http://")):
        with urllib.request.urlopen(args.inventory, timeout=30) as resp:
            text = resp.read().decode("utf-8")
    else:
        text = Path(args.inventory).read_text(encoding="utf-8")

    extras = tomllib.loads(PYPROJECT.read_text())["project"]["optional-dependencies"]
    pins = extras[f"runtime-{args.runtime}"]
    problems = diff_pins(pins, parse_inventory(text))
    for problem in problems:
        print(problem)
    if not problems:
        print(f"runtime-{args.runtime}: all {len(pins)} pins match the inventory")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
