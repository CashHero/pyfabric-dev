#!/usr/bin/env python3
"""CLI entry point: check that the installed packages match a Fabric runtime.

The versions come from pyfabric-dev's ``runtime-<version>`` extras, which pin
the packages Microsoft ships in that Fabric runtime. Install with
``pip install "pyfabric-dev[runtime-2-0]"``, then run this in CI: a stale venv
or a later install that upgrades one of those packages fails here instead of
letting tests pass on versions Fabric doesn't run.
"""
import argparse
import sys
from importlib.metadata import PackageNotFoundError, requires, version

from packaging.requirements import Requirement

# Python each runtime runs, from the "System Environment" header of its inventory.
RUNTIME_PYTHON = {"2-0": (3, 13)}


def runtime_pins(runtime: str) -> list[Requirement]:
    """The requirements of pyfabric-dev's ``runtime-<runtime>`` extra."""
    extra = f"runtime-{runtime}"
    pins = []
    for line in requires("pyfabric-dev") or []:
        req = Requirement(line)
        if req.marker is not None and req.marker.evaluate({"extra": extra}):
            req.marker = None
            pins.append(req)
    return pins


def find_mismatches(pins, installed_version, python_version, expected_python) -> list[str]:
    """Describe each pin the environment doesn't satisfy, and a wrong Python."""
    problems = []
    if python_version[:2] != expected_python:
        problems.append(
            f"python: {'.'.join(map(str, python_version[:2]))} installed, "
            f"runtime runs {'.'.join(map(str, expected_python))}"
        )
    for req in pins:
        installed = installed_version(req.name)
        if installed is None:
            problems.append(f"{req.name}: not installed, runtime ships {req.specifier}")
        elif not req.specifier.contains(installed, prereleases=True):
            problems.append(f"{req.name}: {installed} installed, runtime ships {req.specifier}")
    return problems


def _installed_version(name: str):
    try:
        return version(name)
    except PackageNotFoundError:
        return None


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        prog="pyfabric-check-runtime",
        description="Check that installed packages match a Microsoft Fabric runtime.",
    )
    parser.add_argument(
        "--runtime",
        default="2.0",
        help="Fabric runtime version (default: 2.0)",
    )
    args = parser.parse_args(argv)
    runtime = args.runtime.replace(".", "-")

    if runtime not in RUNTIME_PYTHON:
        known = ", ".join(r.replace("-", ".") for r in RUNTIME_PYTHON)
        print(f"Unknown Fabric runtime {args.runtime!r}; known: {known}", file=sys.stderr)
        return 2

    pins = runtime_pins(runtime)
    problems = find_mismatches(
        pins, _installed_version, sys.version_info, RUNTIME_PYTHON[runtime]
    )
    label = f"Fabric Runtime {runtime.replace('-', '.')}"
    if problems:
        print(f"The environment doesn't match {label}:", file=sys.stderr)
        for problem in problems:
            print(f"  {problem}", file=sys.stderr)
        print(
            f'Reinstall with: pip install "pyfabric-dev[runtime-{runtime}]"',
            file=sys.stderr,
        )
        return 1
    print(f"OK: Python and {len(pins)} packages match {label}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
