"""Tests for the Fabric runtime pins and the checks built on them."""
import importlib.util
from pathlib import Path

from packaging.requirements import Requirement

from pyfabric_dev.cli.check_runtime import find_mismatches, runtime_pins

REPO = Path(__file__).resolve().parent.parent


def _load_diff_script():
    spec = importlib.util.spec_from_file_location(
        "diff_runtime_inventory", REPO / "scripts" / "diff_runtime_inventory.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_runtime_pins_reads_the_extra():
    pins = {req.name: str(req.specifier) for req in runtime_pins("2-0")}
    assert pins["pyspark"] == "==4.1.1"
    assert pins["delta-spark"] == "==4.2.0"
    assert "pytest" not in pins  # the dev extra stays out
    assert "python-dotenv" not in pins  # core dependencies stay out


def test_runtime_pins_unknown_runtime_is_empty():
    assert runtime_pins("9-9") == []


def test_find_mismatches_accepts_a_matching_environment():
    pins = [Requirement("numpy==2.4.1")]
    assert find_mismatches(pins, {"numpy": "2.4.1"}.get, (3, 13, 2), (3, 13)) == []


def test_find_mismatches_reports_wrong_missing_and_python():
    pins = [Requirement("numpy==2.4.1"), Requirement("pyarrow==24.0.0")]
    problems = find_mismatches(pins, {"numpy": "2.5.5"}.get, (3, 14, 0), (3, 13))
    assert problems == [
        "python: 3.14 installed, runtime runs 3.13",
        "numpy: 2.5.5 installed, runtime ships ==2.4.1",
        "pyarrow: not installed, runtime ships ==24.0.0",
    ]


INVENTORY = """\
# System Environment
*   **Apache Spark**: 4.1.1
*   **Delta Lake**: 4.2.0.20260929.1

# Python Modules
|Name|Version|Name|Version|
|-----|-----|-----|-----|
|numpy|2.4.1|pandas|2.3.3|
|pyspark|4.1.1.5.5.20260428.5|
|pyarrow|24.0.0|

# Java and Scala Libraries
|Name|Version|
|-----|-----|
|requests|2.13-0.9.0|
"""


def test_parse_inventory_reads_python_modules_and_header():
    versions = _load_diff_script().parse_inventory(INVENTORY)
    assert versions["numpy"] == "2.4.1"
    assert versions["pandas"] == "2.3.3"
    assert versions["pyspark"] == "4.1.1"  # the header, not Microsoft's build
    assert versions["delta-spark"] == "4.2.0"
    assert "requests" not in versions  # Java/Scala tables are ignored


def test_diff_pins_reports_drift_and_missing():
    script = _load_diff_script()
    problems = script.diff_pins(
        ["numpy==2.4.1", "pyarrow==26.0.1", "openpyxl==3.1.5"],
        script.parse_inventory(INVENTORY),
    )
    assert problems == [
        "pyarrow: pinned ==26.0.1, inventory ships 24.0.0",
        "openpyxl: pinned ==3.1.5, not in the inventory",
    ]
