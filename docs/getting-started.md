# Getting started

`pyfabric-dev` is a local development framework for Microsoft Fabric
notebooks. It solves two specific problems:

1. **Fabric notebooks can't import Python modules.** You write `.py`
   files in `src/`, the framework compiles them into Fabric `.Notebook`
   artifacts you commit to git, and Fabric runs them. Reviews happen on
   the Python sources, not the notebooks.
2. **Fabric notebooks are nearly impossible to test locally.** The
   framework mocks `notebookutils` / `mssparkutils`, builds a
   Delta-enabled Spark session, and runs your notebook code in a normal
   Python process.

## Install

```bash
pip install "pyfabric-dev[runtime-2-0]"
```

Or pin in `requirements.txt`:

```
pyfabric-dev[runtime-2-0]==0.7.0
```

Requirements:

- Python **3.13** or **3.14** (Fabric Runtime 2.0 runs 3.13)
- Java 17+ (for PySpark; 21 matches Fabric Runtime 2.0)
- PySpark and `delta-spark` are pulled in transitively

### Matching a Fabric runtime

Local tests only mean something if they run on the package versions Fabric
runs. The `runtime-2-0` extra pins the packages Fabric Runtime 2.0 ships
(`pyspark`, `delta-spark`, `pandas`, `numpy`, `pyarrow`, `requests`, `openpyxl`,
`azure-core`, `azure-identity`, `azure-keyvault-secrets`) to the versions in
Microsoft's [package inventory](https://github.com/microsoft/synapse-spark-runtime/tree/main/Fabric)
for the runtime's default image. Leave these packages out of your own
requirements, or pip reports a conflict.

A venv can still drift: an old venv, or a later install that upgrades one of
those packages. Run the check in CI and after setting up a venv:

```bash
pyfabric-check-runtime --runtime 2.0
```

It exits 1 and lists each package (and the Python version) that doesn't match.

## Five-minute walkthrough

```bash
# 1. Clone the example
git clone https://github.com/CashHero/pyfabric-dev.git
cd pyfabric-dev/examples/minimal-medallion

# 2. Generate notebooks from the Python sources in src/
pyfabric-generate --project-root .

# 3. Run the tests in parallel
pyfabric-test --project-root . --config config/test_batches.json

# 4. Run the full pipeline locally
pyfabric-run-pipeline --project-root . sales_etl
```

The example is described in `examples/minimal-medallion/README.md`.

## CLI surface

| Command | Purpose |
|---|---|
| `pyfabric-generate` | Compile Python modules under `src/` into Fabric `.Notebook` artifacts |
| `pyfabric-run-notebook` | Execute one notebook locally (resolves `%run` deps) |
| `pyfabric-run-pipeline` | Execute a `pipeline-content.json` DAG locally |
| `pyfabric-test` | Run pytest in parallel with isolated Spark metastores per worker |
| `pyfabric-check-runtime` | Check that Python and the installed packages match a Fabric runtime |

All four accept `--project-root <dir>` to target a consumer project (defaults to CWD).

## Next steps

- [Source-of-truth pattern](source-of-truth-pattern.md) — how `src/` →
  `.Notebook/` works and why
- [Local execution](local-execution.md) — how the runner mocks Fabric APIs
- [Testing](testing.md) — fixtures, parallelism, batching
- [Hooks reference](hooks-reference.md) — customize the runners for your project
