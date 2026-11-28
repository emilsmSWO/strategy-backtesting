# Scaffold plan and decisions

## Scope

Establish an installable repository that matches the host and packaging recommendations. This change does not implement data ingestion, candle construction, indicators, backtest engines, strategies, or reports.

## Plan

- [x] Add project metadata, dependency lock, package/test skeleton, example configurations, and setup documentation.
- [x] Keep `bootstrap.sh` unprivileged; rely on host-prepared tools and directories.
- [x] Verify dependency sync, pytest, and Numba compilation locally and on the Sandbox.
- [x] Open PR #1 and merge the reviewed scaffold into `main` after local gates passed.
- [x] Clone merged `main` on Sandbox and install/test there.

## Decisions

- Repository: `emilsmSWO/strategy-backtesting`; project checkout: `/opt/data/projects/Project/strategy-backtesting`; Sandbox checkout: `/srv/strategy-backtesting`.
- Python dependencies follow `docs/Recommendations.md`; `pytest` is a development dependency.
- `uv.lock` is committed and setup uses `uv sync --locked` for reproducibility.
- Sandbox installation runs as the unprivileged `backtest` account. The bootstrap script refuses root and does not install OS packages.
- `/data/work` and `/data/hot` currently reside on the SD card. The scaffold does not ingest datasets or create large artifacts there; large workloads wait for NVMe or use NAS storage.
- The current milestone proves dependency installation and Numba availability only. Project functionality remains future work and must be implemented with data-contract tests before use.

## Deployment verification

- PR: https://github.com/emilsmSWO/strategy-backtesting/pull/1 (merged).
- Merged `main` SHA: `e68d96627cc4d7f2b6500c7c1e8f32464af25b51`.
- Sandbox: `radxa-cubie-a5e`, ARM64, Python 3.13.5, `uv 0.12.13`.
- `uv sync --locked` succeeded; `uv run pytest`: 1 passed; the Numba kernel returned `45.0`.
- Installed versions: DuckDB 2.0.1, Polars 2.2.0, Numba 0.68.1, PyArrow 26.0.1.
- Bootstrap refused root and completed as `backtest` (UID 987); `/data/work` and `/data/hot` remain owned by `backtest`.
- `vm.swappiness` is 30. No GitHub Actions workflow/check was included; repository edits and tests were verified locally and on the target ARM64 Sandbox.

## Open implementation work

Implement and test the Binance ingest pipeline, Parquet validation/manifest, candle conversion and indicators, strategy engines, result persistence, and report generation in separate reviewed changes.
