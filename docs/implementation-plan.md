# Scaffold plan and decisions

## Scope

Establish an installable repository that matches the host and packaging recommendations. This change does not implement data ingestion, candle construction, indicators, backtest engines, strategies, or reports.

## Plan

- [x] Add project metadata, dependency lock, package/test skeleton, example configurations, and setup documentation.
- [x] Keep `bootstrap.sh` unprivileged; rely on host-prepared tools and directories.
- [x] Verify dependency sync, pytest, and Numba compilation locally, then repeat on Sandbox.
- [ ] Push a review branch, open a pull request to `main`, and merge it after checks pass.
- [ ] Clone the merged `main` on Sandbox and install/test there.

## Decisions

- Repository: `emilsmSWO/strategy-backtesting`; project checkout: `/opt/data/projects/Project/strategy-backtesting`; Sandbox checkout: `/srv/strategy-backtesting`.
- Python dependencies follow `docs/Recommendations.md`; `pytest` is a development dependency.
- `uv.lock` is committed and setup uses `uv sync --locked` for reproducibility.
- Sandbox installation runs as the unprivileged `backtest` account. The bootstrap script does not use `sudo` or install OS packages.
- `/data/work` and `/data/hot` currently reside on the SD card. The scaffold does not ingest datasets or create large artifacts there; large workloads wait for NVMe or use NAS storage.
- The current milestone proves dependency installation and Numba availability only. Project functionality remains future work and must be implemented with data-contract tests before use.

## Open implementation work

Implement and test the Binance ingest pipeline, Parquet validation/manifest, candle conversion and indicators, strategy engines, result persistence, and report generation in separate reviewed changes.
