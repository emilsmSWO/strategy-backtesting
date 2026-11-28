# Strategy Backtesting

Python backtesting project for Binance trade and candle data, designed for a small ARM64 host. The full design and operating constraints are in [`docs/Recommendations.md`](docs/Recommendations.md).

## Current state

This repository is an initial, installable scaffold. It includes the dependency set, example YAML configurations, and a Numba installation smoke test. The ingest, candle, strategy, execution, and reporting modules described in the recommendations have **not** been implemented yet.

## Install on Sandbox

The host must have Python 3.12+, `uv`, and writable `/data/work` and `/data/hot` directories. From `/srv/strategy-backtesting` run:

```bash
./bootstrap.sh
```

This syncs the locked environment, runs the test suite, and verifies a compiled Numba kernel. Do not place large temporary or Parquet datasets on the Sandbox SD card; wait for NVMe or use the NAS paths defined for data.

## Development

```bash
uv sync --locked
uv run pytest
```

See [`docs/BacktestingOps.md`](docs/BacktestingOps.md) for setup notes and the next implementation steps.
