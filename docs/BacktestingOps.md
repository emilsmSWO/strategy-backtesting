# Backtesting operations

## Initial setup

1. Install the project on the Sandbox host (not in Docker) with `./bootstrap.sh` from `/srv/strategy-backtesting`.
2. Confirm `uv run pytest` passes and the bootstrap Numba kernel returns `45.0`.
3. Keep large archives, extracted CSV, DuckDB temporary files, Parquet data, and results off the SD card. Use NVMe when available or the configured NAS mount.
4. Begin with a single month and record wall time, peak RAM, and output size before scaling ingestion.

## Resource limits

The planned target is a 2 GB ARM64 host. DuckDB should initially use an 800 MB memory limit, two threads, `preserve_insertion_order = false`, and `/data/work/duckdb_tmp` for temporary spill files. Measure before increasing concurrency.

## Implementation status

The repository currently contains only the packaging/install scaffold and example configurations. `bt.ingest`, candle conversion, indicators, backtest engines, strategies, and reports are not implemented. Do not run ingestion or strategy commands until those modules and their tests exist.
