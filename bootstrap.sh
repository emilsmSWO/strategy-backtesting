#!/usr/bin/env bash
set -euo pipefail

if [[ "$EUID" -eq 0 ]]; then
  printf 'Uruchom bootstrap jako nieuprzywilejowany użytkownik projektu, nie root.\n' >&2
  exit 1
fi

ROOT="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)"

for command in uv python3; do
  if ! command -v "$command" >/dev/null 2>&1; then
    printf 'Missing required command: %s\n' "$command" >&2
    exit 1
  fi
done

for path in /data/work /data/hot; do
  if [[ ! -d "$path" || ! -w "$path" ]]; then
    printf 'Required writable directory is missing: %s\n' "$path" >&2
    exit 1
  fi
done

cd "$ROOT"
uv sync --locked
uv run pytest
uv run python -c 'import duckdb, polars, numba, pyarrow; from bt.diagnostics import numba_smoke; result = numba_smoke(); print("versions:", duckdb.__version__, polars.__version__, numba.__version__, pyarrow.__version__); print(f"Numba ARM64 smoke test: {result}"); assert result == 45.0'
