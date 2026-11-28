from bt.diagnostics import numba_smoke


def test_numba_kernel_compiles_and_runs() -> None:
    assert numba_smoke() == 45.0
