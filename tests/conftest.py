"""Download the third-party test networks that are not shipped (see THIRD_PARTY_DATA.md)."""

from __future__ import annotations

import warnings


def pytest_sessionstart(session) -> None:
    if hasattr(session.config, "workerinput"):  # pytest-xdist worker: the controller already fetched
        return
    from powermodelconverter.fetch_data import ensure

    try:
        ensure()
    except Exception as exc:  # offline: the tests that need the data fail with a missing-file error
        warnings.warn(f"could not download the test data ({exc}); run python scripts/fetch_test_data.py", stacklevel=1)
