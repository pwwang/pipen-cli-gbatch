from __future__ import annotations

import itertools
import shutil

import pytest


@pytest.fixture(scope="session")
def fresh_dir(tmp_path_factory):
    """Session-scoped factory for clean temp directories under pytest's tmp."""
    root = tmp_path_factory.mktemp("property")
    counter = itertools.count()

    def _fresh(label: str = "case"):
        path = root / f"{label}-{next(counter)}"
        if path.exists():
            shutil.rmtree(path)
        path.mkdir(parents=True, exist_ok=True)
        return path

    return _fresh
