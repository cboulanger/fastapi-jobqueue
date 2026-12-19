"""Several processes open the same new database at once, as the workers of a server do on its first start."""

from __future__ import annotations

import multiprocessing
import sys
from multiprocessing.synchronize import Event
from pathlib import Path

import pytest

from fastapi_jobqueue import SqliteJobStore


def _open(path: str, start: Event) -> None:
    start.wait()
    SqliteJobStore(path).close()


@pytest.mark.skipif(sys.platform == "win32", reason="needs the fork start method, which starts the processes close enough together")
def test_concurrent_open_of_a_new_database(tmp_path: Path) -> None:
    context = multiprocessing.get_context("fork")
    for round_ in range(30):
        path = str(tmp_path / f"jobs-{round_}.db")
        start = context.Event()
        processes = [context.Process(target=_open, args=(path, start)) for _ in range(8)]
        for process in processes:
            process.start()
        start.set()
        for process in processes:
            process.join(60)
        assert [process.exitcode for process in processes] == [0] * len(processes), f"round {round_}"
