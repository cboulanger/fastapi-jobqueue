"""Message codes: a message as a code with parameters, rendered by a formatter the host injects."""

from __future__ import annotations

import asyncio
import sqlite3
from collections.abc import Mapping
from pathlib import Path

import httpx
import pytest
from pydantic import JsonValue

from fastapi_jobqueue import MESSAGES, Job, JobContext, JobManager, MemoryJobStore, MessageDetail, ResourceBusy, SqliteJobStore
from fastapi_jobqueue.errors import JobNotFound

from .conftest import Clock, RecordingHooks, app_for, make_manager, wait_status

pytestmark = pytest.mark.anyio

ALICE = {"x-user": "alice"}


def formatter(code: str, params: Mapping[str, JsonValue]) -> str | None:
    if code == "test:pages":
        return f"{params['done']} pages done"
    if code == "jobqueue.not_resumed":
        return "Not resumed (host text)"
    return None


def test_render_message() -> None:
    manager = JobManager(MemoryJobStore(), messages=formatter)
    assert manager.render_message("test:pages", {"done": 3}) == "3 pages done"
    assert manager.render_message("jobqueue.not_resumed") == "Not resumed (host text)"
    assert manager.render_message("jobqueue.worker_lost") == MESSAGES["jobqueue.worker_lost"]
    assert manager.render_message("test:unknown") == "test:unknown"

    def broken(code: str, params: Mapping[str, JsonValue]) -> str | None:
        raise KeyError(code)

    assert JobManager(MemoryJobStore(), messages=broken).render_message("jobqueue.not_resumed") == MESSAGES["jobqueue.not_resumed"]


async def test_report_with_a_message_code(clock: Clock, hooks: RecordingHooks) -> None:
    manager = make_manager(MemoryJobStore(), clock, hooks)
    manager.messages = formatter
    gate = asyncio.Event()
    reported = asyncio.Event()

    @manager.handler("pages")
    async def pages(ctx: JobContext, _params: None) -> None:
        await ctx.report(message_code="test:pages", message_params={"done": 2})
        reported.set()
        await gate.wait()
        await ctx.report(message="plain text")

    await manager.start()
    try:
        job = await manager.submit("pages", owner="alice")
        await asyncio.wait_for(reported.wait(), 5)
        current = await manager.get(job.id)
        assert current.message == "2 pages done"
        assert current.message_detail == MessageDetail(code="test:pages", params={"done": 2})
        events = manager.store.events_after(job.id, 0)
        assert events[-1].message_detail is not None and events[-1].message_detail.code == "test:pages"
        gate.set()
        done = await wait_status(manager, job.id, "done")
        assert done.message == "plain text" and done.message_detail is None
    finally:
        await manager.stop()


async def test_a_handler_error_with_a_code(manager: JobManager) -> None:
    class Rejected(Exception):
        status_code = 422

        def __init__(self, code: str, **params: JsonValue):
            super().__init__()
            self.code = code
            self.params = params

    manager.messages = formatter

    @manager.handler("fails")
    async def fails(ctx: JobContext, _params: None) -> None:
        raise Rejected("test:pages", done=5)

    await manager.start()
    job = await manager.submit("fails", owner="alice")
    failed = await wait_status(manager, job.id, "error")
    assert failed.error is not None
    assert (failed.error.code, failed.error.params, failed.error.message, failed.error.status) == ("test:pages", {"done": 5}, "5 pages done", 422)


async def test_errors_of_the_job_queue_have_codes(db_path: Path) -> None:
    started = asyncio.Event()

    async def once(ctx: JobContext, _params: None) -> None:
        started.set()
        await asyncio.sleep(60)

    first = make_manager(SqliteJobStore(db_path))
    first.handler("once")(once)
    await first.start()
    job = await first.submit("once", owner="alice")
    await asyncio.wait_for(started.wait(), 5)
    await first.stop()

    second = make_manager(SqliteJobStore(db_path))
    second.handler("once")(once)
    await second.start()
    try:
        failed = await wait_status(second, job.id, "error")
    finally:
        await second.stop()
    assert failed.error is not None and failed.error.code == "jobqueue.worker_lost"
    assert failed.error.message == MESSAGES["jobqueue.worker_lost"]


async def test_an_expired_job_has_a_message_code(manager: JobManager, clock: Clock) -> None:
    manager.messages = formatter
    manager.register_type("batches", resume_window=60)
    await manager.start()
    job = await manager.submit("batches", owner="alice")
    await manager.claim(job.id, "tab-1")
    clock.advance(manager.lease_ttl + 1)
    await wait_status(manager, job.id, "interrupted")
    clock.advance(61)
    expired = await wait_status(manager, job.id, "expired")
    assert expired.message == "Not resumed (host text)"
    assert expired.message_detail == MessageDetail(code="jobqueue.not_resumed")


async def test_client_job_reports_a_message_code(manager: JobManager) -> None:
    manager.messages = formatter
    manager.register_type("batches")
    await manager.start()
    job = await manager.submit("batches", owner="alice")
    base = f"/jobs/{job.id}"
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app_for(manager)), base_url="http://test") as client:
        assert (await client.post(f"{base}/claim", json={"holder": "tab-1"}, headers=ALICE)).status_code == 200
        response = await client.post(f"{base}/report", json={"holder": "tab-1", "message_detail": {"code": "test:pages", "params": {"done": 1}}}, headers=ALICE)
        assert response.status_code == 200
        body = response.json()
        assert body["message"] == "1 pages done" and body["message_detail"] == {"code": "test:pages", "params": {"done": 1}}
        response = await client.post(f"{base}/report", json={"holder": "tab-1", "message": "plain"}, headers=ALICE)
        assert response.json()["message"] == "plain" and response.json()["message_detail"] is None


def test_an_old_database_gets_the_new_columns(db_path: Path) -> None:
    conn = sqlite3.connect(db_path)
    conn.executescript("""
        CREATE TABLE jobs (id TEXT PRIMARY KEY, type TEXT NOT NULL, owner TEXT NOT NULL, visibility TEXT NOT NULL, driver TEXT NOT NULL, status TEXT NOT NULL, progress TEXT NOT NULL, message TEXT, data TEXT, params TEXT, input_hash TEXT, result TEXT, error TEXT, resources TEXT NOT NULL, lease_holder TEXT, lease_expires REAL, cancel_requested INTEGER NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0, seq INTEGER NOT NULL DEFAULT 0, idempotency_key TEXT, created_at REAL NOT NULL, updated_at REAL NOT NULL, finished_at REAL, expires_at REAL);
        CREATE TABLE job_events (id INTEGER PRIMARY KEY AUTOINCREMENT, job_id TEXT NOT NULL REFERENCES jobs (id) ON DELETE CASCADE, seq INTEGER NOT NULL, at REAL NOT NULL, status TEXT NOT NULL, progress TEXT NOT NULL, message TEXT, data TEXT, result TEXT, error TEXT, cancel_requested INTEGER NOT NULL DEFAULT 0);
        INSERT INTO jobs (id, type, owner, visibility, driver, status, progress, message, resources, created_at, updated_at) VALUES ('a', 't', 'alice', 'owner', 'server', 'queued', '{}', 'old', '[]', 0, 0);
    """)
    conn.close()
    store = SqliteJobStore(db_path)
    old = store.get("a")
    assert old is not None and old.message == "old" and old.message_detail is None
    changed = store.update("a", {"message": "x", "message_detail": MessageDetail(code="c", params={"n": 1})}, now=1.0)
    assert changed is not None and changed.message_detail == MessageDetail(code="c", params={"n": 1})
    assert store.events_after("a", 0)[-1].message_detail == MessageDetail(code="c", params={"n": 1})
    store.close()


def phase_formatter(code: str, params: Mapping[str, JsonValue]) -> str | None:
    if code == "test:phase":
        return f"Reading {params['what']}"
    return formatter(code, params)


async def test_report_with_a_phase_code(clock: Clock, hooks: RecordingHooks) -> None:
    manager = make_manager(MemoryJobStore(), clock, hooks)
    manager.messages = phase_formatter
    gate = asyncio.Event()
    last_gate = asyncio.Event()
    reported = asyncio.Event()
    counted = asyncio.Event()

    @manager.handler("phases")
    async def phases(ctx: JobContext, _params: None) -> None:
        await ctx.report(phase_code="test:phase", phase_params={"what": "images"}, done=1, total=4)
        reported.set()
        await gate.wait()
        # the same phase in another thread keeps its code and counts on
        await asyncio.to_thread(ctx.report_threadsafe, done=2)
        await ctx.flush()
        counted.set()
        await last_gate.wait()
        await ctx.report(phase="Plain phase")

    await manager.start()
    try:
        job = await manager.submit("phases", owner="alice")
        await asyncio.wait_for(reported.wait(), 5)
        progress = (await manager.get(job.id)).progress
        assert progress.phase == "Reading images"
        assert progress.phase_detail == MessageDetail(code="test:phase", params={"what": "images"})
        assert (progress.done, progress.total) == (1, 4)
        gate.set()
        await asyncio.wait_for(counted.wait(), 5)
        progress = (await manager.get(job.id)).progress
        assert progress.phase_detail is not None and progress.done == 2
        last_gate.set()
        done = await wait_status(manager, job.id, "done")
        assert done.progress.phase == "Plain phase" and done.progress.phase_detail is None
        assert done.progress.total is None
    finally:
        await manager.stop()


async def test_client_job_reports_a_phase_code(manager: JobManager) -> None:
    manager.messages = phase_formatter
    manager.register_type("batches")
    await manager.start()
    job = await manager.submit("batches", owner="alice")
    base = f"/jobs/{job.id}"
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app_for(manager)), base_url="http://test") as client:
        assert (await client.post(f"{base}/claim", json={"holder": "tab-1"}, headers=ALICE)).status_code == 200
        progress = {"phase_detail": {"code": "test:phase", "params": {"what": "pages"}}, "done": 1, "total": 2}
        response = await client.post(f"{base}/report", json={"holder": "tab-1", "progress": progress}, headers=ALICE)
        assert response.status_code == 200
        assert response.json()["progress"]["phase"] == "Reading pages"


def test_errors_raised_by_the_job_queue_have_codes() -> None:
    manager = JobManager(MemoryJobStore())
    error = manager.error(JobNotFound, "jobqueue.errors.job_not_found", job_id="j1")
    assert (error.code, error.params, error.message) == ("jobqueue.errors.job_not_found", {"job_id": "j1"}, "Job not found: j1")
    assert ResourceBusy("busy").code is None


async def test_structured_errors_of_the_rest_api(manager: JobManager) -> None:
    await manager.start()
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app_for(manager)), base_url="http://test") as client:
        response = await client.get("/jobs/missing", headers=ALICE)
        assert response.status_code == 404 and response.json()["detail"] == "Job not found: missing"
        manager.structured_errors = True
        response = await client.get("/jobs/missing", headers=ALICE)
        assert response.status_code == 404
        assert response.json()["detail"] == {"code": "jobqueue.errors.job_not_found", "params": {"job_id": "missing"}, "message": "Job not found: missing"}


async def test_a_host_error_with_a_code_keeps_it(clock: Clock) -> None:
    class BusyHooks(RecordingHooks):
        def acquire(self, job: Job) -> None:
            raise ResourceBusy("file.pdf is busy", code="host:busy", params={"file": "file.pdf"})

    manager = make_manager(MemoryJobStore(), clock, BusyHooks())
    manager.structured_errors = True
    manager.register_type("batches")
    await manager.start()
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app_for(manager)), base_url="http://test") as client:
            response = await client.post("/jobs", json={"type": "batches", "resources": ["file.pdf"]}, headers=ALICE)
            assert response.status_code == 409
            assert response.json()["detail"] == {"code": "host:busy", "params": {"file": "file.pdf"}, "message": "file.pdf is busy"}
    finally:
        await manager.stop()
