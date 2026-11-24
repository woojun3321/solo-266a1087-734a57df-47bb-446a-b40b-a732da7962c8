"""Tests for shared per-package CSV generation (single flight, fan-out)."""

from __future__ import annotations

import csv
import os
import io
import threading
import time

import pytest

from app import service
from app.downloads import DownloadFailed, DownloadManager, StreamAborted


@pytest.fixture()
def client(tmp_path, monkeypatch):
    monkeypatch.setenv("SUPPLY_DB", str(tmp_path / "supply.db"))
    monkeypatch.setenv("SUPPLY_SPOOL_DIR", str(tmp_path / "spool"))
    from fastapi.testclient import TestClient

    from app.main import app

    with TestClient(app) as test_client:
        yield test_client


def publish(client, tickets, parts, row_limit, batch="b1"):
    response = client.post(
        f"/api/batches/{batch}/publish",
        files={
            "tickets": ("tickets.csv", tickets.encode(), "text/csv"),
            "parts": ("parts.csv", parts.encode(), "text/csv"),
        },
        data={"row_limit": str(row_limit)},
    )
    assert response.status_code == 201, response.text
    return response.json()


def read_rows(text):
    return list(csv.reader(io.StringIO(text)))


def publish_sized(client, count, row_limit=None):
    tickets = "ticket_no,station\n" + "".join(
        f"W{i:05d},S{i % 7}\n" for i in range(count)
    )
    parts = "ticket_no,part_code\n" + "".join(
        f"W{i:05d},P{i % 11}\n" for i in range(count)
    )
    return publish(client, tickets, parts, row_limit or count)


def spool_files(client):
    from app.main import app

    directory = app.state.downloads.spool_dir
    if not directory.exists():
        return []
    return sorted(directory.iterdir())


def wait_until(predicate, timeout=10.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return False


# --------------------------------------------------------------------------
# Manager-level behaviour: one generation per (version, package), fan-out to
# every subscriber, cleanup after the last one leaves.
# --------------------------------------------------------------------------


def rows_csv(ticket_count: int) -> str:
    buffer = io.StringIO(newline="")
    writer = csv.writer(buffer)
    writer.writerow(["ticket_no", "station", "part_code"])
    for index in range(ticket_count):
        writer.writerow([f"W{index:05d}", "S", f"P{index % 11}"])
    return buffer.getvalue()


def test_manager_generates_once_for_overlapping_subscribers(tmp_path):
    calls = []
    gate = threading.Event()

    def factory():
        calls.append(1)
        yield "ticket_no,station,part_code\n"
        gate.wait(10)
        yield "W1,S,P1\n"
        yield "W2,S,P2\n"

    manager = DownloadManager(tmp_path / "spool")
    try:
        first = manager.acquire("v1", 1, factory)
        second = manager.acquire("v1", 1, factory)
        gate.set()
        assert first.poll()[1] is False
        chunks = []

        async def drain(subscription):
            async for chunk in subscription.iter_chunks():
                chunks.append(chunk)

        import anyio

        async def run():
            await second.wait_started()
            await drain(first)
            await drain(second)

        anyio.run(run)
        assert calls == [1]
        csv_text = b"".join(chunks[-2:] if False else chunks).decode()
        # Each subscriber receives the complete CSV from the beginning.
        assert csv_text.count("ticket_no,station,part_code\n") == 2
        assert csv_text.count("W1,S,P1\n") == 2
        assert csv_text.count("W2,S,P2\n") == 2
    finally:
        manager.shutdown()


def test_manager_keeps_serving_after_one_subscriber_leaves(tmp_path):
    produced = threading.Event()
    release = threading.Event()

    def factory():
        yield "ticket_no,station,part_code\n"
        yield "W1,S,P1\n"
        produced.set()
        release.wait(10)
        yield "W2,S,P2\n"

    manager = DownloadManager(tmp_path / "spool")
    try:
        slow = manager.acquire("v1", 1, factory)
        fast = manager.acquire("v1", 1, factory)
        assert produced.wait(10)
        # The slow subscriber disconnects before the generation finishes.
        slow.close()
        release.set()

        chunks = []

        async def drain():
            async for chunk in fast.iter_chunks():
                chunks.append(chunk)

        import anyio

        anyio.run(drain)
        assert b"".join(chunks) == (
            b"ticket_no,station,part_code\nW1,S,P1\nW2,S,P2\n"
        )
    finally:
        manager.shutdown()


def test_manager_removes_spool_after_last_subscriber_and_regenerates(tmp_path):
    calls = []

    def factory():
        calls.append(1)
        yield "ticket_no,station,part_code\n"
        yield "W1,S,P1\n"

    import anyio

    async def drain(subscription):
        chunks = []
        async for chunk in subscription.iter_chunks():
            chunks.append(chunk)
        return b"".join(chunks)

    manager = DownloadManager(tmp_path / "spool")
    try:
        subscription = manager.acquire("v1", 1, factory)
        assert anyio.run(drain, subscription) == (
            b"ticket_no,station,part_code\nW1,S,P1\n"
        )
        spool = manager.spool_dir
        assert wait_until(lambda: not list(spool.iterdir()))
        assert manager.active_keys() == ()

        # A later download starts a fresh generation and gets the same CSV.
        again = manager.acquire("v1", 1, factory)
        assert anyio.run(drain, again) == (
            b"ticket_no,station,part_code\nW1,S,P1\n"
        )
        assert calls == [1, 1]
    finally:
        manager.shutdown()


def test_manager_failure_before_first_byte_is_raised_on_wait(tmp_path):
    class Boom(Exception):
        pass

    def factory():
        raise Boom("cannot read snapshot")
        yield  # pragma: no cover

    import anyio

    manager = DownloadManager(tmp_path / "spool")
    try:
        subscription = manager.acquire("v1", 1, factory)
        with pytest.raises(Boom):
            anyio.run(subscription.wait_started)

        # While the failed generation is still registered, a joiner is told
        # about the failure rather than starting a duplicate attempt.
        with pytest.raises(Boom):
            manager.acquire("v1", 1, factory)

        subscription.close()
        assert wait_until(lambda: manager.active_keys() == ())
        # Once nobody follows it, a later request retries from scratch.
        again = manager.acquire("v1", 1, factory)
        with pytest.raises(Boom):
            anyio.run(again.wait_started)
        again.close()
    finally:
        manager.shutdown()


# --------------------------------------------------------------------------
# HTTP behaviour
# --------------------------------------------------------------------------


def test_overlapping_http_downloads_use_one_generation(client, tmp_path, monkeypatch):
    manifest = publish_sized(client, 400)
    url = manifest["packages"][0]["download_url"]

    from app.db import connect, database_path

    conn = connect(database_path())
    try:
        expected = "".join(service.iter_package_csv(conn, manifest["version"], 1))
    finally:
        conn.close()

    calls = []
    started = threading.Event()
    gate = threading.Event()
    original = service.iter_package_csv

    def slow(conn, version, package_no):
        calls.append(1)
        for index, line in enumerate(original(conn, version, package_no)):
            yield line
            if index == 1:
                started.set()
                gate.wait(10)

    monkeypatch.setattr(service, "iter_package_csv", slow)

    bodies = []
    errors = []

    def download():
        try:
            response = client.get(url)
            assert response.status_code == 200
            bodies.append(response.content)
        except Exception as exc:  # pragma: no cover - re-raised below
            errors.append(exc)

    first = threading.Thread(target=download)
    first.start()
    assert started.wait(10)
    second = threading.Thread(target=download)
    second.start()
    assert wait_until(lambda: len(calls) == 1 and _subscriber_count(client) == 2)
    gate.set()
    first.join(20)
    second.join(20)

    assert not errors
    assert calls == [1]
    assert [body.decode("utf-8") for body in bodies] == [expected, expected]


def _subscriber_count(client) -> int:
    from app.main import app

    manager = app.state.downloads
    with manager._lock:
        return sum(job._readers for job in manager._jobs.values())


def test_each_late_request_receives_the_csv_from_byte_zero(client, monkeypatch):
    manifest = publish_sized(client, 200)
    url = manifest["packages"][0]["download_url"]
    expected = client.get(url).content

    gate = threading.Event()
    started = threading.Event()
    original = service.iter_package_csv

    def slow(conn, version, package_no):
        for index, line in enumerate(original(conn, version, package_no)):
            yield line
            if index == 1:
                started.set()
                gate.wait(10)

    monkeypatch.setattr(service, "iter_package_csv", slow)

    result = {}

    def download():
        result["body"] = client.get(url).content

    worker = threading.Thread(target=download)
    worker.start()
    assert started.wait(10)
    late = client.get(url)
    assert late.status_code == 200
    gate.set()
    worker.join(20)
    assert result["body"] == expected
    assert late.content == expected


def test_spool_file_exists_while_generating_and_is_removed_after(client, monkeypatch):
    manifest = publish_sized(client, 100)
    url = manifest["packages"][0]["download_url"]

    gate = threading.Event()
    started = threading.Event()
    original = service.iter_package_csv

    def slow(conn, version, package_no):
        for index, line in enumerate(original(conn, version, package_no)):
            yield line
            if index == 1:
                started.set()
                gate.wait(10)

    monkeypatch.setattr(service, "iter_package_csv", slow)
    result = {}
    worker = threading.Thread(target=lambda: result.setdefault("body", client.get(url).content))
    worker.start()
    assert started.wait(10)
    assert spool_files(client), "spool file should exist during generation"
    gate.set()
    worker.join(20)
    assert wait_until(lambda: spool_files(client) == [])


def test_download_regenerates_after_previous_generation_finished(client, monkeypatch):
    manifest = publish_sized(client, 50)
    url = manifest["packages"][0]["download_url"]
    calls = []
    original = service.iter_package_csv

    def counting(conn, version, package_no):
        calls.append((version, package_no))
        yield from original(conn, version, package_no)

    monkeypatch.setattr(service, "iter_package_csv", counting)
    first = client.get(url)
    second = client.get(url)
    assert first.content == second.content
    assert calls == [(manifest["version"], 1), (manifest["version"], 1)]


def test_generation_failure_before_first_byte_returns_error(client, monkeypatch):
    manifest = publish_sized(client, 10)
    url = manifest["packages"][0]["download_url"]

    def broken(conn, version, package_no):
        raise service.CorruptSnapshot("snapshot damaged")
        yield  # pragma: no cover

    monkeypatch.setattr(service, "iter_package_csv", broken)
    response = client.get(url)
    assert response.status_code == 409
    assert "snapshot damaged" in response.text


def test_generation_failure_mid_stream_truncates_started_download(client, monkeypatch):
    manifest = publish_sized(client, 3000)
    url = manifest["packages"][0]["download_url"]

    def broken(conn, version, package_no):
        yield "ticket_no,station,part_code\n"
        for index in range(3000):
            yield f"W{index:05d},S,P\n"
        raise service.CorruptSnapshot("snapshot damaged halfway")

    monkeypatch.setattr(service, "iter_package_csv", broken)
    # The response status line has already gone out, so the transfer is cut
    # short instead of completing with a plausible-looking body.
    with pytest.raises((StreamAborted, service.CorruptSnapshot, RuntimeError)):
        client.get(url)


def test_slow_client_does_not_block_the_other_download(client, monkeypatch):
    manifest = publish_sized(client, 3000)
    url = manifest["packages"][0]["download_url"]

    from app.db import connect, database_path

    conn = connect(database_path())
    try:
        expected = "".join(service.iter_package_csv(conn, manifest["version"], 1))
    finally:
        conn.close()

    first_chunk = threading.Event()
    release = threading.Event()
    results = {}
    errors = []

    def slow():
        try:
            with client.stream("GET", url) as response:
                assert response.status_code == 200
                iterator = response.iter_bytes()
                results["head"] = next(iterator)
                first_chunk.set()
                release.wait(20)
                results["tail"] = b"".join(iterator)
        except Exception as exc:  # pragma: no cover - re-raised below
            errors.append(exc)

    def fast():
        try:
            results["fast"] = client.get(url).content
        except Exception as exc:  # pragma: no cover - re-raised below
            errors.append(exc)

    slow_worker = threading.Thread(target=slow)
    slow_worker.start()
    assert first_chunk.wait(10)
    fast_worker = threading.Thread(target=fast)
    fast_worker.start()
    fast_worker.join(30)
    assert not fast_worker.is_alive()
    assert not errors
    assert results["fast"].decode("utf-8") == expected
    release.set()
    slow_worker.join(30)
    assert not errors
    assert (results["head"] + results["tail"]).decode("utf-8") == expected


def test_publishing_new_version_leaves_running_download_intact(client, monkeypatch):
    manifest = publish_sized(client, 300)
    url = manifest["packages"][0]["download_url"]
    expected = client.get(url).content

    gate = threading.Event()
    started = threading.Event()
    original = service.iter_package_csv

    def slow(conn, version, package_no):
        for index, line in enumerate(original(conn, version, package_no)):
            yield line
            if index == 1:
                started.set()
                gate.wait(10)

    monkeypatch.setattr(service, "iter_package_csv", slow)
    result = {}
    worker = threading.Thread(target=lambda: result.setdefault("body", client.get(url).content))
    worker.start()
    assert started.wait(10)

    new = publish(
        client,
        "ticket_no,station\nW00000,S0\n",
        "ticket_no,part_code\nW00000,NEW\n",
        row_limit=10,
    )
    assert new["version"] != manifest["version"]
    gate.set()
    worker.join(20)
    assert result["body"] == expected
    # The new version is served from its own snapshot as usual.
    body = read_rows(client.get(new["packages"][0]["download_url"]).text)
    assert body[1] == ["W00000", "S0", "NEW"]


def test_different_packages_do_not_share_a_generation(client):
    manifest = publish_sized(client, 4, row_limit=2)
    assert len(manifest["packages"]) == 2
    bodies = [
        client.get(package["download_url"]).content
        for package in manifest["packages"]
    ]
    assert bodies[0] != bodies[1]
    assert spool_files(client) == []


def test_shutdown_removes_in_flight_spool(tmp_path):
    gate = threading.Event()
    started = threading.Event()

    def factory():
        yield "ticket_no,station,part_code\n"
        started.set()
        gate.wait(10)
        yield "W1,S,P1\n"

    manager = DownloadManager(tmp_path / "spool")
    subscription = manager.acquire("v1", 1, factory)
    assert started.wait(10)
    assert len(list(manager.spool_dir.iterdir())) == 1
    manager.shutdown()
    assert not list(manager.spool_dir.iterdir())
    with pytest.raises(DownloadFailed):
        manager.acquire("v1", 1, factory)
    subscription.close()


def test_manager_prunes_stale_process_spools_only(tmp_path, monkeypatch):
    from app import downloads

    monkeypatch.setenv("SUPPLY_SPOOL_DIR", str(tmp_path))
    stale = tmp_path / "supply-downloads-999999999"
    stale.mkdir()
    (stale / "package-old.csv").write_text("old")
    live = tmp_path / f"supply-downloads-{os.getpid()}"
    live.mkdir()
    (live / "package-live.csv").write_text("live")
    unrelated = tmp_path / "notes"
    unrelated.mkdir()

    manager = downloads.DownloadManager()
    try:
        assert manager.spool_dir == live
        assert not stale.exists()
        assert unrelated.exists()
        assert (live / "package-live.csv").exists()
    finally:
        manager.shutdown()
