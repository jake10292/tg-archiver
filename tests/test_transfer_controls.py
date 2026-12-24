"""Guard and cancellation tests using local files and simulated transports."""

import asyncio
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import httpx
import pytest

from app.archiver_core import DiskSpaceGuardTriggered
from app.job_control import JobCancelledError, JobPausedError
from app.providers import cli_runner
from app.providers.telegram import TelegramProvider
from app.telegram_fast_dl import FastTelegramDownloader, FastTelegramUploader
from tests.test_db_migration import _make_settings
from tests.test_fast_download import _FakeTelethonClient, _make_doc_msg
from tests.test_fast_upload import _FakeUploadTelethonClient








@pytest.mark.asyncio
@pytest.mark.parametrize("signal", [DiskSpaceGuardTriggered(14, 15), JobPausedError(), JobCancelledError()])
async def test_control_signal_mid_http_stream_aborts_remaining_urls(tmp_path, monkeypatch, signal):
    requests = []

    def handle(request):
        requests.append(request)
        return httpx.Response(200, content=b"X" * 131072)

    client = httpx.AsyncClient(transport=httpx.MockTransport(handle))
    monkeypatch.setattr(cli_runner.httpx, "AsyncClient", lambda **kw: client)
    check = AsyncMock(side_effect=[None, None, signal])
    urls = ["https://example.invalid/one.jpg", "https://example.invalid/two.jpg"]
    with pytest.raises(type(signal)) as exc:
        await cli_runner.download_direct_urls(
            urls=urls, dest_dir=tmp_path, headers={}, cookies={}, log_cb=AsyncMock(),
            check_control=check, delay_sec=0,
        )
    assert exc.value is signal
    assert len(requests) == 1 and client.is_closed
    assert not list(tmp_path.iterdir())


@pytest.mark.asyncio
async def test_cli_guard_terminates_and_reaps_started_process(tmp_path, monkeypatch):
    spawn = asyncio.create_subprocess_exec
    children = []

    async def capture(*args, **kwargs):
        proc = await spawn(*args, **kwargs)
        children.append(proc)
        return proc

    monkeypatch.setattr(asyncio, "create_subprocess_exec", capture)
    check = AsyncMock(side_effect=[None, DiskSpaceGuardTriggered(14, 15)])
    with pytest.raises(DiskSpaceGuardTriggered):
        await cli_runner.run_cli_downloader(
            [sys.executable, "-I", "-c", "import time; time.sleep(20)"],
            cwd=tmp_path, log_cb=AsyncMock(), check_control=check,
        )
    assert len(children) == 1 and children[0].returncode is not None


@pytest.mark.asyncio
async def test_disk_guard_does_not_start_standard_telegram_transfers(tmp_path: Path):
    async def guard():
        raise DiskSpaceGuardTriggered(14.9, 15)

    down_client = _FakeTelethonClient(payload=b"")
    up_client = _FakeUploadTelethonClient()
    downloader = FastTelegramDownloader(sender_factory=down_client.make_sender_factory())
    uploader = FastTelegramUploader(sender_factory=up_client.make_sender_factory())
    msg = _make_doc_msg(8, 6 * 1024**2)
    volume = tmp_path / "batch.7z.001"
    with volume.open("wb") as f:
        f.truncate(11 * 1024**2)
    try:
        assert downloader.is_eligible(down_client, msg)
        assert uploader.is_eligible(up_client, volume.stat().st_size)
        with pytest.raises(DiskSpaceGuardTriggered):
            await downloader.download_media(down_client, msg, tmp_path / "video", check_control=guard)
        with pytest.raises(DiskSpaceGuardTriggered):
            await uploader.upload_file(up_client, volume, check_control=guard)
        assert down_client.created_senders and up_client.created_senders
        assert not down_client.standard_downloads and not up_client.standard_uploads
        assert list(tmp_path.iterdir()) == [volume]
    finally:
        await downloader.close()
        await uploader.close()


@pytest.mark.asyncio
async def test_guard_drains_sibling_telegram_writers_before_return(tmp_path, monkeypatch):
    provider = TelegramProvider()
    ready, drained = asyncio.Event(), asyncio.Event()

    async def transfer(ctx, client, sem, channel_id, idx, *args, **kwargs):
        if idx == 1:
            await ready.wait()
            raise DiskSpaceGuardTriggered(14, 15)
        try:
            ready.set()
            await asyncio.Event().wait()
        finally:
            drained.set()

    monkeypatch.setattr(provider, "_download_single", transfer)
    item = dict(bundle=[_make_doc_msg(i, 1) for i in (1, 2)], is_comment=False,
                parent_id=None, parent_text="", checkpoint_id=2)
    with pytest.raises(DiskSpaceGuardTriggered):
        await asyncio.wait_for(provider._download_wave(
            SimpleNamespace(staging_dir=tmp_path, settings=_make_settings(tmp_path)), None, asyncio.Semaphore(2),
            -100123, [item], {}, {}, AsyncMock(),
        ), timeout=3)
    assert drained.is_set()
