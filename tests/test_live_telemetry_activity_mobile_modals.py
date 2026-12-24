"""Tests for OS live network traffic telemetry, RollingRateTracker, WinSCP file activity inspector, & mobile UI modals."""

from __future__ import annotations

import asyncio
import os
import socket
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest
import uvicorn
from fastapi.testclient import TestClient

from app.crypto import CryptoManager
from app.db import Database
from app.server import create_app
from app.telemetry import (
    JobFileActivityInspector,
    NetworkTrafficSampler,
    RollingRateTracker,
    detect_primary_interface_from_text,
    parse_proc_net_dev_text,
)
from tests.test_pass2_ui_studio_and_classic import _DummyTgManager, _make_settings


_SAMPLE_ROUTE = """\
Iface\tDestination\tGateway\tFlags\tRefCnt\tUse\tMetric\tMask\tMTU\tWindow\tIRTT
enp0s6\t00000000\t0100000A\t0003\t0\t0\t100\t00000000\t0\t0\t0
docker0\t000011AC\t00000000\t0001\t0\t0\t0\t0000FFFF\t0\t0\t0
br-5939\t000012AC\t00000000\t0001\t0\t0\t0\t0000FFFF\t0\t0\t0
"""


def _fmt_dev(iface_bytes: dict[str, tuple[int, int]]) -> str:
    lines = [
        "Inter-|   Receive                                                |  Transmit",
        " face |bytes    packets errs drop fifo frame compressed multicast|bytes    packets errs drop fifo colls carrier compressed",
    ]
    for name, (rx, tx) in iface_bytes.items():
        lines.append(f"{name:>6}: {rx} 100 0 0 0 0 0 0 {tx} 100 0 0 0 0 0 0")
    return "\n".join(lines)


def test_primary_interface_and_network_sampler_excludes_bridges() -> None:
    dev_counters = parse_proc_net_dev_text(
        _fmt_dev(
            {
                "lo": (5000, 5000),
                "enp0s6": (1000, 2000),
                "docker0": (999999, 999999),
                "br-5939": (888888, 888888),
                "veth2153": (777777, 777777),
            }
        )
    )
    iface, mode = detect_primary_interface_from_text(_SAMPLE_ROUTE, dev_ifaces=set(dev_counters))
    assert iface == "enp0s6"
    assert mode == "default_route"

    # Synthetic counter progression + bridge noise must not double-count enp0s6
    mono_t = [100.0]
    wall_t = [1700000100.0]
    dev_state = {
        "lo": (5000, 5000),
        "enp0s6": (0, 0),
        "br-5939": (0, 0),
        "veth2153": (0, 0),
    }
    route_state = [_SAMPLE_ROUTE]
    sampler = NetworkTrafficSampler(
        history_len=60,
        route_reader=lambda: route_state[0],
        dev_reader=lambda: _fmt_dev(dev_state),
        clock=lambda: mono_t[0],
        wall_clock=lambda: wall_t[0],
    )

    p0 = sampler.sample_once()
    assert p0["rx_mb_s"] == 0.0
    assert p0["tx_mb_s"] == 0.0
    assert p0["iface"] == "enp0s6"

    # Advance 1.0s: +10 MiB RX / +2.5 MiB TX on enp0s6, massive bogus noise on veth/br/lo
    mono_t[0] += 1.0
    wall_t[0] += 1.0
    dev_state["enp0s6"] = (10 * 1024 * 1024, int(2.5 * 1024 * 1024))
    dev_state["lo"] = (50 * 1024 * 1024, 50 * 1024 * 1024)
    dev_state["br-5939"] = (40 * 1024 * 1024, 40 * 1024 * 1024)
    dev_state["veth2153"] = (40 * 1024 * 1024, 40 * 1024 * 1024)

    p1 = sampler.sample_once()
    assert p1["rx_mb_s"] == pytest.approx(10.0, abs=0.01)
    assert p1["tx_mb_s"] == pytest.approx(2.5, abs=0.01)

    # Fallback when route is unavailable still excludes virtual interfaces
    route_state[0] = "Iface\tDestination\tGateway\tFlags\tRefCnt\tUse\tMetric\tMask\tMTU\tWindow\tIRTT\n"
    fb_iface, fb_mode = detect_primary_interface_from_text(route_state[0], dev_ifaces=set(dev_counters))
    assert fb_iface == "enp0s6"
    assert fb_mode == "fallback"

    # Ring buffer caps cleanly at 60 points and handles counter resets without negatives
    route_state[0] = _SAMPLE_ROUTE
    for i in range(70):
        mono_t[0] += 1.0
        wall_t[0] += 1.0
        if i == 10:
            # Kernel reset lower than previous
            dev_state["enp0s6"] = (1024, 1024)
        else:
            r, t = dev_state["enp0s6"]
            dev_state["enp0s6"] = (r + 1024 * 1024, t + 512 * 1024)
        pt = sampler.sample_once()
        assert pt["rx_mb_s"] >= 0.0
        assert pt["tx_mb_s"] >= 0.0

    snap = sampler.snapshot()
    assert len(snap["history"]) == 60


def test_rolling_rate_tracker_window_accuracy_and_decay() -> None:
    now = [50.0]
    tracker = RollingRateTracker(window_sec=4.0, clock=lambda: now[0])

    # Concurrent cumulative transfers + delta increments over 3s
    tracker.record_cumulative("tg:1", 2 * 1024 * 1024, phase="downloading", file_name="a.mp4")
    tracker.record_cumulative("tg:2", 2 * 1024 * 1024, phase="downloading", file_name="b.mp4")
    now[0] = 52.0
    tracker.record_cumulative("tg:1", 6 * 1024 * 1024, phase="downloading", file_name="a.mp4")
    tracker.record_cumulative("tg:2", 4 * 1024 * 1024, phase="downloading", file_name="b.mp4")
    # Retry resets tg:2 back to 1 MiB cleanly without negative rate drop
    now[0] = 53.0
    tracker.record_cumulative("tg:2", 1 * 1024 * 1024, phase="downloading", file_name="b.mp4")

    snap_active = tracker.snapshot(status="running")
    assert snap_active["live_mb_s"] > 3.0
    assert snap_active["stall_state"] == "active"
    assert snap_active["live_phase"] == "downloading"
    assert snap_active["last_activity_age_sec"] == 0

    # Quiet between 16..60s, FloodWait quiet, Stalled >60s, and byte rate decays to 0 after window
    now[0] = 57.5  # > 4.0s since last byte at 53.0, age is ~5s
    assert tracker.get_rate_mb_s() == 0.0

    now[0] = 75.0  # 22s idle -> quiet
    assert tracker.snapshot(status="running")["stall_state"] == "quiet"

    now[0] = 115.0  # 62s idle -> stalled
    assert tracker.snapshot(status="running")["stall_state"] == "stalled"

    # FloodWait triggers quiet (amber) cleanly
    tracker.touch_activity(phase="waiting_flood", file_name="backup.7z.001", expected_wait_sec=20.0)
    assert tracker.snapshot(status="running")["stall_state"] == "quiet"


def test_job_file_activity_inspector_sorting_growth_and_race_safety(tmp_path: Path) -> None:
    mono_t = [10.0]
    wall_t = [1700000010.0]
    inspector = JobFileActivityInspector(clock=lambda: mono_t[0], wall_clock=lambda: wall_t[0])

    stg = tmp_path / "temp_staging" / "job_7"
    arc = tmp_path / "temp_archives" / "job_7"
    (stg / "sub").mkdir(parents=True)
    arc.mkdir(parents=True)

    f_old = stg / "old.jpg"
    f_old.write_bytes(b"a" * 1024)
    os.utime(f_old, (wall_t[0] - 30, wall_t[0] - 30))

    f_vanish = stg / "sub" / "temp.part"
    f_vanish.write_bytes(b"b" * 2048)
    os.utime(f_vanish, (wall_t[0] - 5, wall_t[0] - 5))

    f_arc = arc / "backup_0007.7z.001"
    f_arc.write_bytes(b"x" * (2 * 1024 * 1024))
    os.utime(f_arc, (wall_t[0] - 1, wall_t[0] - 1))

    areas = [("staging", stg), ("archives", arc), ("missing", tmp_path / "does_not_exist")]
    scan1 = inspector.scan_job(7, areas, limit=20)
    assert scan1["total_files"] == 3
    assert scan1["total_bytes"] == 2 * 1024 * 1024 + 3072
    assert [f["rel_path"] for f in scan1["files"]] == [
        "backup_0007.7z.001",
        "sub/temp.part",
        "old.jpg",
    ]
    assert scan1["files"][0]["area"] == "archives"
    assert scan1["files"][0]["delta_mb_s"] == 0.0
    assert scan1["files"][0]["is_growing"] is False

    # Simulate concurrent vanish + 4 MiB growth over 1.0s
    f_vanish.unlink()
    mono_t[0] += 1.0
    wall_t[0] += 1.0
    f_arc.write_bytes(b"x" * (6 * 1024 * 1024))
    os.utime(f_arc, (wall_t[0], wall_t[0]))

    scan2 = inspector.scan_job(7, areas, limit=20)
    assert scan2["total_files"] == 2
    top = scan2["files"][0]
    assert top["rel_path"] == "backup_0007.7z.001"
    assert top["is_growing"] is True
    assert top["delta_mb_s"] == pytest.approx(4.0, abs=0.05)


def test_api_telemetry_activity_live_jobs_and_websocket(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
    db.init_schema()
    app = create_app(settings=settings, db=db, tg_manager=_DummyTgManager(), start_worker=False)

    job = db.create_job(site_key="telegram", destination="telegram", params={"channel_id": -100123})
    db.update_job(job["id"], status="running", progress={"stage": "downloading"})
    job_stg = settings.staging_dir / f"job_{job['id']}"
    job_stg.mkdir(parents=True, exist_ok=True)
    f_live = job_stg / "clip_01.mp4"
    f_live.write_bytes(b"0" * (2 * 1024 * 1024))

    worker = app.state.worker
    worker.report_job_transfer(
        job["id"],
        cumulative_key="tg:100",
        cumulative_bytes=4 * 1024 * 1024,
        phase="downloading",
        file_name="clip_01.mp4",
    )

    with TestClient(app) as client:
        r_tel = client.get("/api/system/telemetry")
        assert r_tel.status_code == 200
        tel_data = r_tel.json()
        assert "latest" in tel_data
        assert len(tel_data["history"]) >= 1

        r_jobs = client.get("/api/jobs")
        assert r_jobs.status_code == 200
        listed = r_jobs.json()["jobs"]
        assert listed[0]["live_phase"] == "downloading"
        assert listed[0]["live_file"] == "clip_01.mp4"
        assert listed[0]["live_mb_s"] > 0
        assert listed[0]["stall_state"] == "active"

        r_act1 = client.get(f"/api/jobs/{job['id']}/activity")
        assert r_act1.status_code == 200
        assert r_act1.json()["files"][0]["rel_path"] == "clip_01.mp4"

        assert client.get("/api/jobs/99999/activity").status_code == 404

        with client.websocket_connect("/ws/jobs") as ws:
            init_msg = ws.receive_json()
            assert init_msg["type"] == "init"
            assert "telemetry" in init_msg
            assert str(job["id"]) in init_msg["jobs_live"]
            telem_msg = ws.receive_json()
            assert telem_msg["type"] == "telemetry"
            assert "latest" in telem_msg
            assert str(job["id"]) in telem_msg["jobs_live"]


@contextmanager
def _run_ui_telemetry_server(tmp_path: Path):
    settings = _make_settings(tmp_path, gemini_api_key="test-key")
    db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
    db.init_schema()

    ch_id = -1001000000005
    db.upsert_telegram_channel(channel_id=ch_id, title="Live Test Channel", username="live_test_ch")
    with db.connect() as conn:
        b1 = db.get_or_create_batch(conn, 1, "backup_0001", source_site="mega")
        conn.execute(
            """
            INSERT INTO archive_sets(
                batch_id, source_site, source_channel_id, first_msg_id, last_msg_id,
                file_count, folder_name, caption, creator_name, all_tags, set_group_key,
                search_tokens, created_at
            ) VALUES (?, 'mega', 0, 1, 1, 8, 'uncat_set', 'river photography', '', '#mega', 'tg:u200', 'river photography mega', '2026-12-18T02:00:00Z')
            """,
            (b1,),
        )

    app = create_app(settings=settings, db=db, tg_manager=_DummyTgManager(), start_worker=False)

    # Seed running job + active file in staging
    rjob = db.create_job(site_key="telegram", destination="telegram", params={"channel_id": ch_id})
    db.update_job(rjob["id"], status="running", progress={"stage": "downloading", "percent": 35.0})
    stg_dir = settings.staging_dir / f"job_{rjob['id']}"
    stg_dir.mkdir(parents=True, exist_ok=True)
    live_file = stg_dir / "video_01.mp4"
    live_file.write_bytes(b"v" * (2 * 1024 * 1024))
    app.state.worker.report_job_transfer(
        rjob["id"],
        cumulative_key="tg:500",
        cumulative_bytes=8 * 1024 * 1024,
        phase="downloading",
        file_name="video_01.mp4",
    )

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()

    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error"))
    th = threading.Thread(target=server.run, daemon=True)
    th.start()
    try:
        deadline = time.monotonic() + 8.0
        while not server.started and time.monotonic() < deadline:
            time.sleep(0.05)
        assert server.started
        yield f"http://127.0.0.1:{port}", settings, app, rjob["id"], live_file
    finally:
        server.should_exit = True
        th.join(timeout=4.0)


def _assert_in_mobile_viewport(locator, width: int = 390, height: int = 844) -> None:
    assert locator.is_visible(), f"Element not visible: {locator}"
    box = locator.bounding_box()
    assert box is not None and box["width"] > 0 and box["height"] > 0, f"Invalid bounding box: {box}"
    assert box["x"] >= 0 and (box["x"] + box["width"]) <= width + 1, f"Horizontal clip: {box}"
    assert box["y"] >= 0 and (box["y"] + box["height"]) <= height + 1, f"Vertical clip: {box}"


def test_mobile_modals_and_live_traffic_files_playwright(tmp_path: Path) -> None:
    """Verify #aiOrganizerModal mobile viewport visibility and Live Traffic + WinSCP Files drawer across Studio & Classic."""
    from playwright.sync_api import sync_playwright

    with _run_ui_telemetry_server(tmp_path) as (base_url, cfg, app, job_id, live_file):
        with sync_playwright() as pw:
            browser = pw.chromium.launch(
                headless=True,
                executable_path=cfg.playwright_chromium_path or None,
                args=["--no-sandbox", "--disable-dev-shm-usage"],
            )
            try:
                ctx = browser.new_context(viewport={"width": 390, "height": 844})
                page = ctx.new_page()
                console_errors: list[str] = []
                page_errors: list[str] = []
                page.on("console", lambda m: console_errors.append(m.text) if m.type == "error" else None)
                page.on("pageerror", lambda err: page_errors.append(str(err)))

                page.goto(base_url, wait_until="networkidle")
                page.wait_for_selector(".set-card")

                # 1. Phone (390x844) Studio & Classic modal checks
                for layout in ("studio", "classic"):
                    page.click(f'#layoutModeSeg button[data-layout="{layout}"]')
                    page.click("#openAiOrganizerBtn")
                    page.wait_for_selector("#aiOrganizerModal")
                    page.wait_for_timeout(150)

                    _assert_in_mobile_viewport(page.locator("#aiOrgStartBtn"))
                    _assert_in_mobile_viewport(page.locator("#cancelAiOrganizerBtn"))
                    _assert_in_mobile_viewport(page.locator("#aiOrgCommitBtn"))
                    assert page.evaluate("() => document.documentElement.scrollWidth <= window.innerWidth")
                    page.click("#cancelAiOrganizerBtn")

                    # Check Channel Rules modal on 390x844 as well
                    if layout == "studio":
                        page.click("#mobileSidebarBtn")
                    page.click('#navTabsBar button[data-tab-id="provider:telegram"]')
                    page.wait_for_selector(".channel-picker-card")
                    page.locator(".channel-picker-card").first.get_by_role("button", name="✨ Analyze Rules").click()
                    page.wait_for_selector("#channelRulesModal")
                    _assert_in_mobile_viewport(page.locator("#saveChannelRulesBtn"))
                    _assert_in_mobile_viewport(page.locator("#cancelChannelRulesBtn"))
                    assert page.evaluate("() => document.documentElement.scrollWidth <= window.innerWidth")
                    page.click("#cancelChannelRulesBtn")

                    # Return to Archive tab cleanly before checking Directory Modal & switching layout
                    if layout == "studio":
                        page.click("#mobileSidebarBtn")
                    page.click('#navTabsBar button[data-tab-id="archive"]')
                    page.wait_for_selector("#openAiOrganizerBtn")

                    # Check Directory Modal on 390x844
                    page.click("#tagsDirectoryBtn")
                    page.wait_for_selector('#directoryKindSeg button[data-kind="aliases"]')
                    page.click('#directoryKindSeg button[data-kind="aliases"]')
                    _assert_in_mobile_viewport(page.locator("#closeDirectoryModalBtn"))
                    _assert_in_mobile_viewport(page.locator("#addAliasBtn"))
                    assert page.evaluate("() => document.documentElement.scrollWidth <= window.innerWidth")
                    page.click("#closeDirectoryModalBtn")

                # 2. Switch to Live Job Queue across 390x844 Phone and 1440x900 Desktop
                page.click('#layoutModeSeg button[data-layout="studio"]')
                page.click("#mobileSidebarBtn")
                page.click('#navTabsBar button[data-tab-id="jobs"]')
                page.wait_for_selector("#liveTrafficCard")
                # An idle interface has horizontal (zero-height) paths. Check
                # the visible chart and both lines independently of host traffic.
                page.wait_for_selector("#trafficSparklineSvg")
                page.wait_for_function(
                    """() => document.querySelectorAll('#trafficSparklineSvg path[stroke]').length === 2"""
                )
                assert page.evaluate("() => document.documentElement.scrollWidth <= window.innerWidth")

                # Verify Live Heartbeat & WinSCP File Inspector drawer
                page.wait_for_selector(".job-live-heartbeat")
                assert "Downloading" in page.locator(".job-live-heartbeat").first.inner_text()
                assert "video_01.mp4" in page.locator(".job-live-heartbeat").first.inner_text()

                page.click(".job-files-toggle")
                page.wait_for_selector(".job-file-row")
                assert "video_01.mp4" in page.locator(".job-files-drawer").first.inner_text()

                # Wait > 0.1s so dt guard computes real +delta_mb_s, grow file, and verify drawer stays open
                page.wait_for_timeout(180)
                live_file.write_bytes(b"v" * (6 * 1024 * 1024))
                app.state.worker.report_job_transfer(
                    job_id,
                    cumulative_key="tg:500",
                    cumulative_bytes=12 * 1024 * 1024,
                    phase="downloading",
                    file_name="video_01.mp4",
                )
                page.evaluate(f"() => fetchJobActivity({job_id})")
                page.wait_for_selector(".job-file-delta:not(.is-static)")
                drawer_loc = page.locator(".job-files-drawer").first
                assert drawer_loc.is_visible()
                assert "MB/s" in drawer_loc.inner_text()
                assert page.evaluate("() => document.documentElement.scrollWidth <= window.innerWidth")

                # Wait for next WebSocket telemetry frame & verify drawer remains expanded and live ticker updates
                page.wait_for_timeout(1200)
                assert drawer_loc.is_visible()
                assert "Last activity" in page.locator(".job-live-heartbeat").first.inner_text()

                # Desktop check (Studio & Classic)
                page.set_viewport_size({"width": 1440, "height": 900})
                for layout in ("studio", "classic"):
                    page.click(f'#layoutModeSeg button[data-layout="{layout}"]')
                    assert page.locator("#liveTrafficCard").is_visible()
                    assert page.locator(".job-files-drawer").first.is_visible()
                    assert page.evaluate("() => document.documentElement.scrollWidth <= window.innerWidth")

                # Verify EMA smoothing, Catmull-Rom curves ('C'), real observed Peak, & 3-tick idle snap to 0.00
                smooth_check = page.evaluate(
                    """() => {
                        state.telemetry = {
                            iface: 'enp0s6',
                            latest: { rx_mb_s: 0.1, tx_mb_s: 0, timestamp: 10 },
                            history: [
                                { rx_mb_s: 12.0, tx_mb_s: 0, timestamp: 1 },
                                { rx_mb_s: 0.2, tx_mb_s: 0, timestamp: 2 },
                                { rx_mb_s: 14.0, tx_mb_s: 0, timestamp: 3 },
                                { rx_mb_s: 0.1, tx_mb_s: 0, timestamp: 4 },
                            ],
                        };
                        renderTrafficSparkline();
                        const burstRx = Number(els.trafficRxVal.textContent);
                        const burstPeak = els.trafficScaleMax.textContent;
                        const burstHasCurve = els.trafficSparklineSvg.innerHTML.includes(' C');
                        const burstHasGrad = els.trafficSparklineSvg.innerHTML.includes('url(#trafficRxGrad)');
                        const burstHeight = els.trafficSparklineSvg.querySelector("path[stroke]").getBBox().height;

                        // 3 consecutive idle ticks snap cleanly to 0.00 MB/s
                        state.telemetry.history.push(
                            { rx_mb_s: 0.0, tx_mb_s: 0, timestamp: 5 },
                            { rx_mb_s: 0.0, tx_mb_s: 0, timestamp: 6 },
                            { rx_mb_s: 0.0, tx_mb_s: 0, timestamp: 7 },
                        );
                        renderTrafficSparkline();
                        return {
                            burstRx,
                            burstPeak,
                            burstHasCurve,
                            burstHasGrad,
                            burstHeight,
                            idleRx: els.trafficRxVal.textContent,
                            idleStatus: els.trafficStatusText.textContent,
                        };
                    }"""
                )
                assert 0.5 < smooth_check["burstRx"] < 14.0, smooth_check
                assert smooth_check["burstPeak"] == "Peak 14.0 MB/s", smooth_check
                assert smooth_check["burstHasCurve"] is True, smooth_check
                assert smooth_check["burstHasGrad"] is True, smooth_check
                assert smooth_check["burstHeight"] > 0, smooth_check
                assert smooth_check["idleRx"] == "0.00", smooth_check
                assert smooth_check["idleStatus"] == "Idle", smooth_check

                assert console_errors == [], f"Console errors seen: {console_errors}"
                assert page_errors == [], f"Uncaught page errors seen: {page_errors}"
                ctx.close()
            finally:
                browser.close()
