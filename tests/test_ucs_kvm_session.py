"""The KVM driver and one whole session, against a fake Chromium and a fake UCS Manager.

`FakeChromium` is a real websocket server speaking the DevTools protocol, and
behind it a fake of Cisco's kvm.html: its globals answer `Runtime.evaluate`,
`activateVMedia()` opens a confirm() that only an accepted dialog completes,
the page's media worker attaches as a second target, and `MapDiskAction()`
makes that worker "send" AVMP read frames — what a CIMC reading the ISO
looks like from the DevTools side. The UCS Manager is test_ucs_kvm_ucsm's
fake over respx. Nothing here proves Cisco's page behaves like this one; the
lab does. What it proves is the driver's protocol handling and the session's
life cycle: map, power cycle, hold, the eject, the teardown.
"""

from __future__ import annotations

import asyncio
import base64
import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx
import pytest
import respx
from websockets.asyncio.server import serve

from activities.upi_server.ucs_kvm import kvm_session
from activities.upi_server.ucs_kvm.boot_watch import BootWatchRules
from activities.upi_server.ucs_kvm.kvm_browser import KvmBrowser
from shared.exceptions import IsoNotReadError, KvmBrowserError, KvmSessionLostError
from shared.models.upi_lifecycle import UcsKvmTarget
from tests.test_ucs_kvm_ucsm import RACK, FakeUcsm

CDP = "http://127.0.0.1:9222"
UCSM = "10.0.0.10"
TARGET = UcsKvmTarget(service_profile="ocp-c220-five-07", sp_dn="org-root/ls-ocp-c220-five-07", server_dn=RACK,
                      ucsm_host=UCSM, kvm_ip="10.9.0.77", serial="WZP2345ABCD")
RULES = BootWatchRules(post_window_seconds=900, min_bytes=100, idle_seconds=720, fullstream_quiet_seconds=300)


def _avmp(payload: int) -> bytes:
    return b"AVMP" + b"\x00" * 4 + (0x0300).to_bytes(2, "big") + b"\x00" * 10 + b"x" * payload


@dataclass
class FakeChromium:
    reads: list[int] = field(default_factory=lambda: [65536, 65536])
    navigate_error: str | None = None
    launched: bool = False
    mapped: bool = False
    unmapped: bool = False
    file_given: str | None = None
    dialogs_open: int = 0
    worker_network_enabled: bool = False
    closed: list[str] = field(default_factory=list)
    url_opened: str | None = None

    async def serve(self, ws) -> None:
        async for raw in ws:
            message = json.loads(raw)
            result, events = self._answer(message["method"], message.get("params") or {}, message.get("sessionId"))
            if message.get("id") is not None:
                await ws.send(json.dumps({"id": message["id"], **result}))
            for event in events:
                await ws.send(json.dumps(event))

    def _answer(self, method: str, params: dict[str, Any], session: str | None) -> tuple[dict, list[dict]]:
        ok: dict = {"result": {}}
        if method == "Target.createBrowserContext":
            return {"result": {"browserContextId": "CTX"}}, []
        if method == "Target.createTarget":
            assert params["browserContextId"] == "CTX" and params["newWindow"] is True
            return {"result": {"targetId": "T1"}}, []
        if method == "Target.attachToTarget":
            return {"result": {"sessionId": "PAGE"}}, []
        if method == "Target.setAutoAttach":
            return ok, [{"method": "Target.attachedToTarget", "params": {"sessionId": "WORKER"}}]
        if method == "Network.enable" and session == "WORKER":
            self.worker_network_enabled = True
        if method == "Page.navigate":
            self.url_opened = params["url"]
            if self.navigate_error:
                return {"result": {"frameId": "F", "errorText": self.navigate_error}}, []
            login = {"method": "Runtime.consoleAPICalled", "sessionId": "PAGE",
                     "params": {"type": "log", "args": [{"value": "Login success with tok0"}]}}
            return {"result": {"frameId": "F"}}, [login]
        if method == "Page.handleJavaScriptDialog":
            assert params == {"accept": True} and self.dialogs_open
            self.dialogs_open -= 1
            self.launched = True
        if method == "DOM.getDocument":
            return {"result": {"root": {"nodeId": 1}}}, []
        if method == "DOM.querySelector":
            return {"result": {"nodeId": 5 if params["selector"] == "#fileDisk" else 0}}, []
        if method == "DOM.setFileInputFiles":
            self.file_given = params["files"][0]
        if method in ("Target.closeTarget", "Target.disposeBrowserContext"):
            self.closed.append(method)
        if method == "Runtime.evaluate":
            return self._evaluate(params["expression"])
        return ok, []

    def _evaluate(self, expression: str) -> tuple[dict, list[dict]]:
        events: list[dict] = []
        value: Any = None
        if "htmlViewer" in expression:
            value = True
        elif expression == "activateVMedia()":
            self.dialogs_open += 1
            events.append({"method": "Page.javascriptDialogOpening", "sessionId": "PAGE",
                           "params": {"type": "confirm", "message": "Preempt the session?"}})
        elif "bLaunchVMedia" in expression:
            value = self.launched
        elif "mediaDriveList.length" in expression:
            value = self.launched
        elif "fileBlobArray" in expression:
            value = self.file_given is not None
        elif expression == "MapDiskAction()":
            self.mapped = self.file_given is not None
            for size in self.reads:
                events.append({"method": "Network.webSocketFrameSent", "sessionId": "WORKER", "params": {
                    "response": {"opcode": 2, "payloadData": base64.b64encode(_avmp(size)).decode()}}})
            events.append({"method": "Network.webSocketFrameSent", "sessionId": "WORKER",
                           "params": {"response": {"opcode": 1, "payloadData": "AVMP-looking text"}}})
        elif "isMapped" in expression:
            value = self.mapped
        elif "UnMapDiskAction" in expression:
            self.unmapped = True
        elif "currentVmediaOptionIndex" in expression or "CleanupCloseVMedia" in expression:
            value = 0
        elif expression == "true":
            value = True
        else:
            return {"result": {"result": {}, "exceptionDetails": {"text": f"unknown {expression}"}}}, []
        return {"result": {"result": {"type": "object", "value": value}}}, events


@pytest.fixture
async def chromium():
    fake = FakeChromium()
    async with serve(fake.serve, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        with respx.mock(assert_all_called=False) as router:
            router.get(f"{CDP}/json/version").mock(
                return_value=httpx.Response(200, json={"webSocketDebuggerUrl": f"ws://127.0.0.1:{port}/devtools/x"})
            )
            yield fake, router


@pytest.fixture
async def ucsm(chromium):
    fake = FakeUcsm(power="on")
    _, router = chromium
    original = fake.handle

    def comes_back_on(request: httpx.Request) -> httpx.Response:
        answer = original(request)
        if b"configResolveDn" in request.content and fake.power == "off":
            fake.power = "on"  # the next read sees it on again
        return answer

    router.post(f"https://{UCSM}/nuova").mock(side_effect=comes_back_on)
    return fake


def _endpoints() -> kvm_session.KvmEndpoints:
    return kvm_session.KvmEndpoints(cdp_url=CDP, fi_web_host="", kvm_port=2068, ucsm_username="u",
                                    ucsm_password="p")


async def _session(iso: Path, beats: list[dict], *, hold: int = 0, previous: dict | None = None,
                   rules: BootWatchRules = RULES, cancel_is_eject: bool = True, auto_eject: bool = False):
    return await kvm_session.boot_and_hold(
        target=TARGET, iso_path=str(iso), iso_size=10_000_000, hold_seconds=hold, auto_eject=auto_eject,
        endpoints=_endpoints(), rules=rules, heartbeat=beats.append, previous=previous, log=lambda _: None,
        cancel_is_eject=lambda: cancel_is_eject,
    )


@pytest.fixture
def iso(tmp_path: Path) -> Path:
    path = tmp_path / "k1.uefi.iso"
    path.write_bytes(b"iso")
    return path


async def test_a_session_maps_cycles_counts_and_tears_down(chromium, ucsm, iso):
    fake, _ = chromium
    beats: list[dict] = []
    outcome = await _session(iso, beats)

    assert outcome.ended == "expired" and outcome.bytes_read == 2 * 65536 and outcome.read_frames == 2
    assert fake.file_given == str(iso) and fake.mapped and fake.worker_network_enabled
    assert fake.dialogs_open == 0 and fake.launched  # the confirm() was accepted
    assert ucsm.power_writes == ["hard-reset-immediate"]
    assert {"stage": "power-cycling", "power_cycled": True} in beats
    assert fake.unmapped and fake.closed == ["Target.closeTarget", "Target.disposeBrowserContext"]
    assert "kvmDn=sys/rack-unit-7" in fake.url_opened and f"https://{UCSM}/app/ucsm/kvm.html" in fake.url_opened


async def test_the_eject_cancel_returns_the_outcome_after_tearing_down(chromium, ucsm, iso, monkeypatch):
    monkeypatch.setattr(kvm_session, "WATCH_INTERVAL", 0.01)
    fake, _ = chromium
    beats: list[dict] = []
    task = asyncio.create_task(_session(iso, beats, hold=3600))
    while not any(beat.get("stage") == "holding" for beat in beats):
        await asyncio.sleep(0.01)
    task.cancel()
    outcome = await asyncio.wait_for(task, 10)
    assert outcome.ended == "ejected" and outcome.bytes_read == 2 * 65536
    assert fake.unmapped and "Target.disposeBrowserContext" in fake.closed


async def test_a_worker_shutdown_is_not_an_eject(chromium, ucsm, iso, monkeypatch):
    monkeypatch.setattr(kvm_session, "WATCH_INTERVAL", 0.01)
    fake, _ = chromium
    beats: list[dict] = []
    task = asyncio.create_task(_session(iso, beats, hold=3600, cancel_is_eject=False))
    while not any(beat.get("stage") == "holding" for beat in beats):
        await asyncio.sleep(0.01)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, 10)
    assert fake.unmapped  # the tab goes either way


async def test_a_retry_after_the_power_cycle_maps_nothing(chromium, ucsm, iso):
    fake, _ = chromium
    with pytest.raises(KvmSessionLostError, match="run add-server-to-upi again"):
        await _session(iso, [], previous={"stage": "holding", "power_cycled": True, "bytes_read": 9})
    assert fake.url_opened is None and ucsm.methods == []


async def test_nothing_read_in_the_post_window_fails_and_unmaps(chromium, ucsm, iso, monkeypatch):
    monkeypatch.setattr(kvm_session, "WATCH_INTERVAL", 0.01)
    fake, _ = chromium
    fake.reads = []
    rules = BootWatchRules(post_window_seconds=0, min_bytes=100, idle_seconds=720, fullstream_quiet_seconds=300)
    with pytest.raises(IsoNotReadError, match="boot order"):
        await _session(iso, [], hold=3600, rules=rules)
    assert fake.unmapped


async def test_auto_eject_ends_the_session_once_the_server_stopped_reading(chromium, ucsm, iso, monkeypatch):
    monkeypatch.setattr(kvm_session, "WATCH_INTERVAL", 0.01)
    rules = BootWatchRules(post_window_seconds=900, min_bytes=100, idle_seconds=0, fullstream_quiet_seconds=0)
    outcome = await _session(iso, [], hold=3600, rules=rules, auto_eject=True)
    assert outcome.ended == "read" and outcome.boot_state == "complete"


async def test_a_page_that_does_not_load_names_no_token(chromium):
    fake, _ = chromium
    fake.navigate_error = "net::ERR_CONNECTION_REFUSED"
    browser = KvmBrowser(CDP, secrets=["tok0"])
    await browser.open()
    try:
        with pytest.raises(KvmBrowserError) as info:
            await browser.navigate("https://fi/app/ucsm/kvm.html?kvmPassword=tok0")
    finally:
        await browser.close()
    assert "tok0" not in str(info.value) and "ERR_CONNECTION_REFUSED" in str(info.value)


async def test_console_lines_in_errors_are_scrubbed_of_tokens(chromium):
    browser = KvmBrowser(CDP, secrets=["tok0"])
    await browser.open()
    try:
        await browser.navigate("https://fi/app/ucsm/kvm.html")
        await browser.wait_primary_login()
        assert browser.console_tail() == ["log: Login success with ***"]
    finally:
        await browser.close()


async def test_an_unreachable_browser_is_a_retryable_error():
    with respx.mock:
        respx.get(f"{CDP}/json/version").mock(side_effect=httpx.ConnectError("refused"))
        with pytest.raises(KvmBrowserError, match="cannot be reached"):
            await KvmBrowser(CDP).open()
