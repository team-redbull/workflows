"""The headless browser that runs Cisco's HTML5 KVM page — the Chrome DevTools protocol, async.

Why a real browser: the C220 M5's UEFI offers `UEFI: Cisco vKVM-Mapped vDVD`
as a boot option only when Cisco's own JavaScript media worker owns the
virtual-media session (the ucs-iso-boot tool proved a byte-identical client
of the protocol maps the ISO for a running OS, but not for the firmware). So
the vendor page does the activation, the mapping and the streaming; this
module only drives it — connect, open a tab, navigate, evaluate the page's
own functions, hand the ISO to its file input, accept its confirm() dialogs,
and count the ISO bytes it sends.

Ported from that tool's kvm_browser.py (a websocket thread and blocking waits)
to asyncio: one reader task routes command answers and events, every wait is
`await asyncio.sleep`. Two changes on purpose:

  * EACH SESSION GETS ITS OWN BROWSER CONTEXT AND WINDOW. Chromium throttles a
    BACKGROUND tab's timers and workers, and the CIMC gives up on a media
    worker that answers late (the tool brought its one tab to front for this).
    A window per session keeps every session's tab in front; the sidecar also
    runs with the background-throttling switches off. The context is disposed
    when this connection closes, so a worker that dies takes its tab — and
    the KVM session — with it.
  * The ISO bytes are counted from BINARY frames only (opcode 2).

THE LAUNCH URL CARRIES KVM TOKENS: it is never logged nor put in an error, and
`secrets` are scrubbed from any page console line that reaches an error.
Plain parameters, no settings, no Temporal (CLAUDE.md §1).
"""

from __future__ import annotations

import asyncio
import base64
import itertools
import json
import re
import time
from collections.abc import Callable
from typing import Any

import httpx
from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import WebSocketException

from activities.upi_server.ucs_kvm.boot_watch import ReadTelemetry
from shared.exceptions import KvmBrowserError

PAGE_TIMEOUT = 60.0
_CONSOLE_KEEP = 50
_BINARY_FRAME = 2
# The launch URL's token parameters, as the page may echo them: caught by name too,
# because a token is percent-encoded there.
_TOKEN_PARAMETER = re.compile(r"((?:kvm|vm|sol|centrale)Password=)[^&\s\"']*", re.IGNORECASE)


class KvmBrowser:
    """One CDP connection, one browser context, one tab running the KVM page."""

    def __init__(self, cdp_url: str, *, secrets: list[str] | None = None,
                 clock: Callable[[], float] = time.monotonic, page_timeout: float = PAGE_TIMEOUT,
                 on_wait: Callable[[], None] = lambda: None) -> None:
        """`on_wait` runs on every turn of a wait for the page (the caller heartbeats)."""
        self._cdp_url = cdp_url.rstrip("/")
        self._on_wait = on_wait
        self._secrets = [s for s in (secrets or []) if s]
        self._clock = clock
        self._page_timeout = page_timeout
        self._ws: ClientConnection | None = None
        self._reader: asyncio.Task[None] | None = None
        self._ids = itertools.count(1)
        self._pending: dict[int, asyncio.Future[dict[str, Any]]] = {}
        self._context_id: str | None = None
        self._target_id: str | None = None
        self._session_id: str | None = None
        self._console: list[str] = []
        self.telemetry = ReadTelemetry()

    # --- connection ------------------------------------------------------------

    async def __aenter__(self) -> KvmBrowser:
        await self.open()
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()

    async def open(self) -> None:
        try:
            async with httpx.AsyncClient(timeout=httpx.Timeout(10.0)) as client:
                info = (await client.get(f"{self._cdp_url}/json/version")).json()
            endpoint = str(info["webSocketDebuggerUrl"])
            self._ws = await connect(endpoint, max_size=256 * 1024 * 1024, open_timeout=15)
        except (httpx.HTTPError, ValueError, KeyError, OSError, WebSocketException) as exc:
            raise KvmBrowserError(
                f"the browser's debugging endpoint {self._cdp_url} cannot be reached: {type(exc).__name__}"
            ) from None
        self._reader = asyncio.create_task(self._read_loop())
        # Disposed with this connection: a dead worker takes its KVM session along.
        context = await self.cmd("Target.createBrowserContext", {"disposeOnDetach": True})
        self._context_id = context["browserContextId"]
        target = await self.cmd(
            "Target.createTarget",
            {"url": "about:blank", "browserContextId": self._context_id, "newWindow": True},
        )
        self._target_id = target["targetId"]
        await self.cmd("Target.activateTarget", {"targetId": self._target_id})
        attached = await self.cmd("Target.attachToTarget", {"targetId": self._target_id, "flatten": True})
        self._session_id = attached["sessionId"]
        for domain in ("Page", "Runtime", "DOM", "Network"):
            await self.cmd(f"{domain}.enable", session=True)
        # The KVM's media worker owns the vMedia websocket: attach to the page's
        # workers too, so their frames are reported.
        await self.cmd(
            "Target.setAutoAttach", {"autoAttach": True, "waitForDebuggerOnStart": False, "flatten": True},
            session=True,
        )

    async def close(self) -> None:
        if self._ws is None:
            return
        for method, params in (
            ("Target.closeTarget", {"targetId": self._target_id}),
            ("Target.disposeBrowserContext", {"browserContextId": self._context_id}),
        ):
            if params and next(iter(params.values())):
                try:
                    await self.cmd(method, params, timeout=10)
                except KvmBrowserError:
                    pass  # the context goes with the connection anyway
        ws, self._ws = self._ws, None
        try:
            await ws.close()
        except (OSError, WebSocketException):
            pass
        if self._reader is not None:
            self._reader.cancel()

    @property
    def alive(self) -> bool:
        return self._ws is not None and self._reader is not None and not self._reader.done()

    # --- the protocol ------------------------------------------------------------

    async def _read_loop(self) -> None:
        assert self._ws is not None
        try:
            async for raw in self._ws:
                try:
                    message = json.loads(raw)
                except ValueError:
                    continue
                answer = self._pending.get(message.get("id")) if message.get("id") is not None else None
                if answer is not None:
                    if not answer.done():
                        answer.set_result(message)
                else:
                    await self._on_event(message)
        except (OSError, WebSocketException):
            pass
        finally:
            for answer in self._pending.values():
                if not answer.done():
                    answer.set_exception(KvmBrowserError("the browser's debugging connection closed"))

    async def _send(self, method: str, params: dict[str, Any] | None = None, session_id: str | None = None) -> int:
        if self._ws is None:
            raise KvmBrowserError("the browser's debugging connection is not open")
        message_id = next(self._ids)
        payload: dict[str, Any] = {"id": message_id, "method": method, "params": params or {}}
        if session_id:
            payload["sessionId"] = session_id
        try:
            await self._ws.send(json.dumps(payload))
        except (OSError, WebSocketException):
            raise KvmBrowserError(f"the browser's debugging connection closed while sending {method}") from None
        return message_id

    async def _on_event(self, message: dict[str, Any]) -> None:
        method = message.get("method")
        params = message.get("params") or {}
        if method == "Target.attachedToTarget":
            session = params.get("sessionId")
            if session:
                await self._send("Network.enable", session_id=session)  # answered, never awaited
        elif method == "Network.webSocketFrameSent":
            frame = params.get("response") or {}
            if frame.get("opcode") == _BINARY_FRAME:
                try:
                    self.telemetry.note_frame(base64.b64decode(frame.get("payloadData") or ""), self._clock())
                except ValueError:
                    pass
        elif method == "Runtime.consoleAPICalled":
            text = " ".join(str(arg.get("value", "")) for arg in params.get("args") or [])
            # Scrubbed BEFORE it is cut: a token across the cut would leave its first half.
            self._console.append(self._scrub(f"{params.get('type', '')}: {text}")[:300])
            del self._console[:-_CONSOLE_KEEP]
        elif method == "Page.javascriptDialogOpening":
            # The vMedia preemption confirm(): accept it, as a person clicking OK.
            await self._send("Page.handleJavaScriptDialog", {"accept": True},
                             session_id=message.get("sessionId") or self._session_id)

    async def cmd(self, method: str, params: dict[str, Any] | None = None, *, session: bool = False,
                  timeout: float | None = None) -> dict[str, Any]:
        """One command and its answer."""
        loop = asyncio.get_running_loop()
        answer: asyncio.Future[dict[str, Any]] = loop.create_future()
        message_id = next(self._ids)
        self._pending[message_id] = answer
        try:
            if self._ws is None:
                raise KvmBrowserError("the browser's debugging connection is not open")
            payload: dict[str, Any] = {"id": message_id, "method": method, "params": params or {}}
            if session and self._session_id:
                payload["sessionId"] = self._session_id
            try:
                await self._ws.send(json.dumps(payload))
            except (OSError, WebSocketException):
                raise KvmBrowserError(f"the browser's debugging connection closed before {method}") from None
            try:
                message = await asyncio.wait_for(answer, timeout or self._page_timeout)
            except TimeoutError:
                raise KvmBrowserError(f"the browser did not answer {method} in time") from None
        finally:
            self._pending.pop(message_id, None)
        if "error" in message:
            raise KvmBrowserError(f"the browser refused {method}: {self._scrub(str(message['error']))[:300]}")
        return message.get("result") or {}

    def _scrub(self, text: str) -> str:
        for secret in self._secrets:
            text = text.replace(secret, "***")
        return _TOKEN_PARAMETER.sub(r"\1***", text)

    def console_tail(self, lines: int = 8) -> list[str]:
        return self._console[-lines:]

    # --- page actions ---------------------------------------------------------------

    async def navigate(self, url: str) -> None:
        """Open `url` in the tab. The URL is never echoed: it carries the tokens."""
        result = await self.cmd("Page.navigate", {"url": url}, session=True)
        if result.get("errorText"):
            raise KvmBrowserError(f"the KVM page did not load: {result['errorText']}")

    async def evaluate(self, expression: str) -> Any:
        """Run page JavaScript; its JSON value. A throw is a KvmBrowserError."""
        result = await self.cmd(
            "Runtime.evaluate", {"expression": expression, "awaitPromise": False, "returnByValue": True},
            session=True,
        )
        if result.get("exceptionDetails"):
            details = result["exceptionDetails"]
            text = f"{details.get('text')} {(details.get('exception') or {}).get('description', '')}"
            raise KvmBrowserError(f"the KVM page's JavaScript threw: {self._scrub(text)[:300]}")
        return (result.get("result") or {}).get("value")

    async def set_file_input(self, selector: str, file_path: str) -> None:
        """Hand a file to an <input type=file>; the path is the BROWSER's."""
        document = await self.cmd("DOM.getDocument", session=True)
        node = await self.cmd(
            "DOM.querySelector", {"nodeId": document["root"]["nodeId"], "selector": selector}, session=True
        )
        if not node.get("nodeId"):
            raise KvmBrowserError(f"the KVM page has no {selector} input")
        await self.cmd("DOM.setFileInputFiles", {"files": [file_path], "nodeId": node["nodeId"]}, session=True)

    async def _until(self, check: Callable[[], Any], timeout: float, interval: float, failure: str) -> Any:
        deadline = self._clock() + timeout
        last = None
        while self._clock() < deadline:
            self._on_wait()
            try:
                last = await check()
            except KvmBrowserError:
                last = None  # a navigation race throws; ask again
            if last:
                return last
            await asyncio.sleep(interval)
        raise KvmBrowserError(f"{failure}; the page's console: {self.console_tail()}")

    async def wait_ready(self, timeout: float = 45.0) -> None:
        """The viewer's globals are loaded."""
        await self._until(
            lambda: self.evaluate("typeof htmlViewer !== 'undefined' && !!window.lncm"),
            timeout, 1.0, "the KVM page never finished loading (no htmlViewer)",
        )

    async def wait_primary_login(self, timeout: float = 45.0) -> None:
        """The video session logged in — activating virtual media earlier loses its token request."""
        async def logged_in() -> bool:
            return any("Login success" in line for line in self._console)

        await self._until(logged_in, timeout, 0.5, "the KVM's primary session never logged in")

    async def activate_vmedia(self, timeout: float = 60.0) -> None:
        """The page's 'Activate Virtual Media' (its confirm() is accepted by the event handler)."""
        await self.evaluate("activateVMedia()")
        await self._until(
            lambda: self.evaluate("typeof bLaunchVMedia !== 'undefined' && bLaunchVMedia === true"),
            timeout, 1.0, "virtual media did not activate (bLaunchVMedia never true)",
        )

    async def map_cd(self, iso_path: str, timeout: float = 60.0) -> None:
        """Map the ISO on the CD/DVD slot (index 0) through the page's own dialog code."""
        # getComboIndex() reads currentVmediaOptionIndex, which only the
        # interactive dialog sets: set it to the CD/DVD slot.
        await self.evaluate("currentVmediaOptionIndex = 0")
        await self._until(
            lambda: self.evaluate("typeof mediaDriveList !== 'undefined' && mediaDriveList && mediaDriveList.length > 0"),
            timeout, 0.5, "the KVM page never received its virtual drive list",
        )
        await self.set_file_input("#fileDisk", iso_path)
        await self._until(
            lambda: self.evaluate("typeof fileBlobArray !== 'undefined' && !!fileBlobArray[0]"),
            10.0, 0.5, "the page never took the ISO from its file input",
        )
        await self.evaluate("MapDiskAction()")
        await self._until(
            lambda: self.evaluate("typeof mediaDriveList !== 'undefined' && !!mediaDriveList[0] && mediaDriveList[0].isMapped === true"),
            timeout, 1.0, "the CD/DVD did not map (mediaDriveList[0].isMapped never true)",
        )

    async def unmap_cd(self) -> None:
        """Unmap and deactivate virtual media through the page; a torn-down page is fine."""
        for expression in (
            "if (typeof UnMapDiskAction === 'function') UnMapDiskAction()",
            "if (typeof CleanupCloseVMedia === 'function') CleanupCloseVMedia()",
        ):
            try:
                await self.evaluate(expression)
            except KvmBrowserError:
                return
            await asyncio.sleep(1.0)

    async def page_alive(self) -> bool:
        if not self.alive:
            return False
        try:
            return bool(await asyncio.wait_for(self.evaluate("true"), 15))
        except (KvmBrowserError, TimeoutError):
            return False
