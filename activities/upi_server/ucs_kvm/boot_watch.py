"""What the ISO bytes the server read say about its boot — pure, no I/O, no clock of its own.

The KVM page's media worker answers the CIMC's read requests over its
websocket; each answer is an AVMP `VDISK_READ_DATA` frame the browser SENDS,
and the DevTools protocol reports every frame sent. Counting their payload is
counting the ISO bytes the server actually read — with nothing in the data
path (the tool this is ported from found that a proxy in the path stops the
CIMC asking for blocks about 4 MiB into a boot).

From that count and its timing the watch reads the boot:

  waiting    nothing read yet (POST of a large-memory C-series takes minutes);
  no-read    nothing read within the POST window, or only a firmware's probe
             of the disc and quiet since: the boot order skipped the vDVD —
             the session ends and the run fails IsoNotReadError;
  streaming  the server is reading;
  complete   it stopped: the whole ISO read and quiet for a while, or enough
             read and quiet for longer — the OS runs from RAM or disk now.

`complete` ends the session only for a run started with `auto_eject`; it is
otherwise reported, for the person who ejects.
"""

from __future__ import annotations

from dataclasses import dataclass

AVMP_MAGIC = b"AVMP"
AVMP_HEADER = 12
READ_META = 8
AVMP_VDISK_READ_DATA = 0x0300
# Less than this, then silence, is a firmware listing the disc (its descriptors,
# the boot catalogue, the EFI image's FAT; the C220 M5 stops at 128 KiB on an
# image it refuses). A boot reads its loader, kernel and initramfs: tens of MiB,
# and no quiet spell of `idle_seconds` before its first MiB.
PROBE_BYTES = 1 << 20


@dataclass(frozen=True)
class BootWatchRules:
    post_window_seconds: int
    min_bytes: int
    idle_seconds: int
    fullstream_quiet_seconds: int


@dataclass
class ReadTelemetry:
    """The ISO bytes the server read, from the frames the browser sent."""

    bytes_read: int = 0
    read_frames: int = 0
    first_read_at: float | None = None
    last_read_at: float | None = None

    def note_frame(self, data: bytes, now: float) -> None:
        """Count one websocket frame the browser sent to the CIMC."""
        if len(data) < AVMP_HEADER + READ_META or data[:4] != AVMP_MAGIC:
            return
        if int.from_bytes(data[8:10], "big") != AVMP_VDISK_READ_DATA:
            return
        self.bytes_read += len(data) - AVMP_HEADER - READ_META
        self.read_frames += 1
        if self.first_read_at is None:
            self.first_read_at = now
        self.last_read_at = now


def boot_state(telemetry: ReadTelemetry, iso_size: int, started_at: float, now: float,
               rules: BootWatchRules) -> tuple[str, str | None]:
    """(state, why) — one reading of the rules above."""
    if telemetry.bytes_read <= 0:
        if now - started_at > rules.post_window_seconds:
            return "no-read", (
                f"the server read nothing from the virtual DVD within {rules.post_window_seconds // 60} min "
                "of the power cycle: its boot order does not put the KVM-mapped vDVD first"
            )
        return "waiting", None
    quiet = now - (telemetry.last_read_at or now)
    if telemetry.bytes_read >= iso_size and quiet >= rules.fullstream_quiet_seconds:
        return "complete", f"the whole ISO was read ({telemetry.bytes_read} bytes) and nothing since"
    enough = min(rules.min_bytes, max(iso_size // 2, 1))
    if telemetry.bytes_read >= enough and quiet >= rules.idle_seconds:
        return "complete", (
            f"{telemetry.bytes_read} bytes read and nothing for {int(quiet // 60)} min: the OS runs from RAM or disk"
        )
    if (telemetry.bytes_read < PROBE_BYTES and quiet >= rules.idle_seconds
            and now - started_at > rules.post_window_seconds):
        return "no-read", (
            f"the server read only {telemetry.bytes_read} bytes of the virtual DVD and nothing for "
            f"{int(quiet // 60)} min: its firmware looked at the disc and booted something else, so its boot order "
            "does not put the KVM-mapped vDVD first (or it refused the ISO's EFI image)"
        )
    return "streaming", None
