"""The ISO on the worker's volume, ready for the KVM: linked or downloaded, inspected, FAT16 EFI.

The upi-server worker built the node-image ISO itself, on the same volume, so
that one is hard-linked into the KVM's folder (`local_source`), nothing
copied; a URL served by anything else is downloaded.

Plain parameters, no settings and no Temporal (CLAUDE.md §1): `heartbeat` is a
callable the activity passes in. Ported from the ucs-iso-boot tool's
iso_prep.py (v0.3.0) with what this flow does not need left out — the S3
checksum header, the kernel-argument and RHCOS rootfs patches of grub.cfg (the
KVM streams the whole ISO, so the kernel reads its root filesystem from the
virtual DVD), and the in-memory registry.

THE CACHE IS THE VOLUME ITSELF, no registry: `<key>.json` beside the ISO holds
what was learnt about it, and its mtime is the ISO's last use — the boot
session touches it on every heartbeat — so eviction takes the ISOs no
session touched for an hour, oldest first. Nothing is lost when the pod
restarts. The key is the URL plus the server's validators (ETag,
Last-Modified, length), or the URL plus the run's `cache_scope` when it sends
none: an image service may serve new content at the same URL (an InfraEnv's
discovery ISO after an NMStateConfig changed), and a stale ISO must never be
booted for it.

AN ISO FILE NEVER CHANGES ONCE IT HAS ITS NAME, NOT EVEN ITS MTIME. A session's
page holds it as a `File`, and Chromium refuses every read of one whose mtime
moved since it was picked: the server would stop reading mid-boot. So "last
use" is the sidecar's mtime, never the ISO's (whose inode a linked node-image
ISO shares), and a second run or a late attempt never replaces a file that is
already there (`_publish`).

THE C220 M5 REFUSES A FAT12 EFI IMAGE. El Torito's EFI entry points at a FAT
image the firmware boots from; when that image is FAT12 it is rebuilt as FAT16
of the same size (fat.py) and written over the original extent of a copy, so
the volume id, the catalogue and every file extent stay where they were.

TLS is not verified for the download, the trade every limb here makes for the
estate's self-signed endpoints; the downloaded file's sha256 is recorded in
the run's history instead, to compare against the source.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import shutil
import struct
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, TypeVar

import httpx

from activities.upi_server.ucs_kvm import fat
from shared.exceptions import IsoCacheFullError, IsoDownloadError, IsoRejectedError
from shared.models.upi_lifecycle import PreparedIso

SECTOR = 2048
TIMEOUT = httpx.Timeout(60.0, connect=15.0)
VERIFY_TLS = False
_CHUNK = 1 << 20
_COPY_CHUNK = 8 << 20
_HEARTBEAT_EVERY = 5.0
# An ISO no session touched for this long may be evicted.
_IDLE_BEFORE_EVICTION = 3600
_EFI_PLATFORM = 0xEF
_BOOTABLE = 0x88
_REJECTED = {401, 403, 404, 410}
# 4xx answers that are worth asking again.
_RETRYABLE_4XX = {408, 425, 429}
T = TypeVar("T")


@dataclass
class EfiImage:
    rba: int
    sectors_512: int
    fat: str


@dataclass
class ElTorito:
    volume_id: str
    efi: list[EfiImage] = field(default_factory=list)


def _u16(data: bytes, off: int) -> int:
    return struct.unpack_from("<H", data, off)[0]


def _u32(data: bytes, off: int) -> int:
    return struct.unpack_from("<I", data, off)[0]


def inspect_eltorito(path: str) -> ElTorito:
    """The volume id and every bootable EFI entry of the El Torito catalogue."""
    with open(path, "rb") as f:
        f.seek(16 * SECTOR)
        pvd = f.read(SECTOR)
        if len(pvd) < SECTOR or pvd[0] != 1 or pvd[1:6] != b"CD001":
            raise IsoRejectedError("the file is not an ISO 9660 image (no primary volume descriptor)")
        volume_id = pvd[40:72].decode("latin1").strip()
        catalog = None
        for sector in range(17, 32):
            f.seek(sector * SECTOR)
            descriptor = f.read(SECTOR)
            if len(descriptor) < SECTOR or descriptor[0] == 255:
                break
            if descriptor[0] == 0 and descriptor[1:6] == b"CD001" and descriptor[7:30] == b"EL TORITO SPECIFICATION":
                catalog = _u32(descriptor, 0x47)
                break
        if catalog is None:
            raise IsoRejectedError("the ISO has no El Torito boot record: it is not bootable from a DVD")
        f.seek(catalog * SECTOR)
        entries = f.read(SECTOR)

        found: list[tuple[int, int]] = []
        if entries[32] == _BOOTABLE and entries[1] == _EFI_PLATFORM:
            found.append((_u32(entries, 40), _u16(entries, 38)))
        off = 64
        while off + 32 <= SECTOR and entries[off] in (0x90, 0x91):
            header, platform, count = entries[off], entries[off + 1], _u16(entries, off + 2)
            off += 32
            for _ in range(count):
                if off + 32 > SECTOR:
                    break
                entry = entries[off:off + 32]
                if platform == _EFI_PLATFORM and entry[0] == _BOOTABLE:
                    found.append((_u32(entry, 8), _u16(entry, 6)))
                off += 32
                while off + 32 <= SECTOR and entries[off] == 0x44:  # entry extensions
                    off += 32
            if header == 0x91:
                break

        result = ElTorito(volume_id=volume_id)
        for rba, count in found:
            f.seek(rba * SECTOR)
            boot_sector = f.read(512)
            try:
                info = fat.parse_bpb(boot_sector)
                kind = info.fat_type
                # The image's own BPB says how big it is where the count does not:
                # 0 or 1 means "the whole image" to many mastering tools, and a
                # count may be in the DVD's 2048-byte sectors (as UEFI's own driver
                # reads it), so up to four times it. Beyond that one of them is
                # wrong, and read_fat refuses the image as cut short.
                own = info.total_sectors * info.bytes_per_sector // 512
                sectors = own if count <= 1 or count < own <= count * (SECTOR // 512) else count
            except fat.FatError:
                kind, sectors = "unknown", count
            result.efi.append(EfiImage(rba=rba, sectors_512=sectors, fat=kind))
    return result


def _copy(src, dst, length: int) -> None:
    remaining = length
    while remaining > 0:
        chunk = src.read(min(_COPY_CHUNK, remaining))
        if not chunk:
            raise IsoRejectedError("the ISO ends before its EFI image")
        dst.write(chunk)
        remaining -= len(chunk)


def remaster_esp(src: str, dst: str, efi: EfiImage) -> int:
    """Copy `src` to `dst` with its FAT12 EFI image rebuilt as FAT16 in place.

    Streams — a 1.4 GB ISO is never held in memory — and verifies the product
    (FAT16 at the same extent, the same volume id) before it takes `dst`'s
    name. Returns how many long file names the image held (kept as 8.3).
    """
    size = efi.sectors_512 * 512
    with open(src, "rb") as f:
        f.seek(efi.rba * SECTOR)
        esp = f.read(size)
    if len(esp) != size:
        raise IsoRejectedError("short read on the El Torito EFI image")
    try:
        volume = fat.read_fat(esp)
        built = fat.build_fat16(efi.sectors_512, "EFI", volume.files)
    except fat.FatError as exc:
        raise IsoRejectedError(f"the EFI image cannot be rebuilt as FAT16 in place: {exc}") from None
    part = f"{dst}.{uuid.uuid4().hex[:8]}.part"
    try:
        with open(src, "rb") as fi, open(part, "wb") as fo:
            _copy(fi, fo, efi.rba * SECTOR)
            fo.write(built)
            fi.seek(efi.rba * SECTOR + len(built))
            shutil.copyfileobj(fi, fo, _COPY_CHUNK)
        before, after = inspect_eltorito(src), inspect_eltorito(part)
        rebuilt = next((e for e in after.efi if e.rba == efi.rba), None)
        if rebuilt is None or rebuilt.fat != "FAT16" or after.volume_id != before.volume_id:
            raise IsoRejectedError(
                "the rebuilt ISO did not verify: "
                f"EFI image {rebuilt.fat if rebuilt else 'missing'}, volume id {after.volume_id!r}"
            )
        _publish(Path(part), Path(dst))
    finally:
        if os.path.exists(part):
            os.unlink(part)
    return volume.long_names


# --- the cache --------------------------------------------------------------------


def cache_key(iso_url: str, validators: dict[str, str], scope: str) -> str:
    """The URL plus what identifies its CONTENT; the run's scope when nothing does."""
    if validators.get("etag") or validators.get("last_modified"):
        basis = "\n".join([iso_url, validators.get("etag", ""), validators.get("last_modified", ""),
                           validators.get("length", "")])
    else:
        basis = f"{iso_url}\nscope={scope}"
    return hashlib.sha256(basis.encode()).hexdigest()[:20]


def _groups(iso_dir: Path) -> dict[str, tuple[float, int, list[Path]]]:
    """key -> (last use, bytes, files)."""
    groups: dict[str, tuple[float, int, list[Path]]] = {}
    for path in iso_dir.iterdir():
        if not path.is_file():
            continue
        key = path.name.split(".", 1)[0]
        stat = path.stat()
        last, size, files = groups.get(key, (0.0, 0, []))
        groups[key] = (max(last, stat.st_mtime), size + stat.st_size, [*files, path])
    return groups


def make_room(iso_dir: Path, needed: int, cap_bytes: int, floor_bytes: int, keep: str, now: float) -> None:
    """Evict ISOs idle for an hour, oldest first, until `needed` bytes fit."""
    groups = _groups(iso_dir)
    total = sum(size for _, size, _ in groups.values())

    def fits() -> bool:
        return total + needed <= cap_bytes and shutil.disk_usage(iso_dir).free - needed >= floor_bytes

    for key, (last, size, files) in sorted(groups.items(), key=lambda item: item[1][0]):
        if fits():
            return
        if key == keep or now - last < _IDLE_BEFORE_EVICTION:
            continue
        for path in files:
            path.unlink(missing_ok=True)
        total -= size
    if not fits():
        raise IsoCacheFullError(
            f"the ISO volume {iso_dir} has no room for {needed >> 20} MiB: {total >> 20} MiB held "
            f"(cap {cap_bytes >> 20} MiB), {shutil.disk_usage(iso_dir).free >> 20} MiB free (floor "
            f"{floor_bytes >> 20} MiB), and every ISO left was used within the hour"
        )


def touch(path: str) -> None:
    """Mark an ISO as in use: its SIDECAR's mtime, never the ISO's own (the module docstring)."""
    try:
        _meta_path(path).touch()
    except OSError:
        pass  # the next heartbeat touches it again; a session never ends for this


def _meta_path(iso_path: str) -> Path:
    return Path(iso_path).parent / (Path(iso_path).name.split(".", 1)[0] + ".json")


def _publish(part: Path, dest: Path) -> None:
    """Give the finished `part` its name, unless `dest` is there already.

    Then it is the same ISO (the key is its content), finished by another run or
    by an attempt that timed out, and a session may have it mapped: replacing
    it would cut that server's boot.
    """
    try:
        os.link(part, dest)
    except FileExistsError:
        pass
    except OSError:  # a volume without hard links
        if not dest.exists():
            os.replace(part, dest)


# --- blocking work ------------------------------------------------------------------


async def _in_thread(heartbeat: Callable[[dict], None], details: dict[str, Any], work: Callable[..., T],
                     *args: Any) -> T:
    """`work` in a thread, heartbeating `details` until it returns: a whole ISO
    hashed or copied on a slow volume takes longer than the heartbeat timeout."""
    heartbeat(details)
    task = asyncio.ensure_future(asyncio.to_thread(work, *args))
    try:
        while not (await asyncio.wait({task}, timeout=_HEARTBEAT_EVERY))[0]:
            heartbeat(details)
        return await task
    finally:
        task.cancel()


# --- the download -------------------------------------------------------------------


async def _validators(client: httpx.AsyncClient, iso_url: str) -> dict[str, str]:
    """ETag, Last-Modified and length from a HEAD; {} when the server will not say."""
    try:
        resp = await client.head(iso_url)
    except httpx.HTTPError:
        return {}
    if resp.status_code in _REJECTED:
        raise IsoRejectedError(f"the ISO URL answered {resp.status_code} to HEAD")
    if not resp.is_success:
        return {}
    return {
        "etag": resp.headers.get("etag", ""),
        "last_modified": resp.headers.get("last-modified", ""),
        "length": resp.headers.get("content-length", ""),
    }


async def _download(client: httpx.AsyncClient, iso_url: str, dest: Path, heartbeat: Callable[[dict], None]) -> tuple[int, str]:
    """Stream the ISO to `dest` (via a .part file); (bytes, sha256)."""
    part = dest.with_name(f"{dest.name}.{uuid.uuid4().hex[:8]}.part")
    digest = hashlib.sha256()
    size = 0
    last_beat = time.monotonic()
    try:
        async with client.stream("GET", iso_url) as resp:
            if 400 <= resp.status_code < 500 and resp.status_code not in _RETRYABLE_4XX:
                raise IsoRejectedError(f"the ISO URL answered {resp.status_code}")
            if not resp.is_success:
                raise IsoDownloadError(f"the ISO URL answered {resp.status_code}")
            expected = int(resp.headers.get("content-length") or 0)
            with open(part, "wb") as out:
                async for chunk in resp.aiter_bytes(_CHUNK):
                    await asyncio.to_thread(out.write, chunk)
                    digest.update(chunk)
                    size += len(chunk)
                    if time.monotonic() - last_beat >= _HEARTBEAT_EVERY:
                        heartbeat({"stage": "downloading", "bytes": size, "of": expected})
                        last_beat = time.monotonic()
        if expected and size != expected:
            raise IsoDownloadError(f"short download: {size} of {expected} bytes")
        _publish(part, dest)
    except httpx.HTTPError as exc:
        raise IsoDownloadError(f"the ISO download failed: {type(exc).__name__}: {str(exc)[:200]}") from None
    finally:
        part.unlink(missing_ok=True)
    return size, digest.hexdigest()


def _link_or_copy(src: Path, dest: Path) -> None:
    """`dest` the same file as `src`: a hard link on one volume (no bytes copied), else a copy.

    A link is safe because node-image never writes an ISO in place — a rebuilt
    one is a new file renamed over the name — so the linked bytes never change.
    """
    part = dest.with_name(f"{dest.name}.{uuid.uuid4().hex[:8]}.part")
    try:
        try:
            os.link(src, part)
        except OSError:
            shutil.copyfile(src, part)
        _publish(part, dest)
    finally:
        part.unlink(missing_ok=True)


async def prepare(
    *,
    iso_url: str,
    iso_dir: str,
    cache_scope: str,
    cache_gb: int,
    min_free_gb: int,
    heartbeat: Callable[[dict], None],
    local_source: str | None = None,
) -> PreparedIso:
    """The prepared ISO for `iso_url`: from the cache, or fetched and fixed now.

    `local_source` is the same ISO as a file on this worker's volume (the
    node-image ISO the worker built and serves at `iso_url`): it is linked,
    not downloaded, and identified by its CONTENT — its sha256, a few seconds
    for an ISO.
    """
    root = Path(iso_dir)
    root.mkdir(parents=True, exist_ok=True)
    if local_source:
        size = Path(local_source).stat().st_size
        sha256 = await _in_thread(heartbeat, {"stage": "hashing", "bytes": size}, _sha256_of, Path(local_source))
        cached, key, meta = _cached(root, iso_url, {"etag": f"sha256:{sha256}", "length": str(size)}, cache_scope)
        if cached is not None:
            return cached
        source = root / f"{key}.src.iso"
        if not source.is_file():
            # The rebuilt copy it may need, plus a margin (the link itself takes no room).
            await asyncio.to_thread(
                make_room, root, size + (256 << 20), cache_gb << 30, min_free_gb << 30, key, time.time()
            )
            await _in_thread(heartbeat, {"stage": "linking", "bytes": size}, _link_or_copy, Path(local_source), source)
            _write_meta(meta, {"sha256": sha256, "source_size": size})
    else:
        async with httpx.AsyncClient(timeout=TIMEOUT, verify=VERIFY_TLS, follow_redirects=True) as client:
            validators = await _validators(client, iso_url)
            cached, key, meta = _cached(root, iso_url, validators, cache_scope)
            if cached is not None:
                return cached
            source = root / f"{key}.src.iso"
            if not source.is_file():
                needed = int(validators.get("length") or 0)
                # The download, plus the rebuilt copy it may need, plus a margin.
                await asyncio.to_thread(
                    make_room, root, needed * 2 + (256 << 20), cache_gb << 30, min_free_gb << 30, key, time.time()
                )
                heartbeat({"stage": "downloading", "bytes": 0})
                size, sha256 = await _download(client, iso_url, source, heartbeat)
                _write_meta(meta, {"sha256": sha256, "source_size": size})
    sha256 = str(_read_json(meta).get("sha256") or "") or await _in_thread(
        heartbeat, {"stage": "hashing"}, _sha256_of, source
    )
    torito = await _in_thread(heartbeat, {"stage": "inspecting"}, inspect_eltorito, str(source))
    efi = next((e for e in torito.efi if e.fat in ("FAT12", "FAT16")), None)
    notes: list[str] = []
    path, remastered = source, False
    if efi is None:
        notes.append("the ISO has no FAT EFI boot image: it can only boot a server in legacy BIOS mode")
    elif efi.fat == "FAT12":
        path = root / f"{key}.uefi.iso"
        long_names = await _in_thread(
            heartbeat, {"stage": "rebuilding-efi-image"}, remaster_esp, str(source), str(path), efi
        )
        source.unlink(missing_ok=True)
        remastered = True
        if long_names:
            notes.append(
                f"the EFI image held {long_names} long file name slot(s); its files are kept under their "
                "8.3 names, which UEFI's default loader path (EFI/BOOT/BOOTX64.EFI) does not need"
            )
    prepared = PreparedIso(
        path=str(path),
        size=path.stat().st_size,
        sha256=sha256,
        volume_id=torito.volume_id,
        efi_fat=efi.fat if efi else None,
        remastered=remastered,
        notes=notes,
    )
    _write_meta(meta, {"sha256": sha256, "prepared": prepared.model_dump()})
    return prepared


def _cached(root: Path, iso_url: str, validators: dict[str, str], scope: str) -> tuple[PreparedIso | None, str, Path]:
    """(the prepared ISO already in the cache, touched — or None; its key; its meta file)."""
    key = cache_key(iso_url, validators, scope)
    meta = root / f"{key}.json"
    cached = _read_meta(meta)
    if cached is not None and Path(cached.path).is_file():
        touch(cached.path)
        return cached, key, meta
    return None, key, meta


def _sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(_COPY_CHUNK), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _read_json(path: Path) -> dict[str, Any]:
    try:
        body = json.loads(path.read_text())
    except (FileNotFoundError, ValueError):
        return {}
    return body if isinstance(body, dict) else {}


def _read_meta(path: Path) -> PreparedIso | None:
    prepared = _read_json(path).get("prepared")
    return PreparedIso.model_validate(prepared) if isinstance(prepared, dict) else None


def _write_meta(path: Path, body: dict[str, Any]) -> None:
    part = path.with_name(f"{path.name}.{uuid.uuid4().hex[:8]}.part")
    part.write_text(json.dumps(body, indent=1))
    os.replace(part, path)

