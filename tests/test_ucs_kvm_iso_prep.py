"""The ISO preparation of boot-from-iso's UCS path (upi_server/ucs_kvm/): FAT, El Torito, the FAT16 splice, the cache.

A FAT12 EFI image is BUILT here (CentOS 7's geometry: 10100 sectors, 4 per
cluster — FAT12 by its cluster count), wrapped in a minimal El Torito ISO
with a BIOS default entry and an EFI section, and run through the real code.
"""

from __future__ import annotations

import hashlib
import os
import struct
import time
from pathlib import Path

import httpx
import pytest
import respx

from activities.upi_server.ucs_kvm import fat, iso_prep
from shared.exceptions import IsoCacheFullError, IsoRejectedError

SECTOR = 2048
ESP_SECTORS = 10100
EFI_RBA = 24
BOOTX64 = bytes(range(256)) * 40  # 10 KiB: several clusters
GRUB = b"set timeout=5\nmenuentry 'Install' { linuxefi /images/vmlinuz }\n"
TAIL = b"THE-REST-OF-THE-ISO" * 100


def _entry(name: bytes, attr: int, first: int, size: int) -> bytes:
    e = bytearray(32)
    e[0:11] = name
    e[11] = attr
    struct.pack_into("<H", e, 26, first)
    struct.pack_into("<I", e, 28, size)
    return bytes(e)


def _fat12_esp() -> bytes:
    """EFI/BOOT/{BOOTX64.EFI, GRUB.CFG} with one long-name slot, FAT12, 4 sectors per cluster."""
    bps, spc, reserved, nfats, root_entries, spf = 512, 4, 1, 2, 224, 8
    total = ESP_SECTORS
    img = bytearray(total * bps)
    boot = bytearray(bps)
    boot[0:3] = b"\xEB\x3C\x90"
    struct.pack_into("<H", boot, 11, bps)
    boot[13] = spc
    struct.pack_into("<H", boot, 14, reserved)
    boot[16] = nfats
    struct.pack_into("<H", boot, 17, root_entries)
    struct.pack_into("<H", boot, 19, total)
    boot[21] = 0xF8
    struct.pack_into("<H", boot, 22, spf)
    boot[510:512] = b"\x55\xAA"
    img[0:bps] = boot
    cluster_bytes = bps * spc
    root_off = (reserved + nfats * spf) * bps
    data_off = root_off + root_entries * 32
    fat_table: dict[int, int] = {0: 0xFF8, 1: 0xFFF}
    next_cluster = 2

    def alloc(payload: bytes) -> int:
        nonlocal next_cluster
        count = max(1, -(-len(payload) // cluster_bytes))
        first = next_cluster
        for i in range(count):
            fat_table[first + i] = first + i + 1 if i < count - 1 else 0xFFF
        off = data_off + (first - 2) * cluster_bytes
        img[off:off + len(payload)] = payload
        next_cluster += count
        return first

    boot_x64 = alloc(BOOTX64)
    grub = alloc(GRUB)
    boot_dir_cluster = next_cluster
    boot_dir = (
        _entry(b".          ", 0x10, boot_dir_cluster, 0) + _entry(b"..         ", 0x10, 0, 0)
        + b"\x41" + b"\x00" * 10 + b"\x0f" + b"\x00" * 20  # a long-name slot (attr 0x0F)
        + _entry(b"BOOTX64 EFI", 0x20, boot_x64, len(BOOTX64)) + _entry(b"GRUB    CFG", 0x20, grub, len(GRUB))
    )
    assert alloc(boot_dir) == boot_dir_cluster
    efi_dir_cluster = next_cluster
    efi_dir = (
        _entry(b".          ", 0x10, efi_dir_cluster, 0) + _entry(b"..         ", 0x10, 0, 0)
        + _entry(b"BOOT       ", 0x10, boot_dir_cluster, 0)
    )
    assert alloc(efi_dir) == efi_dir_cluster
    img[root_off:root_off + 32] = _entry(b"EFI        ", 0x10, efi_dir_cluster, 0)

    table = bytearray(spf * bps)
    for idx, value in fat_table.items():
        off = idx * 3 // 2
        if idx % 2 == 0:
            table[off] = value & 0xFF
            table[off + 1] = (table[off + 1] & 0xF0) | (value >> 8)
        else:
            table[off] = (table[off] & 0x0F) | ((value & 0x0F) << 4)
            table[off + 1] = value >> 4
    for i in range(nfats):
        off = (reserved + i * spf) * bps
        img[off:off + len(table)] = table
    return bytes(img)


def _iso(esp: bytes, volume_id: str = "RHCOS-422") -> bytes:
    sectors = [b"\x00" * SECTOR] * 16
    pvd = bytearray(SECTOR)
    pvd[0], pvd[1:6], pvd[6] = 1, b"CD001", 1
    pvd[40:72] = volume_id.ljust(32).encode()
    boot_record = bytearray(SECTOR)
    boot_record[0], boot_record[1:6], boot_record[6] = 0, b"CD001", 1
    boot_record[7:30] = b"EL TORITO SPECIFICATION"
    struct.pack_into("<I", boot_record, 0x47, 19)
    terminator = bytearray(SECTOR)
    terminator[0], terminator[1:6], terminator[6] = 255, b"CD001", 1
    catalog = bytearray(SECTOR)
    catalog[0], catalog[1], catalog[30], catalog[31] = 0x01, 0x00, 0x55, 0xAA  # validation, BIOS platform
    catalog[32] = 0x88  # default entry: the BIOS loader (not FAT)
    struct.pack_into("<H", catalog, 38, 4)
    struct.pack_into("<I", catalog, 40, 20)
    catalog[64], catalog[65] = 0x91, 0xEF  # final section header, EFI, one entry
    struct.pack_into("<H", catalog, 66, 1)
    catalog[96] = 0x88
    struct.pack_into("<H", catalog, 96 + 6, ESP_SECTORS)
    struct.pack_into("<I", catalog, 96 + 8, EFI_RBA)
    sectors += [bytes(pvd), bytes(boot_record), bytes(terminator), bytes(catalog)]
    sectors += [b"ISOLINUX".ljust(SECTOR, b"\x00")] * (EFI_RBA - len(sectors))
    body = b"".join(sectors) + esp
    body += b"\x00" * (-len(body) % SECTOR)
    return body + TAIL


def test_a_fat12_image_is_read_with_its_files_and_its_long_names_counted():
    volume = fat.read_fat(_fat12_esp())
    files = {f.name: f for f in volume.files}
    assert fat.parse_bpb(_fat12_esp()).fat_type == "FAT12"
    assert files["EFI/BOOT/BOOTX64.EFI"].data == BOOTX64 and files["EFI/BOOT/GRUB.CFG"].data == GRUB
    assert files["EFI"].is_dir and files["EFI/BOOT"].is_dir
    assert volume.long_names == 1


def test_the_fat16_rebuild_holds_the_same_files_in_the_same_size():
    volume = fat.read_fat(_fat12_esp())
    rebuilt = fat.build_fat16(ESP_SECTORS, "EFI", volume.files)
    assert len(rebuilt) == ESP_SECTORS * 512
    assert fat.parse_bpb(rebuilt).fat_type == "FAT16"
    again = {f.name: f.data for f in fat.read_fat(rebuilt).files if not f.is_dir}
    assert again == {"EFI/BOOT/BOOTX64.EFI": BOOTX64, "EFI/BOOT/GRUB.CFG": GRUB}


def test_an_image_too_small_for_fat16_is_refused():
    with pytest.raises(fat.FatError, match="too small for FAT16"):
        fat.build_fat16(2000, "EFI", [])


@pytest.mark.parametrize("sectors", [4160, 4161, 4418, 18092, 18093, ESP_SECTORS])
def test_the_rebuilt_fat_has_an_entry_for_every_cluster(sectors):
    # The first five settled one sector too small while the size was iterated to a fixed point.
    info = fat.parse_bpb(fat.build_fat16(sectors, "EFI", []))
    assert info.fat_type == "FAT16" and info.sectors_per_fat * 512 >= (info.clusters + 2) * 2


def test_an_image_cut_short_is_refused_not_read_as_shorter_files():
    esp = _fat12_esp()
    with pytest.raises(fat.FatError, match="the image holds"):
        fat.read_fat(esp[:6000 * 512])
    # A chain that ends early: BOOTX64.EFI's first cluster (2) made its last.
    broken = bytearray(esp)
    broken[512 + 3], broken[512 + 4] = 0xFF, broken[512 + 4] | 0x0F
    with pytest.raises(fat.FatError, match="EFI/BOOT/BOOTX64.EFI holds 2048 of its 10240 bytes"):
        fat.read_fat(bytes(broken))


def _iso_counting(tmp_path: Path, count: int) -> Path:
    """The test ISO with another sector count in its catalogue's EFI entry."""
    iso = bytearray(_iso(_fat12_esp()))
    struct.pack_into("<H", iso, 19 * SECTOR + 96 + 6, count)
    source = tmp_path / "src.iso"
    source.write_bytes(iso)
    return source


@pytest.mark.parametrize("count", [0, 1, ESP_SECTORS // 4, 6000, ESP_SECTORS])
def test_the_whole_efi_image_is_rebuilt_whatever_unit_the_catalogue_counts_in(tmp_path: Path, count):
    source, target = _iso_counting(tmp_path, count), tmp_path / "out.iso"
    efi = iso_prep.inspect_eltorito(str(source)).efi[0]
    assert efi.sectors_512 == ESP_SECTORS
    iso_prep.remaster_esp(str(source), str(target), efi)
    start = EFI_RBA * SECTOR
    rebuilt = fat.read_fat(target.read_bytes()[start:start + ESP_SECTORS * 512])
    assert {f.name: f.data for f in rebuilt.files if not f.is_dir} == {"EFI/BOOT/BOOTX64.EFI": BOOTX64,
                                                                       "EFI/BOOT/GRUB.CFG": GRUB}


def test_a_catalogue_that_cannot_mean_the_whole_efi_image_is_permanent(tmp_path: Path):
    source = _iso_counting(tmp_path, 2000)
    with pytest.raises(IsoRejectedError, match="cannot be rebuilt as FAT16"):
        iso_prep.remaster_esp(str(source), str(tmp_path / "out.iso"), iso_prep.inspect_eltorito(str(source)).efi[0])
    assert not (tmp_path / "out.iso").exists()


def test_el_torito_finds_the_efi_section_and_not_the_bios_loader(tmp_path: Path):
    path = tmp_path / "x.iso"
    path.write_bytes(_iso(_fat12_esp()))
    torito = iso_prep.inspect_eltorito(str(path))
    assert torito.volume_id == "RHCOS-422"
    assert [(e.rba, e.sectors_512, e.fat) for e in torito.efi] == [(EFI_RBA, ESP_SECTORS, "FAT12")]


def test_not_an_iso_is_refused(tmp_path: Path):
    path = tmp_path / "x.iso"
    path.write_bytes(b"\x00" * SECTOR * 20)
    with pytest.raises(IsoRejectedError, match="not an ISO 9660"):
        iso_prep.inspect_eltorito(str(path))


def test_the_splice_rewrites_only_the_efi_extent(tmp_path: Path):
    source = tmp_path / "src.iso"
    source.write_bytes(_iso(_fat12_esp()))
    target = tmp_path / "out.iso"
    efi = iso_prep.inspect_eltorito(str(source)).efi[0]
    assert iso_prep.remaster_esp(str(source), str(target), efi) == 1
    before, after = source.read_bytes(), target.read_bytes()
    start, end = EFI_RBA * SECTOR, EFI_RBA * SECTOR + ESP_SECTORS * 512
    assert len(after) == len(before)
    assert after[:start] == before[:start] and after[end:] == before[end:]
    assert fat.parse_bpb(after[start:end]).fat_type == "FAT16"
    assert iso_prep.inspect_eltorito(str(target)).efi[0].fat == "FAT16"
    assert not list(tmp_path.glob("*.part"))


def test_the_cache_key_follows_the_content_or_else_the_run():
    with_etag = iso_prep.cache_key("http://x/a.iso", {"etag": '"1"', "length": "10"}, "run-1")
    assert with_etag == iso_prep.cache_key("http://x/a.iso", {"etag": '"1"', "length": "10"}, "run-2")
    assert with_etag != iso_prep.cache_key("http://x/a.iso", {"etag": '"2"', "length": "10"}, "run-1")
    assert iso_prep.cache_key("http://x/a.iso", {}, "run-1") != iso_prep.cache_key("http://x/a.iso", {}, "run-2")


def test_eviction_takes_the_idle_ones_oldest_first_and_keeps_the_rest(tmp_path: Path):
    now = time.time()
    for key, age in (("old", 7200), ("older", 9000), ("busy", 60), ("mine", 9999)):
        for suffix in (".src.iso", ".json"):
            path = tmp_path / f"{key}{suffix}"
            path.write_bytes(b"x" * 1000)
            os.utime(path, (now - age, now - age))
    iso_prep.make_room(tmp_path, needed=1500, cap_bytes=8000, floor_bytes=0, keep="mine", now=now)
    left = sorted({p.name.split(".")[0] for p in tmp_path.iterdir()})
    assert left == ["busy", "mine", "old"]  # "older" went first; enough room then
    with pytest.raises(IsoCacheFullError, match="used within the hour"):
        iso_prep.make_room(tmp_path, needed=50_000, cap_bytes=8000, floor_bytes=0, keep="mine", now=now)


def test_a_session_keeps_its_iso_from_eviction_without_changing_it(tmp_path: Path):
    now = time.time()
    iso = tmp_path / "mapped.src.iso"
    iso.write_bytes(b"x" * 1000)
    os.utime(iso, (now - 7200, now - 7200))  # linked from a node-image ISO built two hours ago
    before = iso.stat().st_mtime_ns
    iso_prep.touch(str(iso))
    assert iso.stat().st_mtime_ns == before
    with pytest.raises(IsoCacheFullError):
        iso_prep.make_room(tmp_path, needed=1000, cap_bytes=1500, floor_bytes=0, keep="another", now=now)
    assert iso.exists()


@respx.mock
@pytest.mark.parametrize("hard_links", [True, False])
@pytest.mark.parametrize("fat12", [True, False])
async def test_a_second_preparation_never_replaces_the_iso_a_session_mapped(tmp_path: Path, monkeypatch, fat12,
                                                                           hard_links):
    if not hard_links:
        def no_link(*_):
            raise OSError("not supported")

        monkeypatch.setattr(iso_prep.os, "link", no_link)
    iso = _iso(_fat12_esp() if fat12 else fat.build_fat16(ESP_SECTORS, "EFI", []))
    url = "http://repo.test/isos/rhcos.iso"
    respx.head(url).mock(return_value=httpx.Response(200, headers={"etag": '"v1"', "content-length": str(len(iso))}))
    respx.get(url).mock(return_value=httpx.Response(200, content=iso))

    async def prepare():
        return await iso_prep.prepare(iso_url=url, iso_dir=str(tmp_path), cache_scope="r", cache_gb=1, min_free_gb=0,
                                      heartbeat=lambda _: None)

    mapped = Path((await prepare()).path)
    os.utime(mapped, (1, 1))
    before = mapped.stat()

    def unchanged() -> bool:
        after = mapped.stat()
        return (after.st_ino, after.st_mtime_ns) == (before.st_ino, before.st_mtime_ns)

    await prepare()  # another run: from the cache
    assert unchanged()
    # One that was past the cache lookup when the first finished (a timed-out attempt, a concurrent run).
    monkeypatch.setattr(iso_prep, "_cached", lambda root, *key: (None, mapped.name.split(".")[0],
                                                                 root / f"{mapped.name.split('.')[0]}.json"))
    await prepare()
    part = tmp_path / "late.part"
    part.write_bytes(b"late")
    iso_prep._publish(part, mapped)
    assert unchanged()


async def test_a_slow_volume_is_heartbeated_through(monkeypatch):
    monkeypatch.setattr(iso_prep, "_HEARTBEAT_EVERY", 0.01)
    beats: list[dict] = []
    assert await iso_prep._in_thread(beats.append, {"stage": "hashing"}, lambda: time.sleep(0.2) or "sha") == "sha"
    assert len(beats) > 3 and beats[-1] == {"stage": "hashing"}


@respx.mock
async def test_prepare_downloads_fixes_and_then_serves_from_the_cache(tmp_path: Path):
    iso = _iso(_fat12_esp())
    url = "http://repo.test/isos/rhcos.iso"
    respx.head(url).mock(return_value=httpx.Response(200, headers={"etag": '"v1"', "content-length": str(len(iso))}))
    get = respx.get(url).mock(return_value=httpx.Response(200, content=iso))
    beats: list[dict] = []

    first = await iso_prep.prepare(iso_url=url, iso_dir=str(tmp_path), cache_scope="run-a", cache_gb=1,
                                   min_free_gb=0, heartbeat=beats.append)
    assert first.remastered and first.efi_fat == "FAT12" and first.volume_id == "RHCOS-422"
    assert first.sha256 == hashlib.sha256(iso).hexdigest() and first.size == len(iso)
    assert first.path.endswith(".uefi.iso") and not list(tmp_path.glob("*.src.iso"))
    assert any("long file name" in note for note in first.notes)
    assert {"stage": "rebuilding-efi-image"} in beats

    second = await iso_prep.prepare(iso_url=url, iso_dir=str(tmp_path), cache_scope="run-b", cache_gb=1,
                                    min_free_gb=0, heartbeat=beats.append)
    assert second == first and get.call_count == 1


@respx.mock
async def test_a_url_the_server_refuses_is_permanent_and_a_5xx_is_retried(tmp_path: Path):
    respx.head("http://repo.test/missing.iso").mock(return_value=httpx.Response(404))
    with pytest.raises(IsoRejectedError, match="404"):
        await iso_prep.prepare(iso_url="http://repo.test/missing.iso", iso_dir=str(tmp_path), cache_scope="r",
                               cache_gb=1, min_free_gb=0, heartbeat=lambda _: None)
    respx.head("http://repo.test/busy.iso").mock(return_value=httpx.Response(405))
    respx.get("http://repo.test/busy.iso").mock(return_value=httpx.Response(503))
    from shared.exceptions import IsoDownloadError

    with pytest.raises(IsoDownloadError, match="503"):
        await iso_prep.prepare(iso_url="http://repo.test/busy.iso", iso_dir=str(tmp_path), cache_scope="r",
                               cache_gb=1, min_free_gb=0, heartbeat=lambda _: None)
    assert not list(tmp_path.glob("*.part"))
