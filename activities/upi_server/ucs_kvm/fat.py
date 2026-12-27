"""A FAT12/FAT16 reader and a FAT16 builder in pure Python — no OS tools, no mounts.

Why it exists: the C220 M5's UEFI refuses a FAT12 El Torito EFI image (it reads
128 KiB and falls through to disk), and both CentOS 7 and RHCOS 4.22 ship one.
The image is rebuilt as FAT16 OF THE SAME SIZE and spliced into the ISO at its
own extent (iso_prep.py), so no other byte of the ISO moves and no xorriso,
mtools or loop mount is needed. Ported from the ucs-iso-boot tool (v0.3.0),
where it was verified live on both ISOs.

Scope, deliberately narrow — it covers every ESP seen so far:
  * read: FAT12 and FAT16, 8.3 names. A long (VFAT) name is read under its
    8.3 alias, and `FatVolume.long_names` says so — the caller notes it;
  * write: FAT16, 512-byte sectors, 1 sector per cluster, 2 FATs, 512 root
    entries, every directory in ONE cluster (at most 14 entries).
"""

from __future__ import annotations

import struct
from collections import OrderedDict
from dataclasses import dataclass, field

MEDIA = 0xF8
MIN_FAT16_CLUSTERS = 4085
MAX_FAT16_CLUSTERS = 65524
_LFN = 0x0F
_VOLUME_LABEL = 0x08
_DIRECTORY = 0x10
_ARCHIVE = 0x20


class FatError(ValueError):
    """The image is not one this module reads, or the files do not fit FAT16."""


@dataclass
class FatFile:
    name: str  # the flattened path, e.g. 'EFI/BOOT/BOOTX64.EFI'
    is_dir: bool
    data: bytes = b""


@dataclass
class FatVolume:
    files: list[FatFile] = field(default_factory=list)
    long_names: int = 0


@dataclass
class FatInfo:
    bytes_per_sector: int
    sectors_per_cluster: int
    reserved: int
    nfats: int
    root_entries: int
    total_sectors: int
    sectors_per_fat: int
    fat_type: str
    clusters: int


def parse_bpb(img: bytes) -> FatInfo:
    """The BIOS parameter block, and the FAT type its cluster count makes it."""
    if len(img) < 64:
        raise FatError("too short for a FAT boot sector")
    bps = struct.unpack_from("<H", img, 11)[0]
    spc = img[13]
    reserved = struct.unpack_from("<H", img, 14)[0]
    nfats = img[16]
    root_entries = struct.unpack_from("<H", img, 17)[0]
    total16 = struct.unpack_from("<H", img, 19)[0]
    spf = struct.unpack_from("<H", img, 22)[0]
    total32 = struct.unpack_from("<I", img, 32)[0]
    if bps not in (512, 1024, 2048, 4096) or spc == 0 or nfats == 0:
        raise FatError(f"not a FAT boot sector (bytes/sector {bps}, sectors/cluster {spc}, FATs {nfats})")
    total = total16 or total32
    root_secs = (root_entries * 32 + bps - 1) // bps
    clusters = (total - reserved - nfats * spf - root_secs) // spc
    fat_type = (
        "FAT12" if clusters < MIN_FAT16_CLUSTERS else "FAT16" if clusters <= MAX_FAT16_CLUSTERS else "FAT32"
    )
    return FatInfo(bps, spc, reserved, nfats, root_entries, total, spf, fat_type, clusters)


# --- reading ------------------------------------------------------------------


def _fat_entry(fat: bytes, idx: int, fat_type: str) -> int:
    if fat_type == "FAT16":
        return struct.unpack_from("<H", fat, idx * 2)[0]
    off = (idx * 3) // 2
    b1, b2 = fat[off], fat[off + 1]
    if idx % 2 == 0:
        return b1 | ((b2 & 0x0F) << 8)
    return (b1 >> 4) | (b2 << 4)


def _read_chain(fat: bytes, first: int, fat_type: str) -> list[int]:
    out, cluster = [], first
    end = 0xFF8 if fat_type == "FAT12" else 0xFFF8
    seen: set[int] = set()
    while 2 <= cluster < end and cluster not in seen:
        seen.add(cluster)
        out.append(cluster)
        try:
            cluster = _fat_entry(fat, cluster, fat_type)
        except (IndexError, struct.error):
            raise FatError(f"a cluster chain leaves the file allocation table (cluster {cluster})") from None
    return out


def _parse_dir(payload: bytes) -> tuple[list[tuple[str, int, bool, int]], int]:
    """(entries, how many long-name slots were skipped)."""
    entries = []
    long_names = 0
    for off in range(0, len(payload) - 31, 32):
        entry = payload[off:off + 32]
        if entry[0] == 0x00:
            break
        if entry[0] in (0xE5, 0x2E):  # deleted, or `.` / `..`
            continue
        attr = entry[11]
        if attr == _LFN:
            long_names += 1
            continue
        if attr & _VOLUME_LABEL:
            continue
        name = (entry[0:8].decode("latin1").rstrip() + "." + entry[8:11].decode("latin1").rstrip()).rstrip(".")
        first = struct.unpack_from("<H", entry, 26)[0]
        size = struct.unpack_from("<I", entry, 28)[0]
        entries.append((name, first, bool(attr & _DIRECTORY), size))
    return entries, long_names


def read_fat(img: bytes) -> FatVolume:
    """Flatten a FAT12/FAT16 volume into its files, directories first.

    A volume cut short is refused, never read as shorter files: the rebuilt
    image would boot a truncated loader.
    """
    info = parse_bpb(img)
    if info.fat_type == "FAT32":
        raise FatError("FAT32 volumes are not supported")
    bps, spc = info.bytes_per_sector, info.sectors_per_cluster
    if info.total_sectors * bps > len(img):
        raise FatError(f"its boot sector says {info.total_sectors * bps} bytes and the image holds {len(img)}")
    fat = img[info.reserved * bps:(info.reserved + info.sectors_per_fat) * bps]
    root_off = (info.reserved + info.nfats * info.sectors_per_fat) * bps
    root = img[root_off:root_off + info.root_entries * 32]
    data_off = root_off + info.root_entries * 32
    volume = FatVolume()

    def cluster_bytes(n: int) -> bytes:
        end = data_off + (n - 1) * spc * bps
        if end > len(img):
            raise FatError(f"a cluster chain leaves the volume (cluster {n})")
        return img[end - spc * bps:end]

    def walk(payload: bytes, prefix: str) -> None:
        entries, long_names = _parse_dir(payload)
        volume.long_names += long_names
        for name, first, is_dir, size in entries:
            body = b"".join(cluster_bytes(c) for c in _read_chain(fat, first, info.fat_type))
            if is_dir:
                volume.files.append(FatFile(prefix + name, True))
                walk(body, prefix + name + "/")
            else:
                if len(body) < size:
                    raise FatError(f"{prefix}{name} holds {len(body)} of its {size} bytes")
                volume.files.append(FatFile(prefix + name, False, body[:size]))

    walk(root, "")
    return volume


# --- writing (FAT16) ------------------------------------------------------------


def _name_8_3(name: str) -> bytes:
    base, _, ext = name.partition(".")
    if len(base) > 8 or len(ext) > 3 or not base:
        raise FatError(f"name {name!r} does not fit 8.3")
    return (base.upper().ljust(8) + ext.upper().ljust(3)).encode("latin1")


def _dir_entry(name8_3: bytes, attr: int, first_cluster: int, size: int) -> bytes:
    entry = bytearray(32)
    entry[0:11] = name8_3
    entry[11] = attr
    struct.pack_into("<H", entry, 26, first_cluster)
    struct.pack_into("<I", entry, 28, size)
    return bytes(entry)


def build_fat16(total_sectors: int, label: str, files: list[FatFile], volume_id: int = 0x20261215) -> bytes:
    """A FAT16 volume of exactly `total_sectors` 512-byte sectors holding `files`.

    The same total size as the image it replaces keeps the ISO extent and the
    El Torito sector count valid, so nothing else in the ISO changes.
    """
    bps, spc, reserved, nfats, root_entries = 512, 1, 1, 2, 512
    root_secs = (root_entries * 32 + bps - 1) // bps

    # The smallest FAT that holds an entry for every cluster it leaves room for.
    spf = 1
    while (total_sectors - reserved - nfats * spf - root_secs + 2) * 2 > spf * bps:
        spf += 1
    clusters = total_sectors - reserved - nfats * spf - root_secs
    if clusters < MIN_FAT16_CLUSTERS:
        raise FatError(
            f"a {total_sectors}-sector image is too small for FAT16 even at 1 sector per cluster "
            f"({clusters} clusters, FAT16 needs {MIN_FAT16_CLUSTERS})"
        )

    data_off = (reserved + nfats * spf + root_secs) * bps
    total_bytes = total_sectors * bps
    fat = bytearray(spf * bps)
    struct.pack_into("<H", fat, 0, 0xFFF8)
    struct.pack_into("<H", fat, 2, 0xFFFF)
    data = bytearray(total_bytes - data_off)
    next_cluster = 2

    def alloc(count: int) -> int:
        nonlocal next_cluster
        if next_cluster + count - 2 > clusters:
            raise FatError("the files do not fit the volume")
        first = next_cluster
        for i in range(count):
            struct.pack_into("<H", fat, (first + i) * 2, (first + i + 1) if i < count - 1 else 0xFFFF)
        next_cluster += count
        return first

    def write_cluster(first: int, payload: bytes) -> None:
        off = (first - 2) * spc * bps
        data[off:off + len(payload)] = payload

    tree: OrderedDict = OrderedDict()
    for f in files:
        parts = [p for p in f.name.strip("/").split("/") if p]
        node = tree
        for part in parts[:-1]:
            node = node.setdefault(part, OrderedDict())
        if f.is_dir:
            node.setdefault(parts[-1], OrderedDict())
        else:
            node[parts[-1]] = f

    placed: dict[str, tuple[int, FatFile]] = {}

    def alloc_tree(node: OrderedDict, prefix: str) -> None:
        for name, value in node.items():
            path = prefix + name
            if isinstance(value, OrderedDict):
                alloc_tree(value, path + "/")
            else:
                first = alloc(max((len(value.data) + bps * spc - 1) // (bps * spc), 1))
                if value.data:
                    write_cluster(first, value.data)
                placed[path] = (first, value)

    alloc_tree(tree, "")

    def build_dir(node: OrderedDict, prefix: str, parent: int) -> int:
        own = alloc(1)
        payload = bytearray(bps * spc)
        payload[0:32] = _dir_entry(b".          ", _DIRECTORY, own, 0)
        payload[32:64] = _dir_entry(b"..         ", _DIRECTORY, parent, 0)
        pos = 64
        for name, value in node.items():
            if pos + 32 > len(payload):
                raise FatError(f"directory {prefix}{name} holds more entries than one cluster")
            if isinstance(value, OrderedDict):
                sub = build_dir(value, prefix + name + "/", own)
                payload[pos:pos + 32] = _dir_entry(_name_8_3(name), _DIRECTORY, sub, 0)
            else:
                first, f = placed[prefix + name]
                payload[pos:pos + 32] = _dir_entry(_name_8_3(name), _ARCHIVE, first, len(f.data))
            pos += 32
        write_cluster(own, bytes(payload))
        return own

    root_dir = bytearray(root_entries * 32)
    pos = 0
    for name, value in tree.items():
        if isinstance(value, OrderedDict):
            root_dir[pos:pos + 32] = _dir_entry(_name_8_3(name), _DIRECTORY, build_dir(value, name + "/", 0), 0)
        else:
            first, f = placed[name]
            root_dir[pos:pos + 32] = _dir_entry(_name_8_3(name), _ARCHIVE, first, len(f.data))
        pos += 32

    boot = bytearray(bps)
    boot[0:3] = b"\xEB\x3C\x90"
    boot[3:11] = b"UCSISOBT"
    struct.pack_into("<H", boot, 11, bps)
    boot[13] = spc
    struct.pack_into("<H", boot, 14, reserved)
    boot[16] = nfats
    struct.pack_into("<H", boot, 17, root_entries)
    if total_sectors < 0x10000:
        struct.pack_into("<H", boot, 19, total_sectors)
    boot[21] = MEDIA
    struct.pack_into("<H", boot, 22, spf)
    struct.pack_into("<H", boot, 24, 63)
    struct.pack_into("<H", boot, 26, 255)
    if total_sectors >= 0x10000:
        struct.pack_into("<I", boot, 32, total_sectors)
    boot[36] = 0x80
    boot[38] = 0x29
    struct.pack_into("<I", boot, 39, volume_id)
    boot[43:54] = label.upper().ljust(11).encode("latin1")
    boot[54:62] = b"FAT16   "
    boot[510:512] = b"\x55\xAA"

    out = bytearray(total_bytes)
    out[0:bps] = boot
    for i in range(nfats):
        off = (reserved + i * spf) * bps
        out[off:off + spf * bps] = fat
    root_off = (reserved + nfats * spf) * bps
    out[root_off:root_off + len(root_dir)] = root_dir
    out[data_off:data_off + len(data)] = data
    return bytes(out)
