"""boot-from-iso's UCS path as the upi-server worker runs it: its own ISO, its own UCS keys.

The worker that builds the node-image ISO also maps it over the KVM, so the ISO
is LINKED from its volume into the KVM's folder, never downloaded — and a
cluster whose worker holds no UCS keys refuses a Cisco server's boot with the
permanent BmcCredentialsMissingError, before anything is asked of UCS.
"""

from __future__ import annotations

import hashlib
import os
from pathlib import Path

import pytest
import respx
from temporalio.testing import ActivityEnvironment

from activities.upi_server import activities
from activities.upi_server.ucs_kvm import fat, iso_prep
from shared.exceptions import BmcCredentialsMissingError
from shared.models.upi_lifecycle import IsoPrepRequest, UcsServiceProfileRef
from tests.test_ucs_kvm_iso_prep import ESP_SECTORS, _fat12_esp, _iso

BASE = "http://isos.test"


@pytest.fixture
def volume(tmp_path: Path, monkeypatch) -> Path:
    """The worker's ISO volume: node-image ISOs at its root, the KVM's copies in a folder."""
    isos = tmp_path / "isos"
    isos.mkdir()
    monkeypatch.setattr(activities._settings, "iso_dir", str(isos))
    monkeypatch.setattr(activities._settings, "iso_base_url", BASE)
    monkeypatch.setattr(activities._settings, "kvm_iso_dir", str(isos / "ucs-kvm"))
    monkeypatch.setattr(activities._settings, "kvm_iso_cache_gb", 1)
    monkeypatch.setattr(activities._settings, "kvm_iso_min_free_gb", 0)
    return isos


async def test_a_worker_without_ucs_keys_refuses_a_cisco_boot(monkeypatch):
    monkeypatch.setattr(activities._settings, "ucsc_host", "")
    monkeypatch.setattr(activities._settings, "ucsm_password", "")
    with pytest.raises(BmcCredentialsMissingError, match="UCSC_HOST, UCSM_PASSWORD"):
        await ActivityEnvironment().run(activities.resolve_ucs_kvm_target,
                                        UcsServiceProfileRef(service_profile="ocp-c220-tlv-07"))


def test_only_a_file_this_worker_serves_is_local(volume: Path):
    (volume / "ocp-c220-tlv-07.iso").write_bytes(b"iso")
    assert activities._local_iso(f"{BASE}/ocp-c220-tlv-07.iso") == str(volume / "ocp-c220-tlv-07.iso")
    assert activities._local_iso(f"{BASE}/missing.iso") is None
    assert activities._local_iso(f"{BASE}/../etc/passwd") is None
    assert activities._local_iso(f"{BASE}/ucs-kvm/x.iso") is None
    assert activities._local_iso("http://elsewhere.test/ocp-c220-tlv-07.iso") is None


@respx.mock  # no route: any HTTP call fails the test
async def test_the_node_image_iso_is_linked_not_downloaded_and_left_as_it_was(volume: Path):
    built = _iso(_fat12_esp())
    node_iso = volume / "ocp-c220-tlv-07.iso"
    node_iso.write_bytes(built)
    request = IsoPrepRequest(iso_url=f"{BASE}/ocp-c220-tlv-07.iso", cache_scope="run-a")

    first = await ActivityEnvironment().run(activities.prepare_ucs_iso, request)
    assert first.remastered and first.sha256 == hashlib.sha256(built).hexdigest()
    assert Path(first.path).parent == volume / "ucs-kvm" and first.path.endswith(".uefi.iso")
    assert node_iso.read_bytes() == built  # nginx still serves the original

    again = await ActivityEnvironment().run(activities.prepare_ucs_iso, request.model_copy(update={"cache_scope": "b"}))
    assert again == first

    # A rebuilt ISO at the same name (another config) is another ISO.
    rebuilt = _iso(_fat12_esp(), volume_id="RHCOS-422B")
    node_iso.write_bytes(rebuilt)
    third = await ActivityEnvironment().run(activities.prepare_ucs_iso, request)
    assert third.path != first.path and third.sha256 == hashlib.sha256(rebuilt).hexdigest()


@respx.mock
async def test_a_mapped_link_and_the_node_image_iso_behind_it_keep_their_mtime(volume: Path):
    node_iso = volume / "ocp-c220-tlv-07.iso"
    node_iso.write_bytes(_iso(fat.build_fat16(ESP_SECTORS, "EFI", [])))
    os.utime(node_iso, (1, 1))
    request = IsoPrepRequest(iso_url=f"{BASE}/ocp-c220-tlv-07.iso", cache_scope="run-a")
    first = await ActivityEnvironment().run(activities.prepare_ucs_iso, request)
    assert not first.remastered and Path(first.path).stat().st_ino == node_iso.stat().st_ino

    iso_prep.touch(first.path)  # the session holding it, and a second run finding it in the cache
    assert await ActivityEnvironment().run(activities.prepare_ucs_iso, request) == first
    assert Path(first.path).stat().st_mtime == node_iso.stat().st_mtime == 1


def test_a_link_shares_the_file_and_a_copy_is_the_fallback(tmp_path: Path, monkeypatch):
    src = tmp_path / "a.iso"
    src.write_bytes(b"x" * 4096)
    iso_prep._link_or_copy(src, tmp_path / "linked.iso")
    assert (tmp_path / "linked.iso").stat().st_ino == src.stat().st_ino

    def no_link(*_):
        raise OSError("cross-device link")

    monkeypatch.setattr(iso_prep.os, "link", no_link)
    iso_prep._link_or_copy(src, tmp_path / "copied.iso")
    assert (tmp_path / "copied.iso").read_bytes() == src.read_bytes()
    assert (tmp_path / "copied.iso").stat().st_ino != src.stat().st_ino
    assert not list(tmp_path.glob("*.part"))
