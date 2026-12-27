"""A STANDALONE server's own BMC login (2026-12-07): the technology module and the two activities.

Every STANDALONE machine has a login of its own, kept as two keys of one Secret
mounted as files (`<server>.username`, `<server>.password`) — read on every call,
so an entry added to the Secret needs no rollout.
"""

from __future__ import annotations

import base64
from pathlib import Path

import pytest
from temporalio.testing import ActivityEnvironment

from activities.server_lifecycle import activities, bmc_credentials
from shared.exceptions import BmcCredentialsMissingError
from shared.models.server_lifecycle import BmcEndpoint, BmhResourceRequest, BondMember

SERVER = "ocp-c200-mtl-five-SA0001"


def _secret(directory: Path, entries: dict[str, str]) -> None:
    """Write keys as the kubelet projects them: one file per key."""
    for key, value in entries.items():
        (directory / key).write_text(value, encoding="utf-8")


def _request(server_name: str = SERVER, bmc_vendor: str = "STANDALONE") -> BmhResourceRequest:
    return BmhResourceRequest(
        server_name=server_name,
        namespace="inventory",
        infra_env="c200-mtl-az1",
        bmc_vendor=bmc_vendor,
        bmc=BmcEndpoint(host="10.11.3.41", host_is_ip=True),
        bond_members=[
            BondMember(logical_name="nic1", mac="3c:ec:ef:00:00:01", port_key="p1"),
            BondMember(logical_name="nic2", mac="3c:ec:ef:00:00:02", port_key="p2"),
        ],
        vlan_id=24,
    )


class TestReadServerLogin:
    def test_the_lowercased_name_is_the_key(self, tmp_path: Path) -> None:
        _secret(tmp_path, {f"{SERVER.lower()}.username": "ADMIN", f"{SERVER.lower()}.password": "s3cr:et"})
        assert bmc_credentials.read_server_login(str(tmp_path), SERVER) == ("ADMIN", "s3cr:et")

    def test_server_scans_spelling_is_accepted_too(self, tmp_path: Path) -> None:
        _secret(tmp_path, {f"{SERVER}.username": "ADMIN", f"{SERVER}.password": "pw"})
        assert bmc_credentials.read_server_login(str(tmp_path), SERVER) == ("ADMIN", "pw")

    def test_the_line_ending_a_file_left_is_dropped_and_nothing_else(self, tmp_path: Path) -> None:
        _secret(tmp_path, {f"{SERVER.lower()}.username": "ADMIN\n", f"{SERVER.lower()}.password": " pw \r\n"})
        assert bmc_credentials.read_server_login(str(tmp_path), SERVER) == ("ADMIN", " pw ")

    @pytest.mark.parametrize(
        "entries",
        [
            {},
            {f"{SERVER.lower()}.username": "ADMIN"},  # half an entry is no login
            {f"{SERVER.lower()}.username": "ADMIN", f"{SERVER.lower()}.password": "\n"},
            {"ocp-other.username": "ADMIN", "ocp-other.password": "pw"},
        ],
    )
    def test_no_complete_entry_is_none(self, tmp_path: Path, entries: dict[str, str]) -> None:
        _secret(tmp_path, entries)
        assert bmc_credentials.read_server_login(str(tmp_path), SERVER) is None

    def test_no_directory_configured_is_none(self) -> None:
        assert bmc_credentials.read_server_login("", SERVER) is None

    @pytest.mark.parametrize("name", ["../etc/passwd", "a/b", "..", "UNDER_SCORE"])
    def test_a_name_that_is_no_kubernetes_name_is_never_a_path(self, tmp_path: Path, name: str) -> None:
        assert bmc_credentials.read_server_login(str(tmp_path), name) is None


class TestTheActivities:
    async def test_check_reports_a_login_configured(self, tmp_path: Path, monkeypatch) -> None:
        _secret(tmp_path, {f"{SERVER.lower()}.username": "ADMIN", f"{SERVER.lower()}.password": "pw"})
        monkeypatch.setattr(activities._settings, "standalone_bmc_credentials_dir", str(tmp_path))
        check = await ActivityEnvironment().run(activities.check_bmc_credentials, _request())
        assert check.configured is True and check.detail == ""

    async def test_check_names_the_keys_to_add_and_never_raises(self, tmp_path: Path, monkeypatch) -> None:
        monkeypatch.setattr(activities._settings, "standalone_bmc_credentials_dir", str(tmp_path))
        check = await ActivityEnvironment().run(activities.check_bmc_credentials, _request())
        assert check.configured is False
        assert f"{SERVER.lower()}.username" in check.detail
        assert f"{SERVER.lower()}.password" in check.detail
        assert str(tmp_path) in check.detail

    async def test_check_without_a_mounted_secret_says_which_chart_value(self, monkeypatch) -> None:
        monkeypatch.setattr(activities._settings, "standalone_bmc_credentials_dir", "")
        check = await ActivityEnvironment().run(activities.check_bmc_credentials, _request())
        assert check.configured is False
        assert "standaloneBmc.credentialsSecret" in check.detail

    async def test_a_vendor_server_still_uses_its_vendors_pair(self, monkeypatch) -> None:
        monkeypatch.setattr(activities._settings, "standalone_bmc_credentials_dir", "")
        check = await ActivityEnvironment().run(
            activities.check_bmc_credentials, _request("ocp-dell-r650-x", bmc_vendor="DELL")
        )
        assert check.configured is True  # tests/conftest.py sets DELL_BMC_*

    async def test_the_secret_create_raises_the_permanent_error_without_a_login(
        self, tmp_path: Path, monkeypatch
    ) -> None:
        monkeypatch.setattr(activities._settings, "standalone_bmc_credentials_dir", str(tmp_path))
        with pytest.raises(BmcCredentialsMissingError, match=r"\.password"):
            await ActivityEnvironment().run(activities.create_bmc_secret, _request())

    async def test_the_secret_is_written_from_the_servers_own_entry(self, tmp_path: Path, monkeypatch) -> None:
        _secret(tmp_path, {f"{SERVER.lower()}.username": "ADMIN", f"{SERVER.lower()}.password": "pw"})
        monkeypatch.setattr(activities._settings, "standalone_bmc_credentials_dir", str(tmp_path))
        written: list[dict] = []

        async def _create(namespace, body):
            written.append(body)
            from shared.models.server_lifecycle import CreatedResource

            return CreatedResource(kind="Secret", name=body["metadata"]["name"], changed=True)

        async def _absent(namespace, name):
            return False

        monkeypatch.setattr(activities.cluster_api, "create_secret_if_absent", _create)
        monkeypatch.setattr(activities.cluster_api, "secret_exists", _absent)
        created = await ActivityEnvironment().run(activities.create_bmc_secret, _request())

        assert created.name == SERVER.lower()
        assert written[0]["data"] == {
            "username": base64.b64encode(b"ADMIN").decode(),
            "password": base64.b64encode(b"pw").decode(),
        }

    async def test_a_secret_under_the_legacy_vendor_name_is_the_servers_own(self, tmp_path: Path, monkeypatch) -> None:
        _secret(tmp_path, {f"{SERVER.lower()}.username": "ADMIN", f"{SERVER.lower()}.password": "pw"})
        monkeypatch.setattr(activities._settings, "standalone_bmc_credentials_dir", str(tmp_path))
        asked: list[str] = []

        async def _exists(namespace, name):
            asked.append(name)
            return True

        async def _never(namespace, body):
            raise AssertionError("a second Secret was written")

        monkeypatch.setattr(activities.cluster_api, "secret_exists", _exists)
        monkeypatch.setattr(activities.cluster_api, "create_secret_if_absent", _never)
        created = await ActivityEnvironment().run(activities.create_bmc_secret, _request())

        assert asked == [f"standalone-cred-{SERVER.lower()}"]
        assert (created.name, created.changed) == (f"standalone-cred-{SERVER.lower()}", False)
