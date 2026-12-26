"""The server-provisioning limb's technology layers, tested with respx and no Temporal.

Mostly CLASSIFICATION and IDEMPOTENCY. The workflow's retry policy is unbounded,
so an error sorted as transient when it is permanent retries forever, and an
activity that is not idempotent does its mutation twice on a retry — for the
iDRAC that means a second pending job refused, or a reboot in the middle of an
apply. Plus the one iDRAC-specific rule: the probe must never send more failed
logins than it has to.
"""

from __future__ import annotations

import json

import httpx
import pytest
import respx
from pydantic import ValidationError

from activities.server_provisioning import idrac, ome, server_namer, server_scan
from shared.exceptions import (
    IdracAuthError,
    IdracError,
    IdracRequestRejectedError,
    OmeAuthError,
    OmeRequestRejectedError,
    ProfileConflictError,
    ServerNamerError,
    ServerNamerRejectedError,
    ServerScanAuthError,
    TemplateNotFoundError,
)
from shared.models.server_provisioning import ServerNameRequest, ServerScanLookup
from shared.settings.server_provisioning import ServerProvisioningActivitySettings

IP = "10.1.2.3"
BASE = f"https://{IP}"
SYSTEM = f"{BASE}{idrac.SYSTEM}"
MANAGER = f"{BASE}{idrac.MANAGER}"
JOBS = f"{BASE}{idrac.JOBS}"
SYSTEM_ATTRS = f"{BASE}{idrac.SYSTEM_ATTRIBUTES}"
ACCOUNT = f"{BASE}{idrac.ROOT_ACCOUNT}"
ACCOUNT_10 = f"{BASE}{idrac.ROOT_ACCOUNT_IDRAC10}"


class TestProbe:
    @respx.mock
    async def test_first_accepting_password_wins_and_stops_the_probe(self):
        route = respx.get(SYSTEM).mock(
            side_effect=[httpx.Response(401), httpx.Response(200, json={})]
        )
        result = await idrac.probe_credentials(IP, "root", ["target", "calvin", "other"])
        assert result.credential == 1
        assert result.rejected == 1
        # The third password is never tried: every extra login risks the block.
        assert route.call_count == 2

    @respx.mock
    async def test_every_rejection_is_reported_not_raised(self):
        respx.get(SYSTEM).mock(return_value=httpx.Response(401))
        result = await idrac.probe_credentials(IP, "root", ["a", "b", "c"])
        assert result.reachable and result.credential is None and result.rejected == 3

    @respx.mock
    async def test_an_unreachable_idrac_ends_the_round_at_once(self):
        route = respx.get(SYSTEM).mock(side_effect=httpx.ConnectError("refused"))
        result = await idrac.probe_credentials(IP, "root", ["a", "b"])
        assert not result.reachable and result.credential is None
        assert route.call_count == 1

    @staticmethod
    def _force_change(message_id: str = "Base.1.18.PasswordChangeRequired") -> httpx.Response:
        return httpx.Response(
            401,
            json={
                "error": {
                    "@Message.ExtendedInfo": [
                        {
                            "MessageId": message_id,
                            "Message": "The password provided for this account must be "
                            "changed before access is granted.",
                        }
                    ]
                }
            },
        )

    @respx.mock
    async def test_force_change_of_password_is_the_right_password_not_a_rejection(self):
        """Dell's FCP refuses a CORRECT password with the same 401 a wrong one
        gets. Counting it as wrong spends the other candidates and trips the
        iDRAC's own block — on a machine that just told us the password."""
        route = respx.get(SYSTEM).mock(side_effect=[httpx.Response(401), self._force_change()])
        result = await idrac.probe_credentials(IP, "root", ["target", "calvin", "other"])

        assert result.reachable and result.credential == 1
        assert result.password_change_required
        assert result.rejected == 1  # the genuine one before it, and no more
        assert route.call_count == 2

    @respx.mock
    async def test_the_registry_version_in_the_message_id_is_not_matched_on(self):
        """`Base.1.18.PasswordChangeRequired` today; a later firmware ships a
        later registry. Matching the whole string would silently stop working."""
        respx.get(SYSTEM).mock(return_value=self._force_change("Base.1.21.PasswordChangeRequired"))
        result = await idrac.probe_credentials(IP, "root", ["calvin"])
        assert result.password_change_required and result.credential == 0

    @respx.mock
    async def test_an_ordinary_401_is_still_a_rejection(self):
        """The detection must not swallow the case it sits next to: a 401
        carrying some other Dell message is a wrong password, as before."""
        respx.get(SYSTEM).mock(return_value=self._force_change("Base.1.18.InsufficientPrivilege"))
        result = await idrac.probe_credentials(IP, "root", ["a", "b"])
        assert result.credential is None and result.rejected == 2
        assert not result.password_change_required

    @respx.mock
    async def test_a_5xx_ends_the_round_without_counting_as_a_rejection(self):
        respx.get(SYSTEM).mock(side_effect=[httpx.Response(401), httpx.Response(503)])
        result = await idrac.probe_credentials(IP, "root", ["a", "b", "c"])
        assert not result.reachable and result.rejected == 1 and "503" in (result.detail or "")


class TestIdentity:
    @respx.mock
    async def test_reads_service_tag_model_and_firmware(self):
        respx.get(SYSTEM).mock(
            return_value=httpx.Response(
                200,
                json={"SKU": "ABC1234", "Model": "PowerEdge R660", "Manufacturer": "Dell Inc.",
                      "BiosVersion": "1.6.6", "PowerState": "On"},
            )
        )
        respx.get(MANAGER).mock(return_value=httpx.Response(200, json={"FirmwareVersion": "7.10.70.00"}))
        identity = await idrac.read_identity(IP, "root", "pw")
        assert (identity.service_tag, identity.model, identity.idrac_firmware) == (
            "ABC1234", "PowerEdge R660", "7.10.70.00"
        )

    @respx.mock
    async def test_a_401_after_the_probe_is_permanent(self):
        respx.get(SYSTEM).mock(return_value=httpx.Response(401))
        with pytest.raises(IdracAuthError):
            await idrac.read_identity(IP, "root", "pw")

    @respx.mock
    async def test_a_5xx_is_transient(self):
        respx.get(SYSTEM).mock(return_value=httpx.Response(500))
        with pytest.raises(IdracError):
            await idrac.read_identity(IP, "root", "pw")


class TestRootPassword:
    """Set over Redfish before OME ever sees the machine, so OME is only handed
    the password root keeps."""

    @respx.mock
    async def test_the_idrac9_account_collection_is_used(self):
        """iDRAC9 keeps accounts under the MANAGER; AccountService is iDRAC10.
        An R660 is 16G, so the whole current fleet is on the first."""
        respx.get(ACCOUNT).mock(return_value=httpx.Response(200, json={"UserName": "root"}))
        patched = respx.patch(ACCOUNT).mock(return_value=httpx.Response(200))
        assert await idrac.set_root_password(IP, "root", "old", "new") is True
        assert json.loads(patched.calls.last.request.content) == {"Password": "new"}

    @respx.mock
    async def test_an_idrac10_machine_falls_back_to_accountservice(self):
        respx.get(ACCOUNT).mock(return_value=httpx.Response(404))
        respx.get(ACCOUNT_10).mock(return_value=httpx.Response(200, json={"UserName": "root"}))
        patched = respx.patch(ACCOUNT_10).mock(return_value=httpx.Response(200))
        assert await idrac.set_root_password(IP, "root", "old", "new") is True
        assert patched.called

    @respx.mock
    async def test_a_retry_after_success_is_not_a_failure(self):
        """The retry authenticates with a password the machine no longer has.
        Rather than spending a rejected login on EVERY run to find out — iDRAC9
        blocks an address after three — the 401 is allowed to happen and only
        then is the target password tried."""
        respx.get(ACCOUNT).mock(return_value=httpx.Response(401))
        respx.get(SYSTEM).mock(return_value=httpx.Response(200, json={}))
        assert await idrac.set_root_password(IP, "root", "old", "new") is False

    @respx.mock
    async def test_force_change_of_password_is_named_not_mistaken_for_a_lost_password(self):
        """Reaching here under FCP means the probe let it through. The 401 on
        the account read must not fall into the retry-after-success path: that
        asks whether the TARGET password works, gets another 401, and reports
        "root's password changed under this run" — wrong, and unactionable."""
        respx.get(ACCOUNT).mock(return_value=TestProbe._force_change())

        with pytest.raises(IdracRequestRejectedError) as info:
            await idrac.set_root_password(IP, "root", "old", "new")

        assert "Force Change of Password" in str(info.value)
        # It names the fix, and it never tried the target password.
        assert "ForceChangePassword" in str(info.value)

    @respx.mock
    async def test_a_credential_that_is_simply_wrong_still_fails(self):
        respx.get(ACCOUNT).mock(return_value=httpx.Response(401))
        respx.get(SYSTEM).mock(return_value=httpx.Response(401))
        with pytest.raises(IdracAuthError):
            await idrac.set_root_password(IP, "root", "old", "new")

    @respx.mock
    async def test_a_slot_2_that_is_not_root_is_refused(self):
        """Changing the wrong account is how OME loses a server for good."""
        respx.get(ACCOUNT).mock(return_value=httpx.Response(200, json={"UserName": "ome-svc"}))
        patched = respx.patch(ACCOUNT).mock(return_value=httpx.Response(200))
        with pytest.raises(IdracRequestRejectedError):
            await idrac.set_root_password(IP, "root", "old", "new")
        assert not patched.called


class TestOsHostname:
    """The factory hostname (`Miniwinpc`) that hides a machine's address in OME."""

    @respx.mock
    async def test_a_factory_hostname_is_blanked(self):
        """Written as the SYSTEM ATTRIBUTE racadm sets, not the standard
        ComputerSystem property — Dell fills that one from the OS via iSM."""
        respx.get(SYSTEM).mock(return_value=httpx.Response(200, json={"HostName": "Miniwinpc"}))
        patched = respx.patch(SYSTEM_ATTRS).mock(return_value=httpx.Response(200))
        assert await idrac.clear_os_hostname(IP, "root", "pw") is True
        assert json.loads(patched.calls.last.request.content) == {
            "Attributes": {"ServerOS.1.HostName": ""}
        }

    @respx.mock
    async def test_an_already_blank_machine_is_never_written_to(self):
        """Idempotence: a re-run must not PATCH a machine that is already right."""
        respx.get(SYSTEM).mock(return_value=httpx.Response(200, json={"HostName": ""}))
        patched = respx.patch(SYSTEM_ATTRS).mock(return_value=httpx.Response(200))
        assert await idrac.clear_os_hostname(IP, "root", "pw") is False
        assert not patched.called

    @respx.mock
    async def test_whitespace_counts_as_blank(self):
        respx.get(SYSTEM).mock(return_value=httpx.Response(200, json={"HostName": "   "}))
        patched = respx.patch(SYSTEM_ATTRS).mock(return_value=httpx.Response(200))
        assert await idrac.clear_os_hostname(IP, "root", "pw") is False
        assert not patched.called


REGISTRY = f"{BASE}{idrac.BIOS_REGISTRY}"
BIOS = f"{BASE}{idrac.BIOS}"
BIOS_SETTINGS = f"{BASE}{idrac.BIOS_SETTINGS}"

_REGISTRY_BODY = {"RegistryEntries": {"Attributes": [
    {"AttributeName": "SysProfile", "DisplayName": "System Profile", "ReadOnly": False,
     "Value": [{"ValueName": "PerfOptimized", "ValueDisplayName": "Performance Optimized"}]},
    {"AttributeName": "SysMemSize", "DisplayName": "System Memory Size", "ReadOnly": True, "Value": []},
]}}


class TestBiosComparison:
    """The BIOS attribute registry is the only bridge between OME's display
    names and the names Redfish accepts, so getting it wrong means either
    silently skipping a setting or PATCHing one that does not exist."""

    def _registry(self) -> None:
        respx.get(REGISTRY).mock(return_value=httpx.Response(200, json=_REGISTRY_BODY))

    @respx.mock
    async def test_a_display_name_resolves_to_its_redfish_attribute(self):
        self._registry()
        respx.get(BIOS).mock(return_value=httpx.Response(200, json={"Attributes": {"SysProfile": "Custom"}}))
        [compared] = await idrac.compare_bios(IP, "root", "pw", {"System Profile": "PerfOptimized"})
        assert (compared.attribute_name, compared.actual, compared.intended) == (
            "SysProfile", "Custom", "PerfOptimized"
        )
        assert compared.drifted

    @respx.mock
    async def test_a_value_given_by_its_display_name_is_translated(self):
        """OME may report either the value name or its display name; only the
        value NAME is what Redfish stores, so comparing the raw strings would
        report drift on a machine that is already correct."""
        self._registry()
        respx.get(BIOS).mock(
            return_value=httpx.Response(200, json={"Attributes": {"SysProfile": "PerfOptimized"}})
        )
        [compared] = await idrac.compare_bios(
            IP, "root", "pw", {"System Profile": "Performance Optimized"}
        )
        assert compared.intended == "PerfOptimized" and not compared.drifted

    @respx.mock
    async def test_an_attribute_the_registry_does_not_know_is_reported_not_dropped(self):
        """A template built for another firmware names attributes this machine
        does not have. Dropping them silently would read as 'verified'."""
        self._registry()
        respx.get(BIOS).mock(return_value=httpx.Response(200, json={"Attributes": {}}))
        [compared] = await idrac.compare_bios(IP, "root", "pw", {"Some New Knob": "On"})
        assert compared.attribute_name is None and not compared.drifted and not compared.verifiable

    @respx.mock
    async def test_a_read_only_attribute_is_never_drift(self):
        self._registry()
        respx.get(BIOS).mock(return_value=httpx.Response(200, json={"Attributes": {"SysMemSize": "1024 GB"}}))
        [compared] = await idrac.compare_bios(IP, "root", "pw", {"System Memory Size": "512 GB"})
        assert compared.read_only and not compared.drifted


    @respx.mock
    async def test_a_display_name_several_attributes_share_is_never_compared(self):
        """An R660 repeats "Interface" once per PXE device (and ~50 other names).
        Taking the first entry compared — and would have remediated — the wrong
        device's setting, even against the template's own source machine."""
        respx.get(REGISTRY).mock(return_value=httpx.Response(200, json={"RegistryEntries": {"Attributes": [
            {"AttributeName": "PxeDev1Interface", "DisplayName": "Interface", "ReadOnly": False},
            {"AttributeName": "PxeDev2Interface", "DisplayName": "Interface", "ReadOnly": False},
        ]}}))
        respx.get(BIOS).mock(return_value=httpx.Response(200, json={"Attributes": {
            "PxeDev1Interface": "NIC.Embedded.1-1-1", "PxeDev2Interface": "NIC.Integrated.1-1-1"}}))
        [compared] = await idrac.compare_bios(IP, "root", "pw", {"Interface": "NIC.Integrated.1-1-1"})
        assert compared.ambiguous and compared.attribute_name is None
        assert not compared.verifiable and not compared.drifted

    @respx.mock
    async def test_a_write_only_attribute_is_never_drift(self):
        """BIOS passwords read back as null: compared, they would drift forever
        and the remediation would write the template's value into a password."""
        respx.get(REGISTRY).mock(return_value=httpx.Response(200, json={"RegistryEntries": {"Attributes": [
            {"AttributeName": "SetupPassword", "DisplayName": "Setup Password", "ReadOnly": False,
             "WriteOnly": True, "Type": "Password"},
        ]}}))
        respx.get(BIOS).mock(return_value=httpx.Response(200, json={"Attributes": {"SetupPassword": None}}))
        [compared] = await idrac.compare_bios(IP, "root", "pw", {"Setup Password": "******"})
        assert compared.write_only and compared.attribute_name == "SetupPassword"
        assert not compared.verifiable and not compared.drifted

class TestStageBios:
    @respx.mock
    async def test_one_patch_stages_the_values_and_creates_the_job(self):
        """Dell's shape: the SettingsApplyTime is what makes the iDRAC create
        the config job, and the job comes back in the Location header. Patching
        attributes alone leaves pending values with nothing to apply them."""
        respx.get(JOBS).mock(return_value=httpx.Response(200, json={"Members": []}))
        patched = respx.patch(BIOS_SETTINGS).mock(
            return_value=httpx.Response(202, headers={"Location": f"{idrac.JOBS}/JID_555"})
        )
        assert await idrac.stage_bios_attributes(IP, "root", "pw", {"SysProfile": "PerfOptimized"}) == "JID_555"
        assert json.loads(patched.calls.last.request.content) == {
            "@Redfish.SettingsApplyTime": {"ApplyTime": "OnReset"},
            "Attributes": {"SysProfile": "PerfOptimized"},
        }

    @respx.mock
    async def test_a_retry_reuses_the_pending_job_instead_of_queueing_a_second(self):
        """An iDRAC holds one pending configuration job per controller, so a
        second would be refused — the same rule stage_storage follows."""
        respx.get(JOBS).mock(return_value=httpx.Response(200, json={"Members": [
            {"Id": "JID_111", "Name": "Configure: BIOS.Setup.1-1", "JobState": "Scheduled"},
        ]}))
        patched = respx.patch(BIOS_SETTINGS).mock(return_value=httpx.Response(202))
        assert await idrac.stage_bios_attributes(IP, "root", "pw", {"SysProfile": "X"}) == "JID_111"
        assert not patched.called


BOSS = "AHCI.SL.6-1"
PERC = "RAID.SL.3-1"
BOSS_DRIVES = [f"{idrac.SYSTEM}/Storage/{BOSS}/Drives/Disk.Direct.{n}:{BOSS}" for n in (0, 1)]
PERC_DRIVES = [f"{idrac.SYSTEM}/Storage/{PERC}/Drives/Disk.Bay.{n}:Enclosure.Internal.0-1:{PERC}" for n in (0, 1)]


class TestStorageLayout:
    @respx.mock
    async def test_reads_controllers_drives_status_and_volumes(self):
        storage = f"{idrac.SYSTEM}/Storage"
        respx.get(f"{BASE}{storage}").mock(
            return_value=httpx.Response(200, json={"Members": [{"@odata.id": f"{storage}/{BOSS}"}, {"@odata.id": f"{storage}/{PERC}"}]})
        )
        respx.get(f"{BASE}{storage}/{BOSS}").mock(
            return_value=httpx.Response(200, json={
                "Id": BOSS, "Name": "BOSS-N1 Monolithic",
                "Drives": [{"@odata.id": d} for d in BOSS_DRIVES],
                "Volumes": {"@odata.id": f"{storage}/{BOSS}/Volumes"},
            })
        )
        respx.get(f"{BASE}{storage}/{BOSS}/Volumes").mock(return_value=httpx.Response(200, json={"Members": []}))
        respx.get(f"{BASE}{storage}/{PERC}").mock(
            return_value=httpx.Response(200, json={
                "Id": PERC, "Name": "PERC H755 Front",
                "Drives": [{"@odata.id": d} for d in PERC_DRIVES],
                "Volumes": {"@odata.id": f"{storage}/{PERC}/Volumes"},
            })
        )
        respx.get(f"{BASE}{storage}/{PERC}/Volumes").mock(return_value=httpx.Response(404))
        for drive in BOSS_DRIVES + PERC_DRIVES[:1]:
            respx.get(f"{BASE}{drive}").mock(
                return_value=httpx.Response(200, json={"Oem": {"Dell": {"DellPhysicalDisk": {"RaidStatus": "Ready"}}}})
            )
        # An NVMe drive reports its RaidStatus under DellPCIeSSD instead.
        respx.get(f"{BASE}{PERC_DRIVES[1]}").mock(
            return_value=httpx.Response(200, json={"Oem": {"Dell": {"DellPCIeSSD": {"RaidStatus": "Ready"}}}})
        )
        layout = await idrac.read_storage(IP, "root", "pw")
        assert [c.id for c in layout.controllers] == [BOSS, PERC]
        assert layout.controllers[0].name == "BOSS-N1 Monolithic"
        assert all(d.raid_status == "Ready" for c in layout.controllers for d in c.drives)
        assert layout.controllers[1].volumes == []


def _jobs(*members: dict) -> httpx.Response:
    return httpx.Response(200, json={"Members": list(members)})


def _boss_supports(*raid_types: str) -> None:
    respx.get(f"{BASE}{idrac.SYSTEM}/Storage/{BOSS}").mock(
        return_value=httpx.Response(200, json={"Id": BOSS, "StorageControllers": [{"SupportedRAIDTypes": list(raid_types)}]})
    )


class TestStageStorage:
    @respx.mock
    async def test_stages_the_mirror_and_the_conversion_as_two_jobs(self):
        respx.get(url__startswith=JOBS).mock(return_value=_jobs())
        _boss_supports("RAID0", "RAID1")
        volume = respx.post(f"{BASE}{idrac.SYSTEM}/Storage/{BOSS}/Volumes").mock(
            return_value=httpx.Response(202, headers={"Location": f"{idrac.JOBS}/JID_1"})
        )
        convert = respx.post(url__startswith=f"{BASE}{idrac.SYSTEM}/Oem/Dell").mock(
            return_value=httpx.Response(202, headers={"Location": f"{idrac.JOBS}/JID_2"})
        )
        job_ids = await idrac.stage_storage(IP, "root", "pw", BOSS, BOSS_DRIVES, PERC_DRIVES)
        assert job_ids == ["JID_1", "JID_2"]
        body = json.loads(volume.calls.last.request.content)
        assert body["RAIDType"] == "RAID1" and body["@Redfish.OperationApplyTime"] == "OnReset"
        assert len(body["Drives"]) == 2
        assert json.loads(convert.calls.last.request.content) == {
            "PDArray": [d.rsplit("/", 1)[-1] for d in PERC_DRIVES]
        }

    @respx.mock
    async def test_a_controller_without_raid1_is_refused_before_posting(self):
        respx.get(url__startswith=JOBS).mock(return_value=_jobs())
        _boss_supports("RAID0")
        post = respx.post(url__startswith=BASE).mock(return_value=httpx.Response(202))
        with pytest.raises(IdracRequestRejectedError, match="does not support RAID1"):
            await idrac.stage_storage(IP, "root", "pw", BOSS, BOSS_DRIVES, [])
        assert post.call_count == 0

    @respx.mock
    async def test_a_job_named_for_another_controller_is_not_reused(self):
        respx.get(url__startswith=JOBS).mock(
            return_value=_jobs({"Id": "JID_9", "Name": f"Configure: {BOSS}-2", "JobState": "Scheduled"})
        )
        _boss_supports("RAID1")
        respx.post(f"{BASE}{idrac.SYSTEM}/Storage/{BOSS}/Volumes").mock(
            return_value=httpx.Response(202, headers={"Location": f"{idrac.JOBS}/JID_1"})
        )
        assert await idrac.stage_storage(IP, "root", "pw", BOSS, BOSS_DRIVES, []) == ["JID_1"]

    @respx.mock
    async def test_a_retry_reuses_the_pending_jobs_instead_of_staging_twice(self):
        respx.get(url__startswith=JOBS).mock(
            return_value=_jobs(
                {"Id": "JID_1", "Name": f"Configure: {BOSS}", "JobState": "Scheduled"},
                {"Id": "JID_2", "Name": f"Configure: {PERC}", "JobState": "Scheduled"},
                {"Id": "JID_0", "Name": f"Configure: {PERC}", "JobState": "Completed"},
            )
        )
        posts = respx.post(url__startswith=BASE).mock(return_value=httpx.Response(500))
        job_ids = await idrac.stage_storage(IP, "root", "pw", BOSS, BOSS_DRIVES, PERC_DRIVES)
        assert job_ids == ["JID_1", "JID_2"]
        assert posts.call_count == 0

    @respx.mock
    async def test_a_refused_request_is_permanent_and_carries_the_idrac_message(self):
        respx.get(url__startswith=JOBS).mock(return_value=_jobs())
        _boss_supports("RAID1")
        respx.post(f"{BASE}{idrac.SYSTEM}/Storage/{BOSS}/Volumes").mock(
            return_value=httpx.Response(
                400, json={"error": {"@Message.ExtendedInfo": [{"Message": "RAID level not supported"}]}}
            )
        )
        with pytest.raises(IdracRequestRejectedError, match="RAID level not supported"):
            await idrac.stage_storage(IP, "root", "pw", BOSS, BOSS_DRIVES, [])

    @respx.mock
    async def test_an_accepted_request_without_a_job_is_refused(self):
        respx.get(url__startswith=JOBS).mock(return_value=_jobs())
        _boss_supports("RAID1")
        respx.post(f"{BASE}{idrac.SYSTEM}/Storage/{BOSS}/Volumes").mock(return_value=httpx.Response(202))
        with pytest.raises(IdracRequestRejectedError, match="no job"):
            await idrac.stage_storage(IP, "root", "pw", BOSS, BOSS_DRIVES, [])


class TestApplyStaged:
    @respx.mock
    async def test_resets_while_a_job_waits_for_it(self):
        respx.get(f"{JOBS}/JID_1").mock(return_value=httpx.Response(200, json={"JobState": "Scheduled"}))
        respx.get(SYSTEM).mock(return_value=httpx.Response(200, json={"PowerState": "On"}))
        reset = respx.post(f"{BASE}{idrac.SYSTEM}/Actions/ComputerSystem.Reset").mock(
            return_value=httpx.Response(204)
        )
        result = await idrac.apply_staged(IP, "root", "pw", ["JID_1"])
        assert result.rebooted and result.reset_type == "ForceRestart"
        assert json.loads(reset.calls.last.request.content) == {"ResetType": "ForceRestart"}

    @respx.mock
    async def test_a_powered_off_machine_is_powered_on(self):
        respx.get(f"{JOBS}/JID_1").mock(return_value=httpx.Response(200, json={"JobState": "Scheduled"}))
        respx.get(SYSTEM).mock(return_value=httpx.Response(200, json={"PowerState": "Off"}))
        respx.post(f"{BASE}{idrac.SYSTEM}/Actions/ComputerSystem.Reset").mock(return_value=httpx.Response(204))
        assert (await idrac.apply_staged(IP, "root", "pw", ["JID_1"])).reset_type == "On"

    @respx.mock
    async def test_never_resets_once_every_job_has_run(self):
        respx.get(f"{JOBS}/JID_1").mock(return_value=httpx.Response(200, json={"JobState": "Completed"}))
        reset = respx.post(url__startswith=BASE).mock(return_value=httpx.Response(204))
        result = await idrac.apply_staged(IP, "root", "pw", ["JID_1"])
        assert not result.rebooted
        assert reset.call_count == 0

    @respx.mock
    async def test_never_resets_under_a_running_realtime_job(self):
        respx.get(f"{JOBS}/JID_1").mock(return_value=httpx.Response(200, json={"JobState": "Scheduled"}))
        respx.get(f"{JOBS}/JID_2").mock(
            return_value=httpx.Response(200, json={"JobState": "Running", "JobType": "RealTimeNoRebootConfiguration"})
        )
        reset = respx.post(url__startswith=BASE).mock(return_value=httpx.Response(204))
        with pytest.raises(IdracError, match="JID_2 Running"):
            await idrac.apply_staged(IP, "root", "pw", ["JID_1", "JID_2"])
        assert reset.call_count == 0


OME = "https://ome.test"
API = f"{OME}/api"


def _login() -> None:
    respx.post(f"{API}/SessionService/Sessions").mock(
        return_value=httpx.Response(201, headers={"X-Auth-Token": "tok"}, json={"Id": "s1"})
    )
    respx.delete(url__startswith=f"{API}/SessionService/Sessions(").mock(return_value=httpx.Response(204))


class TestOme:
    @respx.mock
    async def test_bad_ome_credentials_are_permanent(self):
        respx.post(f"{API}/SessionService/Sessions").mock(return_value=httpx.Response(401))
        with pytest.raises(OmeAuthError):
            async with ome.session(OME, "u", "p"):
                pass

    @respx.mock
    async def test_find_device_compares_the_service_tag_exactly(self):
        _login()
        respx.get(url__startswith=f"{API}/DeviceService/Devices").mock(
            return_value=httpx.Response(200, json={"value": [
                {"Id": 1, "DeviceServiceTag": "ABC12345"},
                {"Id": 2, "DeviceServiceTag": "abc1234", "DeviceName": "idrac-x"},
            ]})
        )
        async with ome.session(OME, "u", "p") as client:
            device = await ome.find_device(client, "ABC1234")
        assert device.found and device.device_id == 2

    @respx.mock
    async def test_discovery_reuses_a_group_of_the_same_name(self):
        _login()
        respx.get(f"{API}/DiscoveryConfigService/DiscoveryConfigGroups").mock(
            return_value=httpx.Response(200, json={"value": [
                {"DiscoveryConfigGroupName": "provision-ABC1234-discover-abcd",
                 "DiscoveryConfigTaskParam": [{"TaskId": 77}]},
            ]})
        )
        create = respx.post(f"{API}/DiscoveryConfigService/DiscoveryConfigGroups").mock(
            return_value=httpx.Response(500)
        )
        async with ome.session(OME, "u", "p") as client:
            job = await ome.start_discovery(client, "provision-ABC1234-discover-abcd", IP, "root", "pw")
        assert job == 77 and create.call_count == 0

    @respx.mock
    async def test_discovery_finds_its_job_by_name_when_the_group_listing_omits_it(self):
        # OME 4.8.0 lists groups without DiscoveryConfigTaskParam; a retry after a
        # lost POST answer must find the job, not create a second group.
        _login()
        respx.get(f"{API}/DiscoveryConfigService/DiscoveryConfigGroups").mock(
            return_value=httpx.Response(200, json={"value": [
                {"DiscoveryConfigGroupId": 3, "DiscoveryConfigGroupName": "provision-ABC1234-discover-abcd"},
            ]})
        )
        respx.get(f"{API}/DiscoveryConfigService/Jobs").mock(
            return_value=httpx.Response(200, json={"value": [
                {"JobId": 76, "JobName": "another-group"},
                {"JobId": 79, "JobName": "provision-ABC1234-discover-abcd", "JobStatusId": 2050},
            ]})
        )
        create = respx.post(f"{API}/DiscoveryConfigService/DiscoveryConfigGroups").mock(
            return_value=httpx.Response(500)
        )
        async with ome.session(OME, "u", "p") as client:
            job = await ome.start_discovery(client, "provision-ABC1234-discover-abcd", IP, "root", "pw")
        assert job == 79 and create.call_count == 0

    @respx.mock
    async def test_discovery_sends_the_idrac_and_its_root_credential(self):
        _login()
        respx.get(f"{API}/DiscoveryConfigService/DiscoveryConfigGroups").mock(
            return_value=httpx.Response(200, json={"value": []})
        )
        respx.get(f"{API}/DiscoveryConfigService/ProtocolToDeviceType").mock(
            return_value=httpx.Response(200, json={"value": [
                {"DeviceTypeId": 1000, "DeviceTypeName": "SERVER", "ProtocolName": "WSMAN"},
                {"DeviceTypeId": 2000, "DeviceTypeName": "CHASSIS", "ProtocolName": "WSMAN"},
            ]})
        )
        create = respx.post(f"{API}/DiscoveryConfigService/DiscoveryConfigGroups").mock(
            return_value=httpx.Response(201, json={"DiscoveryConfigTaskParam": [{"TaskId": 78}]})
        )
        async with ome.session(OME, "u", "p") as client:
            assert await ome.start_discovery(client, "g", IP, "root", "pw") == 78
        body = json.loads(create.calls.last.request.content)
        model = body["DiscoveryConfigModels"][0]
        assert model["DiscoveryConfigTargets"] == [{"NetworkAddressDetail": IP}]
        assert model["DeviceType"] == [1000]
        profile = json.loads(model["ConnectionProfile"])
        # Dell's get_connection_profile: WS-Man, duplicated as REDFISH "as in GUI".
        assert [c["type"] for c in profile["credentials"]] == ["WSMAN", "REDFISH"]
        credentials = profile["credentials"][0]["credentials"]
        assert (credentials["username"], credentials["password"]) == ("root", "pw")

    @pytest.mark.parametrize(
        ("status_id", "finished", "succeeded"),
        [(2050, False, False), (2060, True, True), (2070, True, False), (2090, True, False), (2101, True, False)],
    )
    @respx.mock
    async def test_job_status_is_interpreted_on_the_limb(self, status_id, finished, succeeded):
        _login()
        respx.get(f"{API}/JobService/Jobs(5)").mock(
            return_value=httpx.Response(200, json={"LastRunStatus": {"Id": status_id, "Name": "x"}})
        )
        async with ome.session(OME, "u", "p") as client:
            state = await ome.get_job(client, 5)
        assert (state.finished, state.succeeded) == (finished, succeeded)

    @respx.mock
    async def test_a_missing_template_is_permanent(self):
        _login()
        respx.get(url__startswith=f"{API}/TemplateService/Templates").mock(
            return_value=httpx.Response(200, json={"value": []})
        )
        async with ome.session(OME, "u", "p") as client:
            with pytest.raises(TemplateNotFoundError):
                await ome.find_template_id(client, "ocp-r660")

    @respx.mock
    async def test_a_deployed_template_returns_its_own_deployment_job(self):
        _login()
        respx.get(url__startswith=f"{API}/ProfileService/Profiles").mock(
            return_value=httpx.Response(200, json={"value": [
                {"Id": 9, "TargetId": 2, "ProfileName": "p", "TemplateId": 3, "TemplateName": "ocp-r660",
                 "ProfileState": 4, "DeploymentTaskId": 555}
            ]})
        )
        deploy = respx.post(url__startswith=f"{API}/TemplateService/Actions").mock(return_value=httpx.Response(500))
        async with ome.session(OME, "u", "p") as client:
            assert await ome.deploy_template(client, 3, "ocp-r660", 2) == 555
        assert deploy.call_count == 0

    @respx.mock
    async def test_an_unassigned_profile_does_not_count(self):
        _login()
        respx.get(url__startswith=f"{API}/ProfileService/Profiles").mock(
            return_value=httpx.Response(200, json={"value": [
                {"Id": 9, "TargetId": 2, "TemplateId": 99, "ProfileState": 0}
            ]})
        )
        respx.post(f"{API}/TemplateService/Actions/TemplateService.Deploy").mock(
            return_value=httpx.Response(200, json=4243)
        )
        async with ome.session(OME, "u", "p") as client:
            assert await ome.deploy_template(client, 3, "ocp-r660", 2) == 4243

    @respx.mock
    async def test_a_profile_from_another_template_is_never_overwritten(self):
        _login()
        respx.get(url__startswith=f"{API}/ProfileService/Profiles").mock(
            return_value=httpx.Response(200, json={"value": [
                {"Id": 9, "TargetId": 2, "ProfileName": "p", "TemplateId": 99, "TemplateName": "hand-made",
                 "ProfileState": 4}
            ]})
        )
        async with ome.session(OME, "u", "p") as client:
            with pytest.raises(ProfileConflictError):
                await ome.deploy_template(client, 3, "ocp-r660", 2)

    @respx.mock
    async def test_the_profile_is_found_without_a_server_side_filter(self):
        # OME 4.8.0 answers `$filter=TargetId eq <n>` with 501, so the limb reads
        # every page and matches TargetId itself.
        _login()
        route = respx.get(url__startswith=f"{API}/ProfileService/Profiles").mock(
            return_value=httpx.Response(200, json={"value": [
                {"Id": 8, "TargetId": 1, "ProfileName": "other", "ProfileState": 4},
                {"Id": 9, "TargetId": 2, "ProfileName": "mine", "TemplateId": 3, "ProfileState": 4},
            ]})
        )
        async with ome.session(OME, "u", "p") as client:
            profile = await ome.device_profile(client, 2)
        assert profile.found and profile.profile_name == "mine"
        assert "$filter" not in str(route.calls.last.request.url)

    @respx.mock
    async def test_a_request_ome_does_not_implement_is_permanent(self):
        # A 501 cannot change on retry; retried, it would hang the run forever.
        _login()
        respx.get(url__startswith=f"{API}/ProfileService/Profiles").mock(
            return_value=httpx.Response(501, json={"error": {"@Message.ExtendedInfo": [
                {"Message": "not implemented", "MessageId": "CGEN1006"}]}})
        )
        async with ome.session(OME, "u", "p") as client:
            with pytest.raises(OmeRequestRejectedError, match="501"):
                await ome.device_profile(client, 2)

    @respx.mock
    async def test_deploy_returns_the_job_ome_answers_with(self):
        _login()
        respx.get(url__startswith=f"{API}/ProfileService/Profiles").mock(
            return_value=httpx.Response(200, json={"value": []})
        )
        deploy = respx.post(f"{API}/TemplateService/Actions/TemplateService.Deploy").mock(
            return_value=httpx.Response(200, json=4242)
        )
        async with ome.session(OME, "u", "p") as client:
            assert await ome.deploy_template(client, 3, "ocp-r660", 2) == 4242
        body = json.loads(deploy.calls.last.request.content)
        assert body["Id"] == 3 and body["TargetIds"] == [2]

    @respx.mock
    async def test_a_refused_request_is_permanent(self):
        _login()
        respx.get(url__startswith=f"{API}/ProfileService/Profiles").mock(
            return_value=httpx.Response(200, json={"value": []})
        )
        respx.post(f"{API}/TemplateService/Actions/TemplateService.Deploy").mock(
            return_value=httpx.Response(400, json={"error": {"message": "bad target"}})
        )
        async with ome.session(OME, "u", "p") as client:
            with pytest.raises(OmeRequestRejectedError, match="bad target"):
                await ome.deploy_template(client, 3, "ocp-r660", 2)


SS = "http://server-scan.test/api/v1"


def _server(server_id: str, name: str, serial: str, state: str = "AVAILABLE", cluster: str | None = None) -> dict:
    return {
        "id": server_id,
        "name": name,
        "identity": {"serial": serial},
        "health": {"overall": "HEALTHY"},
        "reachable": True,
        "openshift": {"lifecycle_state": state, "cluster_name": cluster},
    }


class TestTemplateAttributes:
    """OME reports nested AttributeGroups; the walker flattens them the way
    Dell's own ome_template.py recurse_subattr_list does."""

    @respx.mock
    async def test_nested_groups_are_flattened_with_their_display_path(self):
        _login()
        respx.get(f"{API}/TemplateService/Templates(25)/AttributeDetails").mock(
            return_value=httpx.Response(200, json={"AttributeGroups": [
                {"DisplayName": "iDRAC", "SubAttributeGroups": [
                    {"DisplayName": "IPv4 Information", "SubAttributeGroups": [], "Attributes": [
                        {"AttributeId": 7, "DisplayName": "Address", "Value": "10.0.0.5", "IsIgnored": False},
                    ]},
                ]},
                {"DisplayName": "BIOS", "SubAttributeGroups": [
                    {"DisplayName": "Boot Settings", "SubAttributeGroups": [], "Attributes": [
                        {"AttributeId": 8, "DisplayName": "Boot Mode", "Value": "Uefi", "IsIgnored": True},
                    ]},
                ]},
            ]})
        )
        async with ome.session(OME, "u", "p") as client:
            attributes = await ome.template_attributes(client, 25)
        assert [(a.group, a.name, a.is_ignored) for a in attributes] == [
            ("iDRAC,IPv4 Information", "Address", False),
            ("BIOS,Boot Settings", "Boot Mode", True),
        ]
        assert attributes[0].describe() == "iDRAC,IPv4 Information,Address"

    @respx.mock
    async def test_a_group_with_no_subgroups_carries_its_attributes_directly(self):
        _login()
        respx.get(f"{API}/TemplateService/Templates(25)/AttributeDetails").mock(
            return_value=httpx.Response(200, json={"AttributeGroups": [
                {"DisplayName": "System", "SubAttributeGroups": [], "Attributes": [
                    {"AttributeId": 1, "DisplayName": "Asset Tag", "Value": None, "IsIgnored": False},
                ]},
            ]})
        )
        async with ome.session(OME, "u", "p") as client:
            attributes = await ome.template_attributes(client, 25)
        assert [(a.group, a.name, a.value) for a in attributes] == [("System", "Asset Tag", None)]

    @respx.mock
    async def test_a_template_with_no_attributes_reads_as_empty(self):
        _login()
        respx.get(f"{API}/TemplateService/Templates(25)/AttributeDetails").mock(
            return_value=httpx.Response(200, json={})
        )
        async with ome.session(OME, "u", "p") as client:
            assert await ome.template_attributes(client, 25) == []


class TestServerScan:
    NAME = "ocp-c200-mtl-israel-abc1234"

    def _mock(self, *servers: dict) -> None:
        respx.get(f"{SS}/servers").mock(
            return_value=httpx.Response(200, json={"items": [{"id": s["id"]} for s in servers]})
        )
        for s in servers:
            respx.get(f"{SS}/servers/{s['id']}").mock(return_value=httpx.Response(200, json=s))

    @respx.mock
    async def test_an_available_machine_is_not_claimed(self):
        self._mock(_server("s1", self.NAME, "ABC1234"))
        state = await server_scan.lookup(SS, "", ServerScanLookup(service_tag="ABC1234"))
        assert state.claimed_by is None and state.name == self.NAME

    @respx.mock
    async def test_a_prefix_hit_with_another_serial_cannot_claim_this_machine(self):
        """`?search=` matches by token PREFIX, so ABC1234 also returns ABC12345.

        The serial is re-checked exactly against the detail document; without
        that, a neighbouring machine being installed would refuse a run for a
        server that is perfectly free.
        """
        self._mock(_server("s1", self.NAME, "ABC12345", "INSTALLED", "ocp4-prod"))
        state = await server_scan.lookup(SS, "", ServerScanLookup(service_tag="ABC1234"))
        assert state.claimed_by is None and state.name is None

    @respx.mock
    async def test_a_server_in_use_is_reported_as_claimed(self):
        self._mock(_server("s1", self.NAME, "ABC1234", "INSTALLED", "ocp4-prod"))
        state = await server_scan.lookup(SS, "", ServerScanLookup(service_tag="ABC1234"))
        assert state.claimed_by == "INSTALLED ocp4-prod"

    @respx.mock
    async def test_bad_token_is_permanent(self):
        respx.get(f"{SS}/servers").mock(return_value=httpx.Response(403))
        with pytest.raises(ServerScanAuthError):
            await server_scan.lookup(SS, "t", ServerScanLookup(service_tag="ABC1234"))


NAMER = "https://namer.test/rename"
NAME_REQUEST = ServerNameRequest(service_tag="ABC1234", ome_device_id=2, site="israel", idrac_ip=IP)


class TestNamer:
    @respx.mock
    async def test_sends_what_the_workflow_knows(self):
        route = respx.post(NAMER).mock(return_value=httpx.Response(200))
        await server_namer.request_name(NAMER, "tok", NAME_REQUEST)
        assert json.loads(route.calls.last.request.content)["service_tag"] == "ABC1234"
        assert route.calls.last.request.headers["Authorization"] == "Bearer tok"

    @respx.mock
    async def test_4xx_is_permanent_5xx_is_retried(self):
        respx.post(NAMER).mock(side_effect=[httpx.Response(422), httpx.Response(503)])
        with pytest.raises(ServerNamerRejectedError):
            await server_namer.request_name(NAMER, "", NAME_REQUEST)
        with pytest.raises(ServerNamerError):
            await server_namer.request_name(NAMER, "", NAME_REQUEST)


class TestSettings:
    def test_candidates_are_the_target_then_the_factory_passwords(self):
        settings = ServerProvisioningActivitySettings()
        assert settings.idrac_root_passwords == ["target-pass", "factory-a", "factory-b"]

    def test_the_target_is_not_tried_twice(self, monkeypatch):
        monkeypatch.setenv("IDRAC_FACTORY_PASSWORDS", '["target-pass", "calvin"]')
        assert ServerProvisioningActivitySettings().idrac_root_passwords == ["target-pass", "calvin"]

    def test_a_third_factory_password_is_refused(self, monkeypatch):
        monkeypatch.setenv("IDRAC_FACTORY_PASSWORDS", '["a", "b", "c"]')
        with pytest.raises(ValidationError, match="at most 2"):
            ServerProvisioningActivitySettings()

    def test_ome_must_be_https(self, monkeypatch):
        monkeypatch.setenv("OME_URL", "http://ome.test")
        with pytest.raises(ValidationError, match="https"):
            ServerProvisioningActivitySettings()

    def test_templates_must_name_something(self, monkeypatch):
        monkeypatch.setenv("DELL_TEMPLATES", '{"PowerEdge R660": {}}')
        with pytest.raises(ValidationError):
            ServerProvisioningActivitySettings()
