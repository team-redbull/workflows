"""power_on_server and the Redfish client under it — remove-server-from-mce's last step.

Mostly CLASSIFICATION, for the reason test_server_lifecycle_limb.py gives: the
workflow retries without bound, so a status sorted into the wrong bucket does not
fail a run, it retries. The activity is driven with server-scan and the iDRAC
mocked with respx.
"""

from __future__ import annotations

import json

import httpx
import pytest
import respx

from activities.server_lifecycle import activities, redfish_power
from shared.exceptions import BmcCredentialsMissingError, RedfishAuthError, RedfishError, ServerScanAuthError
from shared.models.server_lifecycle import PowerOnRequest

SS = "http://server-scan.test/api/v1"
IDRAC = "https://10.11.1.229"
SYSTEM = "/redfish/v1/Systems/System.Embedded.1"
RESET = f"{SYSTEM}/Actions/ComputerSystem.Reset"
NAME = "ocp-dell-r650-tlv-64c-1024gb-DEL0000485"


def _detail(vendor: str = "dell", bmc: dict | None = None, source_provider: str = "OPENMANAGE") -> dict:
    return {
        "id": "srv_1",
        "name": NAME,
        "identity": {"vendor": vendor, "serial": "DEL0000485", "nic_macs": ["aa:bb:cc:dd:ee:01"]},
        "source_provider": source_provider,
        "site_id": "tlv",
        "network": {"bmc": bmc or {"host": "10.11.1.229", "host_is_ip": True, "scheme": "redfish"}, "interfaces": []},
        "health": {"overall": "HEALTHY"},
    }


def _scan_serves(detail: dict | None) -> None:
    items = [] if detail is None else [{"id": detail["id"], "name": detail["name"]}]
    respx.get(f"{SS}/servers").mock(return_value=httpx.Response(200, json={"items": items}))
    if detail is not None:
        respx.get(f"{SS}/servers/{detail['id']}").mock(return_value=httpx.Response(200, json=detail))


def _idrac_states(*states: str, base: str = IDRAC, system: str = SYSTEM) -> respx.Route:
    """GET of the system answers each state in turn, then the last one for ever."""
    remaining = list(states)

    def answer(_request: httpx.Request) -> httpx.Response:
        state = remaining.pop(0) if len(remaining) > 1 else remaining[0]
        return httpx.Response(200, json={"PowerState": state})

    return respx.get(f"{base}{system}").mock(side_effect=answer)


REQUEST = PowerOnRequest(server_name=NAME)


class TestThePowerOnClient:
    @respx.mock
    async def test_an_off_host_gets_one_on_reset_and_is_read_back_on(self):
        reads = _idrac_states("Off", "On")
        reset = respx.post(f"{IDRAC}{RESET}").mock(return_value=httpx.Response(204))

        outcome = await redfish_power.power_on(
            url=IDRAC, username="u", password="p", read_back_interval=0
        )

        assert (outcome.found, outcome.changed, outcome.power_state) == ("Off", True, "On")
        assert reset.call_count == 1
        assert json.loads(reset.calls[0].request.content) == {"ResetType": "On"}
        assert reads.call_count == 2

    @respx.mock
    async def test_an_already_on_host_is_success_and_nothing_is_posted(self):
        _idrac_states("On")
        reset = respx.post(f"{IDRAC}{RESET}").mock(return_value=httpx.Response(204))

        outcome = await redfish_power.power_on(url=IDRAC, username="u", password="p")

        assert outcome.changed is False and outcome.power_state == "On"
        assert reset.call_count == 0

    @respx.mock
    async def test_the_reset_target_the_idrac_names_is_the_one_used(self):
        target = "/redfish/v1/Systems/System.Embedded.1/Actions/Custom.Reset"
        respx.get(f"{IDRAC}{SYSTEM}").mock(
            side_effect=[
                httpx.Response(200, json={"PowerState": "Off", "Actions": {"#ComputerSystem.Reset": {"target": target}}}),
                httpx.Response(200, json={"PowerState": "On"}),
            ]
        )
        reset = respx.post(f"{IDRAC}{target}").mock(return_value=httpx.Response(204))

        await redfish_power.power_on(url=IDRAC, username="u", password="p", read_back_interval=0)

        assert reset.call_count == 1

    @respx.mock
    @pytest.mark.parametrize("status", [401, 403])
    async def test_a_refused_login_is_the_permanent_auth_error(self, status):
        # iDRAC9 blocks an address after repeated failures: never retried.
        respx.get(f"{IDRAC}{SYSTEM}").mock(return_value=httpx.Response(status))
        with pytest.raises(RedfishAuthError):
            await redfish_power.power_on(url=IDRAC, username="u", password="p")

    @respx.mock
    async def test_a_refused_reset_login_is_the_permanent_auth_error_too(self):
        _idrac_states("Off")
        respx.post(f"{IDRAC}{RESET}").mock(return_value=httpx.Response(401))
        with pytest.raises(RedfishAuthError):
            await redfish_power.power_on(url=IDRAC, username="u", password="p")

    @respx.mock
    async def test_a_busy_idrac_is_transient_and_its_body_is_bounded(self):
        respx.get(f"{IDRAC}{SYSTEM}").mock(return_value=httpx.Response(503, text="x" * 5000))
        with pytest.raises(RedfishError) as err:
            await redfish_power.power_on(url=IDRAC, username="u", password="p")
        assert len(str(err.value)) < 600

    @respx.mock
    async def test_an_unreachable_idrac_is_transient(self):
        respx.get(f"{IDRAC}{SYSTEM}").mock(side_effect=httpx.ConnectError("no route"))
        with pytest.raises(RedfishError, match="could not be reached"):
            await redfish_power.power_on(url=IDRAC, username="u", password="p")

    @respx.mock
    async def test_a_host_that_never_reads_on_is_transient_not_success(self):
        _idrac_states("Off")
        respx.post(f"{IDRAC}{RESET}").mock(return_value=httpx.Response(204))
        with pytest.raises(RedfishError, match="not On"):
            await redfish_power.power_on(url=IDRAC, username="u", password="p", read_back_interval=0)

    def test_the_system_path_server_scan_collected_wins_only_when_it_is_a_systems_path(self):
        assert redfish_power.system_path_for("/redfish/v1/Systems/Other.1/") == "/redfish/v1/Systems/Other.1"
        for path in (None, "", "/redfish/v1/Systems/", "/something/else"):
            assert redfish_power.system_path_for(path) == redfish_power.DEFAULT_SYSTEM_PATH

    def test_the_base_url_carries_a_port_only_when_there_is_one(self):
        assert redfish_power.base_url("10.1.1.1", None) == "https://10.1.1.1"
        assert redfish_power.base_url("idrac.test", 8443) == "https://idrac.test:8443"


class TestTheTargetOfABareMetalHostAddress:
    def test_a_dell_address_gives_its_host_port_and_system(self):
        target = redfish_power.target_from_bmh_address(
            "idrac-virtualmedia://10.11.1.229/redfish/v1/Systems/System.Embedded.1"
        )
        assert target == redfish_power.Target(url=IDRAC, system_path=SYSTEM)

    def test_a_port_and_another_system_are_kept(self):
        target = redfish_power.target_from_bmh_address("idrac-virtualmedia://idrac.test:8443/redfish/v1/Systems/Other.1")
        assert target == redfish_power.Target(url="https://idrac.test:8443", system_path="/redfish/v1/Systems/Other.1")

    def test_an_address_with_no_path_falls_back_to_dells_system(self):
        target = redfish_power.target_from_bmh_address("idrac-virtualmedia://10.11.1.229")
        assert target == redfish_power.Target(url=IDRAC, system_path=SYSTEM)

    @pytest.mark.parametrize(
        "address", ["redfish-virtualmedia://10.1.1.1/redfish/v1/Systems/1", "ipmi://10.1.1.1:623", "not an address"]
    )
    def test_any_other_driver_is_a_reason_and_not_a_target(self, address):
        reason = redfish_power.target_from_bmh_address(address)
        assert isinstance(reason, str) and "only 'idrac-virtualmedia' (DELL)" in reason

    @pytest.mark.parametrize("address", ["idrac-virtualmedia://:8443/x", "idrac-virtualmedia://h:notaport/x"])
    def test_a_broken_dell_address_is_a_reason_too(self, address):
        assert isinstance(redfish_power.target_from_bmh_address(address), str)


BMH_ADDRESS = f"idrac-virtualmedia://10.11.1.229{SYSTEM}"


class TestThePowerOnActivityFromTheBareMetalHost:
    @respx.mock
    async def test_the_bmh_address_is_the_target_and_server_scan_is_not_asked(self):
        scan = respx.route(host="server-scan.test").mock(return_value=httpx.Response(500))
        _idrac_states("Off", "On")
        reset = respx.post(f"{IDRAC}{RESET}").mock(return_value=httpx.Response(204))

        result = await activities.power_on_server(PowerOnRequest(server_name=NAME, bmc_address=BMH_ADDRESS))

        assert (result.attempted, result.changed, result.power_state) == (True, True, "On")
        assert reset.call_count == 1 and scan.call_count == 0

    @respx.mock
    async def test_another_driver_is_skipped_without_touching_server_scan_or_a_bmc(self):
        scan = respx.route(host="server-scan.test").mock(return_value=httpx.Response(500))
        idrac = respx.route(host="10.1.1.1").mock(return_value=httpx.Response(500))

        result = await activities.power_on_server(
            PowerOnRequest(server_name=NAME, bmc_address="redfish-virtualmedia://10.1.1.1/redfish/v1/Systems/1")
        )

        assert result.attempted is False and "DELL" in result.skipped
        assert scan.call_count == 0 and idrac.call_count == 0

    @respx.mock
    async def test_no_address_falls_back_to_server_scan(self):
        _scan_serves(_detail())
        _idrac_states("On")
        result = await activities.power_on_server(PowerOnRequest(server_name=NAME, bmc_address=None))
        assert result.attempted and result.changed is False


class TestThePowerOnActivity:
    @respx.mock
    async def test_a_dell_server_is_powered_on_at_the_bmc_server_scan_holds(self):
        _scan_serves(_detail())
        _idrac_states("Off", "On")
        reset = respx.post(f"{IDRAC}{RESET}").mock(return_value=httpx.Response(204))

        result = await activities.power_on_server(REQUEST)

        assert (result.attempted, result.changed, result.power_state, result.skipped) == (True, True, "On", None)
        assert reset.call_count == 1
        # The worker's own DELL pair, as the install's Secret uses.
        assert reset.calls[0].request.headers["authorization"].startswith("Basic ")

    @respx.mock
    async def test_a_bmc_behind_a_port_and_a_path_is_reached_there(self):
        bmc = {"host": "idrac.test", "port": 8443, "path": "/redfish/v1/Systems/Other.1"}
        _scan_serves(_detail(bmc=bmc))
        _idrac_states("On", base="https://idrac.test:8443", system="/redfish/v1/Systems/Other.1")

        result = await activities.power_on_server(REQUEST)

        assert result.attempted and result.changed is False

    @respx.mock
    @pytest.mark.parametrize(
        ("vendor", "provider", "said"),
        [("cisco", "UCS_CENTRAL", "CISCO"), ("hp", "ONEVIEW", "HP"), ("standalone", "REDFISH", "STANDALONE")],
    )
    async def test_any_vendor_but_dell_is_skipped_without_touching_a_bmc(self, vendor, provider, said):
        _scan_serves(_detail(vendor=vendor, source_provider=provider))
        idrac = respx.route(host="10.11.1.229").mock(return_value=httpx.Response(500))

        result = await activities.power_on_server(REQUEST)

        assert result.attempted is False and said in (result.skipped or "")
        assert idrac.call_count == 0

    @respx.mock
    async def test_a_server_server_scan_does_not_know_is_skipped_not_an_error(self):
        _scan_serves(None)
        result = await activities.power_on_server(REQUEST)
        assert result.attempted is False and "does not know" in result.skipped

    @respx.mock
    async def test_a_server_with_no_bmc_host_is_skipped(self):
        _scan_serves(_detail(bmc={"host": ""}))
        result = await activities.power_on_server(REQUEST)
        assert result.attempted is False and "no BMC host" in result.skipped

    @respx.mock
    async def test_no_dell_login_on_the_worker_is_the_permanent_missing_credentials_error(self, monkeypatch):
        monkeypatch.setattr(activities._settings, "dell_bmc_password", "")
        _scan_serves(_detail())
        idrac = respx.route(host="10.11.1.229").mock(return_value=httpx.Response(500))
        with pytest.raises(BmcCredentialsMissingError):
            await activities.power_on_server(REQUEST)
        assert idrac.call_count == 0

    @respx.mock
    async def test_a_rejected_server_scan_token_is_the_permanent_auth_error(self):
        respx.get(f"{SS}/servers").mock(return_value=httpx.Response(401))
        with pytest.raises(ServerScanAuthError):
            await activities.power_on_server(REQUEST)
