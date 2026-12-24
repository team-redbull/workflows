"""The invariants that keep a permanent failure from retrying forever.

add-server-to-mce runs with UNBOUNDED activity retries, so a failure Temporal does
not recognise as permanent does not fail the run — it retries every minute with
the run sitting RUNNING and the error buried on the activity. Two things have to
hold for that not to happen, and neither is visible in a behavioural test:

  * every type named in `non_retryable_error_types` must be a type something can
    actually raise — Temporal matches the list against the error's type NAME, so
    a misspelled entry silently means "retryable";
  * nothing raised from WORKFLOW code may be in that list, because it is inert
    there (Temporal never retries a workflow failure) and its presence suggests
    a protection that does not exist.

The checks below make both structural, so the compiler and this file — rather
than a reviewer's memory — are what enforce them.
"""

from __future__ import annotations

import ast
import pathlib

import pytest

from shared import exceptions
from shared.bmc_address import (
    BMC_VENDORS,
    build_bmc_address,
    is_k8s_resource_name,
    k8s_resource_name,
)
from shared.exceptions import InvalidServerNameError, OrchestratorError
from shared.models.server_lifecycle import BmcEndpoint
from workflow_domains.server_lifecycle.add_server_to_mce import (
    _REJECTION_SUMMARY,
    _REJECTION_TYPE,
    _RETRY_POLICY,
)

_ADD_SERVER_TO_MCE = (
    pathlib.Path(__file__).resolve().parent.parent
    / "workflow_domains/server_lifecycle/add_server_to_mce.py"
)

# The cluster-lifecycle limb's modules that serve allocate-pflex-segment ONLY (the csi
# folder in the block sig, nncp-pf in the redbull sig): classified by that workflow.
_PFLEX_GIT_MODULES = {"csi_folder.py", "nncp_values.py", "sig_tree.py"}
# The cluster-lifecycle limb's errors that serve allocate- and release-segment ONLY (the
# temporal-grpc Route's ipWhitelist): classified by those workflows
# (TestTemporalGrpcWhitelistClassification), never by provision-cluster's own list.
_WHITELIST_ERRORS = {"TemporalGrpcWhitelistNotConfiguredError", "TemporalGrpcWhitelistFileError"}


def _workflow_raised_errors() -> set[str]:
    """Error classes whose docstring marks them as raised from workflow code."""
    return {
        name
        for name, obj in vars(exceptions).items()
        if isinstance(obj, type)
        and issubclass(obj, OrchestratorError)
        and (obj.__doc__ or "").startswith("WORKFLOW-RAISED")
    }


class TestTheNonRetryableList:
    def test_every_entry_names_a_real_error_class(self):
        for name in _RETRY_POLICY.non_retryable_error_types or []:
            assert isinstance(getattr(exceptions, name, None), type), (
                f"{name!r} is in non_retryable_error_types but is not a class in "
                "shared/exceptions.py — Temporal would treat that failure as "
                "retryable and the run would sit RUNNING forever"
            )

    def test_no_workflow_raised_failure_is_listed(self):
        # Listing one is inert, and an inert entry reads as a protection.
        workflow_raised = _workflow_raised_errors()
        assert workflow_raised, "the WORKFLOW-RAISED marker matched nothing"
        assert not workflow_raised & set(_RETRY_POLICY.non_retryable_error_types or [])

    def test_the_list_is_derived_from_classes_not_written_out(self):
        # A string literal here is the whole failure mode: it type-checks, reads
        # correctly and does nothing.
        tree = ast.parse(_ADD_SERVER_TO_MCE.read_text())
        listed = next(
            node.value
            for node in ast.walk(tree)
            if isinstance(node, ast.keyword) and node.arg == "non_retryable_error_types"
        )
        assert not isinstance(listed, ast.List), (
            "non_retryable_error_types is a literal list; build it from the "
            "exception classes so a wrong name fails at import"
        )


class TestWorkflowRaisedTypes:
    def test_every_application_error_takes_its_type_from_a_class(self):
        """No `type="SomeError"` literals: the name lives with the class.

        A literal drifts silently — the class can be renamed or deleted and the
        run keeps failing under the old name, which is what the status endpoint
        and any alerting key on.
        """
        tree = ast.parse(_ADD_SERVER_TO_MCE.read_text())
        literals = [
            ast.unparse(keyword.value)
            for node in ast.walk(tree)
            if isinstance(node, ast.Call)
            and getattr(node.func, "id", None) == "ApplicationError"
            for keyword in node.keywords
            if keyword.arg == "type" and isinstance(keyword.value, ast.Constant)
        ]
        assert literals == []

    # One `type=` is resolved through _REJECTION_TYPE rather than naming a
    # class directly — the failure for a draw where nothing was installable
    # takes the reason's own type. TestRejectionReasons covers that table.
    _RESOLVED_VIA_TABLE = {"error"}

    def test_each_type_used_resolves_to_a_class_in_shared_exceptions(self):
        tree = ast.parse(_ADD_SERVER_TO_MCE.read_text())
        used = {
            keyword.value.value.id
            for node in ast.walk(tree)
            if isinstance(node, ast.Call)
            and getattr(node.func, "id", None) == "ApplicationError"
            for keyword in node.keywords
            if keyword.arg == "type"
            and isinstance(keyword.value, ast.Attribute)
            and keyword.value.attr == "__name__"
            and isinstance(keyword.value.value, ast.Name)
        }
        assert used, "add_server_to_mce raises no classified ApplicationError"
        for name in used - self._RESOLVED_VIA_TABLE:
            assert isinstance(getattr(exceptions, name, None), type), name


class TestRejectionReasons:
    """The two tables a rejected candidate is reported through.

    A reason is a bare string in the selection loop, and it is looked up in
    BOTH tables when a draw yields nothing. A reason missing from either is a
    KeyError raised in WORKFLOW code — which does not fail the run, it fails
    the workflow task and retries forever, so the run hangs at exactly the
    moment it was trying to explain itself.
    """

    def test_the_two_tables_describe_the_same_reasons(self):
        assert set(_REJECTION_TYPE) == set(_REJECTION_SUMMARY)

    def test_every_reason_the_loop_records_is_in_both_tables(self):
        tree = ast.parse(_ADD_SERVER_TO_MCE.read_text())
        recorded = {
            node.args[0].elts[0].value
            for node in ast.walk(tree)
            if isinstance(node, ast.Call)
            and getattr(node.func, "attr", None) == "append"
            and node.args
            and isinstance(node.args[0], ast.Tuple)
            and node.args[0].elts
            and isinstance(node.args[0].elts[0], ast.Constant)
            and isinstance(node.args[0].elts[0].value, str)
        }
        assert recorded, "the selection loop records no rejection reasons"
        assert recorded <= set(_REJECTION_TYPE), sorted(recorded - set(_REJECTION_TYPE))

    def test_no_reason_is_left_described_but_unreachable(self):
        # The other direction: a reason nothing records any more is dead
        # weight that reads as a case the loop still handles.
        tree = ast.parse(_ADD_SERVER_TO_MCE.read_text())
        recorded = {
            node.args[0].elts[0].value
            for node in ast.walk(tree)
            if isinstance(node, ast.Call)
            and getattr(node.func, "attr", None) == "append"
            and node.args
            and isinstance(node.args[0], ast.Tuple)
            and node.args[0].elts
            and isinstance(node.args[0].elts[0], ast.Constant)
            and isinstance(node.args[0].elts[0].value, str)
        }
        assert set(_REJECTION_TYPE) == recorded

    def test_every_reason_maps_to_a_real_error_class(self):
        for reason, error in _REJECTION_TYPE.items():
            assert issubclass(error, OrchestratorError), reason
            assert getattr(exceptions, error.__name__, None) is error, reason


class TestTheBmcVendorGate:
    """The workflow's vendor gate and the driver map must be one thing.

    Two lists would let a vendor be drivable and still refused, with nothing to
    notice until a run failed on hardware that was supported all along.
    """

    @pytest.mark.parametrize("vendor", sorted(BMC_VENDORS))
    def test_every_vendor_the_workflow_admits_has_a_driver(self, vendor):
        assert build_bmc_address(vendor, BmcEndpoint(host="10.0.0.5"))

    def test_a_vendor_outside_the_set_has_no_driver(self):
        with pytest.raises(KeyError):
            build_bmc_address("SUPERMICRO", BmcEndpoint(host="10.0.0.5"))


class TestTheResourceNamePredicate:
    """The predicate and the converter must agree exactly.

    The workflow uses the predicate to SKIP a candidate; the activity uses the
    converter and lets it raise. If they disagreed, a candidate the workflow
    accepted would fail the run inside an activity — the outcome the predicate
    exists to prevent.
    """

    @pytest.mark.parametrize(
        "name",
        [
            "ocp-hp-gen11-nyc-64c-128gb-HP0001592",
            "ocp-dell-r650-tlv-64c-1024gb-del0000485",
            "a",
            "a.b.c",
            "ocp_underscores_are_illegal",
            "-leading-dash",
            "trailing-dash-",
            "UPPER_AND_UNDERSCORE",
            "x" * 254,
        ],
    )
    def test_the_predicate_answers_exactly_when_the_conversion_succeeds(self, name):
        if is_k8s_resource_name(name):
            assert k8s_resource_name(name) == name.lower()
        else:
            with pytest.raises(InvalidServerNameError):
                k8s_resource_name(name)

    def test_a_long_name_is_rejected_by_length_not_by_characters(self):
        assert is_k8s_resource_name("x" * 253)
        assert not is_k8s_resource_name("x" * 254)


class TestTheClusterUpgradeMceLimbsErrors:
    """Every error the per-MCE cluster-upgrade limb raises is classified on purpose.

    The upgrade's activities retry without bound (dispatch.RETRY_POLICY), so an
    error left out of PERMANENT_ACTIVITY_ERRORS is waited on, the run RUNNING
    with it on the activity. For a weeks-long upgrade that is the point for the
    ones below: a hosted API that is down or a kubeconfig not published yet
    clears, and a run must not fail mid-upgrade on it. A new error raised in
    activities/cluster_upgrade/ must be put in one set or the other.
    """

    _PERMANENT = {"ArgoSyncRefusedError", "ProposedActionRefusedError", "AdminGateNotFoundError"}
    # Waited on: a run that may already have committed must never fail on them;
    # the hosted reads turn access errors into `reachable: False` for a person.
    _WAITED_ON = {
        "ArgoSyncFailedError", "HostedClusterAccessError", "HostedClusterUnreachableError",
        "ArgoOperationInProgressError", "AmbiguousHostedClusterError", "HostedClusterNotFoundError",
        "AdminAckNotAppliedError",
    }

    def _named_in_the_limb(self) -> set[str]:
        limb = pathlib.Path(__file__).resolve().parent.parent / "activities" / "cluster_upgrade"
        names = {
            node.id
            for module in limb.glob("*.py")
            for node in ast.walk(ast.parse(module.read_text()))
            if isinstance(node, ast.Name)
        }
        return {
            name for name in names
            if isinstance(getattr(exceptions, name, None), type) and issubclass(getattr(exceptions, name), Exception)
        }

    def test_every_error_the_limb_names_is_classified(self):
        assert self._named_in_the_limb() <= self._PERMANENT | self._WAITED_ON

    def test_the_permanent_ones_stop_the_retries_and_the_others_do_not(self):
        from workflow_domains.cluster_upgrade.dispatch import RETRY_POLICY

        listed = set(RETRY_POLICY.non_retryable_error_types or [])
        assert self._PERMANENT <= listed
        assert not self._WAITED_ON & listed


class TestTheUpgradeHubLimbsErrors:
    """Every shared error the hub limb raises is either permanent for cluster-upgrade or retried on purpose.

    The domain's activities retry without bound (dispatch.RETRY_POLICY), so an
    error neither listed nor meant to be retried would leave a run RUNNING on a
    failure no retry can fix.
    """

    # Retried by design: an outage, a rejected push, a registry credential being
    # fixed. A missing `main` (ValuesBranchNotFoundError) is retried too: failing
    # the run would strand an upgrade mid-way over something a person repairs.
    RETRIED = {"ValuesRepoGitError", "ValuesBranchNotFoundError", "ReleaseRegistryError"}

    def _raised(self) -> set[str]:
        root = pathlib.Path(__file__).resolve().parent.parent / "activities"
        modules = [*sorted((root / "upgrade_gitops").glob("*.py")), root / "git_repo.py"]
        names = set()
        for module in modules:
            for node in ast.walk(ast.parse(module.read_text())):
                call = node.exc if isinstance(node, ast.Raise) else node.value if isinstance(node, ast.Return) else None
                if isinstance(call, ast.Call) and isinstance(call.func, ast.Name):
                    names.add(call.func.id)
        return {name for name in names if isinstance(getattr(exceptions, name, None), type)}

    def test_each_is_permanent_or_retried_on_purpose(self):
        from workflow_domains.cluster_upgrade.dispatch import PERMANENT_ACTIVITY_ERRORS

        permanent = {error.__name__ for error in PERMANENT_ACTIVITY_ERRORS}
        raised = self._raised()
        assert raised, "the scan found no shared error raised by the hub limb"
        assert raised <= permanent | self.RETRIED, sorted(raised - permanent - self.RETRIED)
        assert not self.RETRIED & permanent

    def test_the_hub_limbs_permanent_errors_are_all_listed(self):
        from workflow_domains.cluster_upgrade.dispatch import PERMANENT_ACTIVITY_ERRORS

        assert {
            "UpgradeRulesInvalidError", "ClusterFileNotFoundError", "AmbiguousClusterFileError",
            "Day1FileChangedError", "Day1ChangeRejectedError",
        } <= {error.__name__ for error in PERMANENT_ACTIVITY_ERRORS}


class TestCreateVmClassification:
    """The same invariants for create-vm (workflow_domains/vm_lifecycle/create_vm.py) and its limb."""

    _CREATE_VM = pathlib.Path(__file__).resolve().parent.parent / "workflow_domains/vm_lifecycle/create_vm.py"
    # Retried by design: the KV cluster's own API rolling, a day1 that cannot be reached
    # (unreachable is not missing) — the listing runs on the cluster-lifecycle limb.
    RETRIED = {"KvClusterApiError", "ValuesRepoGitError", "ValuesBranchNotFoundError"}

    def test_every_entry_names_a_real_error_class_and_none_is_workflow_raised(self):
        from workflow_domains.vm_lifecycle.create_vm import _RETRY_POLICY as policy

        listed = set(policy.non_retryable_error_types or [])
        assert listed, "create-vm lists no permanent error"
        for name in listed:
            assert isinstance(getattr(exceptions, name, None), type), name
        assert not _workflow_raised_errors() & listed

    def test_the_list_is_derived_from_classes_and_every_type_is_a_class(self):
        tree = ast.parse(self._CREATE_VM.read_text())
        listed = next(
            node.value for node in ast.walk(tree)
            if isinstance(node, ast.keyword) and node.arg == "non_retryable_error_types"
        )
        assert not isinstance(listed, ast.List)
        literals = [
            keyword for node in ast.walk(tree)
            if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "ApplicationError"
            for keyword in node.keywords if keyword.arg == "type" and isinstance(keyword.value, ast.Constant)
        ]
        assert literals == []
        used = {
            keyword.value.value.id for node in ast.walk(tree)
            if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "ApplicationError"
            for keyword in node.keywords
            if keyword.arg == "type" and isinstance(keyword.value, ast.Attribute) and keyword.value.attr == "__name__"
        }
        assert used == {
            "NoKvClusterError", "NoKvClusterFitsError", "KvZoneLockTimeoutError", "KvZoneLeaseExpiredError",
            "VmRootDiskNotBoundError",
        }
        assert used <= _workflow_raised_errors()

    def test_the_zone_lock_raises_nothing_and_calls_no_activity(self):
        """The lock must never fail: a failure there stops every create-vm run of its zone."""
        lock = pathlib.Path(__file__).resolve().parent.parent / "workflow_domains/vm_lifecycle/kv_zone_lock.py"
        tree = ast.parse(lock.read_text())
        assert not [node for node in ast.walk(tree) if isinstance(node, ast.Raise)]
        called = {node.func.attr for node in ast.walk(tree) if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)}
        assert not called & {"execute_activity", "start_activity", "execute_local_activity", "execute_child_workflow", "start_child_workflow"}

    def _raised_by_the_limb(self) -> set[str]:
        """Every shared error the limb CONSTRUCTS: raised on the spot, or built by
        kubevirt_api.classify and raised by its caller."""
        root = pathlib.Path(__file__).resolve().parent.parent / "activities"
        # The worker inside the KV cluster, and what the cluster-lifecycle limb's listing runs on.
        modules = [*sorted((root / "vm_lifecycle").glob("*.py")), root / "git_repo.py", root / "day1_repo.py",
                   root / "cluster_lifecycle" / "day1_clusters.py"]
        names = set()
        for module in modules:
            for node in ast.walk(ast.parse(module.read_text())):
                if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
                    names.add(node.func.id)
        return {
            name for name in names
            if isinstance(getattr(exceptions, name, None), type) and issubclass(getattr(exceptions, name), Exception)
        }

    def test_every_error_the_limb_raises_is_permanent_or_retried_on_purpose(self):
        from workflow_domains.vm_lifecycle.create_vm import _PERMANENT_ACTIVITY_ERRORS

        permanent = {error.__name__ for error in _PERMANENT_ACTIVITY_ERRORS}
        raised = self._raised_by_the_limb()
        assert raised, "the scan found no shared error raised by the vm-lifecycle limb"
        assert raised <= permanent | self.RETRIED, sorted(raised - permanent - self.RETRIED)
        assert not self.RETRIED & permanent
        assert {"KvClusterAccessError", "KvClusterMismatchError", "VmIdentityConflictError", "VmNamespaceNotFoundError",
                "VmRequestRejectedError", "VmDisappearedError", "VmSerialExhaustedError", "VmLeaseExpiredError",
                "VmMacNotAssignedError"} == permanent
        # Every one of them is really raised by the limb: an entry nothing raises reads as a protection.
        assert permanent <= raised, sorted(permanent - raised)


class TestDeleteVmClassification:
    """The same invariants for delete-vm (workflow_domains/vm_lifecycle/delete_vm.py), on the same limb."""

    _DELETE_VM = pathlib.Path(__file__).resolve().parent.parent / "workflow_domains/vm_lifecycle/delete_vm.py"

    def test_every_entry_names_a_real_error_class_and_none_is_workflow_raised(self):
        from workflow_domains.vm_lifecycle.delete_vm import _PERMANENT_ACTIVITY_ERRORS, _RETRY_POLICY as policy

        listed = set(policy.non_retryable_error_types or [])
        assert listed == {error.__name__ for error in _PERMANENT_ACTIVITY_ERRORS}
        for name in listed:
            assert isinstance(getattr(exceptions, name, None), type), name
        assert not _workflow_raised_errors() & listed
        # A 403 is RETRIED here, unlike create-vm (the operator, 2026-11-30, "wait forever"): the
        # caller has deleted the host whose labels were the only record of where the VM lives.
        assert listed == {"KvClusterMismatchError", "VmIdentityConflictError", "VmRequestRejectedError"}
        assert policy.maximum_attempts == 0 and policy.maximum_interval is not None  # unbounded, capped

    def test_the_list_is_derived_from_classes_and_every_type_is_a_class(self):
        tree = ast.parse(self._DELETE_VM.read_text())
        listed = next(
            node.value for node in ast.walk(tree)
            if isinstance(node, ast.keyword) and node.arg == "non_retryable_error_types"
        )
        assert not isinstance(listed, ast.List)
        types = [
            keyword.value for node in ast.walk(tree)
            if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "ApplicationError"
            for keyword in node.keywords if keyword.arg == "type"
        ]
        assert types and all(isinstance(value, ast.Attribute) and value.attr == "__name__" for value in types)
        used = {value.value.id for value in types}
        assert used == {"VmVolumesLeftInStorageError", "VmDeletionTimeoutError", "KvClusterWorkerAbsentError"}
        assert used <= _workflow_raised_errors()

    def test_what_its_three_operations_raise_is_permanent_or_the_retried_outage(self):
        """delete-vm added no limb-raised error of its own: what vm_operations and kubevirt_api
        raise for it is create-vm's set, of which these are the ones its calls can meet."""
        from workflow_domains.vm_lifecycle.create_vm import _PERMANENT_ACTIVITY_ERRORS as create_vms
        from workflow_domains.vm_lifecycle.delete_vm import _PERMANENT_ACTIVITY_ERRORS

        assert set(_PERMANENT_ACTIVITY_ERRORS) <= set(create_vms)

    def test_nothing_runs_on_an_exit_path(self):
        """A delete has no rollback: no `finally`, and its one `except` names a timeout and re-raises
        everything else — it awaits nothing and calls no workflow API (WF017 has nothing to guard)."""
        tree = ast.parse(self._DELETE_VM.read_text())
        tries = [node for node in ast.walk(tree) if isinstance(node, ast.Try)]
        assert len(tries) == 1 and not tries[0].finalbody and len(tries[0].handlers) == 1
        handler = tries[0].handlers[0]
        assert handler.type.id == "ActivityError"
        assert not [node for node in ast.walk(handler) if isinstance(node, ast.Await)]
        assert any(isinstance(node, ast.Raise) and node.exc is None for node in ast.walk(handler))

    def test_it_never_bounds_a_call_by_schedule_to_close(self):
        tree = ast.parse(self._DELETE_VM.read_text())
        keywords = {keyword.arg for node in ast.walk(tree) if isinstance(node, ast.Call) for keyword in node.keywords}
        assert "schedule_to_close_timeout" not in keywords and "maximum_attempts" not in keywords
        calls = [
            node for node in ast.walk(tree)
            if isinstance(node, ast.Call) and getattr(node.func, "attr", None) == "execute_activity"
        ]
        assert len(calls) == 3
        # No call may fail the run for want of a worker (2026-11-30): the inspection's 5-min
        # limit went with "wait forever".
        limited = [call.args[0].id for call in calls if any(k.arg == "schedule_to_start_timeout" for k in call.keywords)]
        assert limited == []

    def test_the_removal_retries_a_403_on_a_vms_check_and_stops_only_on_a_wrong_vm(self):
        """remove-server-from-mce's check of a VM's identity, on its KV cluster, before the host is
        touched: the same classification as delete-vm's, and no pick-up limit."""
        from workflow_domains.server_lifecycle import remove_server_from_mce

        listed = set(remove_server_from_mce._VM_RETRY_POLICY.non_retryable_error_types or [])
        assert listed == {"KvClusterMismatchError", "VmIdentityConflictError", "VmRequestRejectedError"}
        assert remove_server_from_mce._VM_RETRY_POLICY.maximum_attempts == 0


class TestProvisionClusterClassification:
    """The same invariants for provision-cluster (workflow_domains/cluster_lifecycle/
    provision_cluster.py), its limb, and the refactored allocate-segment."""

    _PROVISION_CLUSTER = pathlib.Path(__file__).resolve().parent.parent / "workflow_domains/cluster_lifecycle/provision_cluster.py"
    _ALLOCATE_SEGMENT = pathlib.Path(__file__).resolve().parent.parent / "workflow_domains/segment_lifecycle/allocate_segment.py"
    # Retried by design: a day1 or sig-repo clone/push that fails (a rejected
    # push is re-done from a fresh clone; a missing `main` is unreachable, not
    # missing), the git provider down, a 5xx, a merge request born in between;
    # the shortcuts service failing OR refusing (the step is after the merge, so
    # the run waits until the token or the config is fixed — the operator, 2026-11-15).
    RETRIED = {"ValuesRepoGitError", "ValuesBranchNotFoundError", "GitProviderError", "ShortcutsApiError"}

    def test_every_entry_names_a_real_error_class_and_none_is_workflow_raised(self):
        from workflow_domains.cluster_lifecycle.provision_cluster import _RETRY_POLICY as policy

        listed = set(policy.non_retryable_error_types or [])
        assert listed, "provision-cluster lists no permanent error"
        for name in listed:
            assert isinstance(getattr(exceptions, name, None), type), name
        assert not _workflow_raised_errors() & listed

    @pytest.mark.parametrize("module", [_PROVISION_CLUSTER, _ALLOCATE_SEGMENT], ids=["provision-cluster", "allocate-segment"])
    def test_the_list_is_derived_from_classes_and_every_type_is_a_workflow_raised_class(self, module):
        tree = ast.parse(module.read_text())
        listed = next(
            node.value for node in ast.walk(tree)
            if isinstance(node, ast.keyword) and node.arg == "non_retryable_error_types"
        )
        assert not isinstance(listed, ast.List)
        literals = [
            keyword for node in ast.walk(tree)
            if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "ApplicationError"
            for keyword in node.keywords if keyword.arg == "type" and isinstance(keyword.value, ast.Constant)
        ]
        assert literals == []
        used = {
            keyword.value.value.id for node in ast.walk(tree)
            if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "ApplicationError"
            for keyword in node.keywords
            if keyword.arg == "type" and isinstance(keyword.value, ast.Attribute) and keyword.value.attr == "__name__"
        }
        assert used, f"{module.name} raises no classified ApplicationError"
        assert used <= _workflow_raised_errors(), sorted(used - _workflow_raised_errors())

    def test_provision_cluster_raises_exactly_its_four_workflow_errors(self):
        tree = ast.parse(self._PROVISION_CLUSTER.read_text())
        used = {
            keyword.value.value.id for node in ast.walk(tree)
            if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "ApplicationError"
            for keyword in node.keywords
            if keyword.arg == "type" and isinstance(keyword.value, ast.Attribute) and keyword.value.attr == "__name__"
        }
        assert used == {"AllocateSegmentAlreadyRunningError", "AllocateSegmentFailedError", "MergeRequestClosedError", "Day2EnvMissingError"}

    def test_allocate_segment_raises_exactly_its_three_workflow_errors(self):
        tree = ast.parse(self._ALLOCATE_SEGMENT.read_text())
        used = {
            keyword.value.value.id for node in ast.walk(tree)
            if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "ApplicationError"
            for keyword in node.keywords
            if keyword.arg == "type" and isinstance(keyword.value, ast.Attribute) and keyword.value.attr == "__name__"
        }
        assert used == {"UnsupportedSegmentType", "SiteMissingError", "UnknownSite", "AllocationNotConfirmed"}

    def _raised_by_the_limb(self) -> set[str]:
        # The limb also serves allocate-pflex-segment (the csi folder, nncp-pf): those
        # modules' errors are that workflow's to classify (TestAllocatePflexSegmentClassification),
        # never demanded of provision-cluster's list, where they would be inert.
        root = pathlib.Path(__file__).resolve().parent.parent / "activities"
        own = [module for module in sorted((root / "cluster_lifecycle").glob("*.py")) if module.name not in _PFLEX_GIT_MODULES]
        assert len(own) == len(list((root / "cluster_lifecycle").glob("*.py"))) - len(_PFLEX_GIT_MODULES)
        modules = [*own, root / "git_repo.py", root / "day1_repo.py"]
        names = set()
        for module in modules:
            for node in ast.walk(ast.parse(module.read_text())):
                call = node.exc if isinstance(node, ast.Raise) else None
                if isinstance(call, ast.Call) and isinstance(call.func, ast.Name):
                    names.add(call.func.id)
        return {name for name in names if isinstance(getattr(exceptions, name, None), type)} - _WHITELIST_ERRORS

    def test_every_error_the_limb_raises_is_permanent_or_retried_on_purpose(self):
        from workflow_domains.cluster_lifecycle.provision_cluster import _PERMANENT_ACTIVITY_ERRORS

        permanent = {error.__name__ for error in _PERMANENT_ACTIVITY_ERRORS}
        raised = self._raised_by_the_limb()
        assert raised, "the scan found no shared error raised by the cluster-lifecycle limb"
        assert raised <= permanent | self.RETRIED, sorted(raised - permanent - self.RETRIED)
        assert not self.RETRIED & permanent
        assert {"MceFolderNotFoundError", "AmbiguousMceFolderError", "ClusterAlreadyProvisionedError",
                "ClusterValuesRejectedError", "ClusterFileConflictError", "GitProviderAuthError",
                "GitProviderRequestRejectedError"} <= permanent

    def test_allocate_segments_permanent_errors_are_the_segments_managers_answers(self):
        from workflow_domains.segment_lifecycle.allocate_segment import _PERMANENT_ACTIVITY_ERRORS, _RETRY_POLICY as policy

        assert {error.__name__ for error in _PERMANENT_ACTIVITY_ERRORS} == {
            "SegmentsManagerAuthError", "SegmentNotFoundError", "SegmentValidationError", "SegmentPoolExhaustedError",
            # its optional last step, on the cluster-lifecycle limb
            *_WHITELIST_ERRORS,
        }
        assert not _workflow_raised_errors() & set(policy.non_retryable_error_types or [])


class TestTemporalGrpcWhitelistClassification:
    """The ipWhitelist activities' errors, classified by the two workflows that call them.
    A missing default branch (ValuesBranchNotFoundError) and a git failure stay RETRIED."""

    def _raised(self) -> set[str]:
        root = pathlib.Path(__file__).resolve().parent.parent / "activities" / "cluster_lifecycle"
        names = set()
        for module in (root / "temporal_grpc_whitelist.py", root / "activities.py"):
            for node in ast.walk(ast.parse(module.read_text())):
                call = node.exc if isinstance(node, ast.Raise) else None
                if isinstance(call, ast.Call) and isinstance(call.func, ast.Name):
                    names.add(call.func.id)
        return names & _WHITELIST_ERRORS

    def test_the_scan_finds_both(self):
        assert self._raised() == _WHITELIST_ERRORS

    def test_allocate_segment_stops_on_both(self):
        from workflow_domains.segment_lifecycle.allocate_segment import _RETRY_POLICY as policy

        assert _WHITELIST_ERRORS <= set(policy.non_retryable_error_types or [])
        assert not {"ValuesRepoGitError", "ValuesBranchNotFoundError"} & set(policy.non_retryable_error_types or [])

    def test_release_segment_stops_on_a_file_a_person_must_fix(self):
        # NotConfigured is never raised by the removal (it answers configured=False).
        from workflow_domains.segment_lifecycle.release_segment import _RETRY_POLICY as policy

        listed = set(policy.non_retryable_error_types or [])
        assert "TemporalGrpcWhitelistFileError" in listed
        assert not {"ValuesRepoGitError", "ValuesBranchNotFoundError"} & listed


class TestAllocatePflexSegmentClassification:
    """The same invariants for allocate-pflex-segment (workflow_domains/segment_lifecycle/
    allocate_pflex_segment.py), which calls TWO limbs under TWO policies: a missing
    branch is permanent only at the csi read, where the caller named it."""

    _WORKFLOW = pathlib.Path(__file__).resolve().parent.parent / "workflow_domains/segment_lifecycle/allocate_pflex_segment.py"
    # Retried by design: the Segments Manager down, answering 5xx, or without its
    # layer 2 routes yet; a sig clone or push that fails (a rejected push is re-done
    # from a new clone); and the redbull sig's default branch missing (a repo to
    # fix, not a run to fail — permanent only for the csi read's caller-named branch).
    RETRIED = {"SegmentsManagerError", "ValuesRepoGitError", "ValuesBranchNotFoundError"}
    # Built in the same modules by release-pflex-segment's functions only (inspect_removal,
    # release), which allocate never calls: TestReleasePflexSegmentClassification classifies them.
    RELEASE_ONLY = {"CsiFolderStillPresentError", "Layer2ReleaseRejectedError"}

    def _raised(self) -> set[str]:
        root = pathlib.Path(__file__).resolve().parent.parent / "activities"
        modules = [
            *(root / "cluster_lifecycle" / name for name in sorted(_PFLEX_GIT_MODULES)),
            root / "segment_lifecycle" / "layer2_api.py", root / "git_repo.py",
        ]
        # Every shared error BUILT there, not only `raise X(...)`: some are made by a
        # helper that returns the exception (`raise _missing_folder(...)`).
        names = set()
        for module in modules:
            for node in ast.walk(ast.parse(module.read_text())):
                if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
                    names.add(node.func.id)
        return {
            name for name in names
            if isinstance(getattr(exceptions, name, None), type) and issubclass(getattr(exceptions, name), Exception)
        } - self.RELEASE_ONLY

    def test_every_error_its_modules_raise_is_permanent_or_retried_on_purpose(self):
        from workflow_domains.segment_lifecycle.allocate_pflex_segment import _PERMANENT_ACTIVITY_ERRORS

        permanent = {error.__name__ for error in _PERMANENT_ACTIVITY_ERRORS}
        raised = self._raised()
        assert {"CsiFileNotFoundError", "NncpClusterFolderMissingError", "Layer2ArrayFullError"} <= raised, sorted(raised)
        assert raised <= permanent | self.RETRIED, sorted(raised - permanent - self.RETRIED)
        assert not self.RETRIED & permanent

    def test_its_permanent_errors_are_exactly_these(self):
        from workflow_domains.segment_lifecycle.allocate_pflex_segment import _PERMANENT_ACTIVITY_ERRORS

        assert {error.__name__ for error in _PERMANENT_ACTIVITY_ERRORS} == {
            # the Segments Manager's answers
            "SegmentsManagerAuthError", "AmbiguousAllocationError", "Layer2ArrayNotFoundError", "Layer2ArrayFullError",
            "Layer2ClusterOnAnotherArrayError", "Layer2AllocationRejectedError",
            # the two sigs
            "Day2PathInvalidError", "CsiFileNotFoundError", "CsiStorageNameError", "NncpClusterFolderMissingError",
            "NncpValuesConflictError", "NncpValuesInvalidError",
        }

    def test_a_missing_branch_is_permanent_for_the_csi_read_and_only_there(self):
        from workflow_domains.segment_lifecycle import allocate_pflex_segment as module

        everywhere = set(module._RETRY_POLICY.non_retryable_error_types or [])
        csi_read = set(module._CSI_READ_RETRY_POLICY.non_retryable_error_types or [])
        assert csi_read - everywhere == {"ValuesBranchNotFoundError"}
        assert everywhere <= csi_read
        for policy in (module._RETRY_POLICY, module._CSI_READ_RETRY_POLICY):
            assert policy.maximum_attempts == 0, "retries are unbounded"
            for name in policy.non_retryable_error_types or []:
                assert isinstance(getattr(exceptions, name, None), type), name
            assert not _workflow_raised_errors() & set(policy.non_retryable_error_types or [])

    def test_only_the_csi_read_runs_under_the_branch_policy(self):
        tree = ast.parse(self._WORKFLOW.read_text())
        policies = {}
        for node in ast.walk(tree):
            if not (isinstance(node, ast.Call) and getattr(node.func, "attr", None) == "execute_activity"):
                continue
            policy = next(keyword.value.id for keyword in node.keywords if keyword.arg == "retry_policy")
            policies.setdefault(policy, set()).add(node.args[0].id)
        assert policies == {
            "_CSI_READ_RETRY_POLICY": {"read_csi_folder"},
            "_RETRY_POLICY": {"inspect_nncp_target", "find_cluster_allocation", "get_layer2_array",
                              "allocate_layer2_segments", "find_layer2_allocation", "publish_nncp_values"},
        }

    def test_both_lists_are_derived_from_classes_and_every_type_is_a_workflow_raised_class(self):
        tree = ast.parse(self._WORKFLOW.read_text())
        listed = [
            node.value for node in ast.walk(tree)
            if isinstance(node, ast.keyword) and node.arg == "non_retryable_error_types"
        ]
        assert len(listed) == 2 and not any(isinstance(value, ast.List) for value in listed)
        raises = [
            keyword for node in ast.walk(tree)
            if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "ApplicationError"
            for keyword in node.keywords if keyword.arg == "type"
        ]
        assert raises and not [keyword for keyword in raises if isinstance(keyword.value, ast.Constant)]
        used = {keyword.value.value.id for keyword in raises}
        assert used == {
            "ClusterSegmentNotFoundError", "ClusterSegmentUnusableError", "Layer2ArrayMismatchError", "AllocationNotConfirmed",
        }
        assert used <= _workflow_raised_errors(), sorted(used - _workflow_raised_errors())


class TestReleasePflexSegmentClassification:
    """The same invariants for release-pflex-segment (workflow_domains/segment_lifecycle/
    release_pflex_segment.py): two limbs, two policies, a missing branch permanent only at
    the block read, where the caller named it."""

    _WORKFLOW = pathlib.Path(__file__).resolve().parent.parent / "workflow_domains/segment_lifecycle/release_pflex_segment.py"
    RETRIED = {"SegmentsManagerError", "ValuesRepoGitError", "ValuesBranchNotFoundError"}

    def _raised(self) -> set[str]:
        """Every shared error the functions it calls BUILD: the release's half of the modules."""
        root = pathlib.Path(__file__).resolve().parent.parent / "activities"
        wanted = {
            root / "cluster_lifecycle" / "csi_folder.py": {"inspect_removal", "_default_branch_storage_name", "parse"},
            root / "cluster_lifecycle" / "nncp_values.py": {"remove"},
            root / "cluster_lifecycle" / "sig_tree.py": {"location"},
            root / "segment_lifecycle" / "layer2_api.py": {"release", "_list_arrays", "_unexpected"},
        }
        names = set()
        for module, functions in wanted.items():
            for function in ast.parse(module.read_text()).body:
                if isinstance(function, (ast.FunctionDef, ast.AsyncFunctionDef)) and function.name in functions:
                    for node in ast.walk(function):
                        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
                            names.add(node.func.id)
        for node in ast.walk(ast.parse((root / "git_repo.py").read_text())):
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
                names.add(node.func.id)
        return {
            name for name in names
            if isinstance(getattr(exceptions, name, None), type) and issubclass(getattr(exceptions, name), Exception)
        }

    def test_every_error_its_calls_raise_is_permanent_or_retried_on_purpose(self):
        from workflow_domains.segment_lifecycle.release_pflex_segment import _PERMANENT_ACTIVITY_ERRORS

        permanent = {error.__name__ for error in _PERMANENT_ACTIVITY_ERRORS}
        raised = self._raised()
        assert {"CsiFolderStillPresentError", "Layer2ReleaseRejectedError", "NncpValuesConflictError"} <= raised, sorted(raised)
        assert raised <= permanent | self.RETRIED, sorted(raised - permanent - self.RETRIED)
        assert not self.RETRIED & permanent

    def test_its_permanent_errors_are_exactly_these(self):
        from workflow_domains.segment_lifecycle.release_pflex_segment import _PERMANENT_ACTIVITY_ERRORS

        assert {error.__name__ for error in _PERMANENT_ACTIVITY_ERRORS} == {
            "SegmentsManagerAuthError", "Layer2ArrayNotFoundError", "Layer2ReleaseRejectedError",
            "Day2PathInvalidError", "CsiFolderStillPresentError", "CsiStorageNameError", "NncpValuesConflictError",
        }

    def test_a_missing_branch_is_permanent_for_the_block_read_and_only_there(self):
        from workflow_domains.segment_lifecycle import release_pflex_segment as module

        everywhere = set(module._RETRY_POLICY.non_retryable_error_types or [])
        csi_read = set(module._CSI_READ_RETRY_POLICY.non_retryable_error_types or [])
        assert csi_read - everywhere == {"ValuesBranchNotFoundError"}
        assert everywhere <= csi_read
        for policy in (module._RETRY_POLICY, module._CSI_READ_RETRY_POLICY):
            assert policy.maximum_attempts == 0, "retries are unbounded"
            for name in policy.non_retryable_error_types or []:
                assert isinstance(getattr(exceptions, name, None), type), name
            assert not _workflow_raised_errors() & set(policy.non_retryable_error_types or [])

    def test_only_the_block_read_runs_under_the_branch_policy(self):
        tree = ast.parse(self._WORKFLOW.read_text())
        policies = {}
        for node in ast.walk(tree):
            if not (isinstance(node, ast.Call) and getattr(node.func, "attr", None) == "execute_activity"):
                continue
            policy = next(keyword.value.id for keyword in node.keywords if keyword.arg == "retry_policy")
            policies.setdefault(policy, set()).add(node.args[0].id)
        assert policies == {
            "_CSI_READ_RETRY_POLICY": {"inspect_csi_removal"},
            "_RETRY_POLICY": {"find_layer2_allocation", "remove_nncp_folders", "release_layer2_segments"},
        }

    def test_both_lists_are_derived_from_classes_and_every_type_is_a_workflow_raised_class(self):
        tree = ast.parse(self._WORKFLOW.read_text())
        listed = [
            node.value for node in ast.walk(tree)
            if isinstance(node, ast.keyword) and node.arg == "non_retryable_error_types"
        ]
        assert len(listed) == 2 and not any(isinstance(value, ast.List) for value in listed)
        raises = [
            keyword for node in ast.walk(tree)
            if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "ApplicationError"
            for keyword in node.keywords if keyword.arg == "type"
        ]
        assert raises and not [keyword for keyword in raises if isinstance(keyword.value, ast.Constant)]
        used = {keyword.value.value.id for keyword in raises}
        assert used == {
            "Layer2AllocationAmbiguousError", "CsiStorageNameMismatchError", "Layer2ReleaseNotConfirmedError",
        }
        assert used <= _workflow_raised_errors(), sorted(used - _workflow_raised_errors())
