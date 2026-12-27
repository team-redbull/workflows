"""The block sig's CI step (deploy/block-sig-ci/scripts/allocate_pflex_segment.py).

It is shipped to another repo and runs there with the stdlib only, so it cannot import
this repo: these tests pin that what it derives — the cluster, the workflow id, the
storage array — is what the workflow's own code derives, and run its start / poll / exit
code against a fake workflows API and Segments Manager over real HTTP.
"""

from __future__ import annotations

import importlib.util
import json
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import pytest

from activities.cluster_lifecycle import csi_folder
from shared import day2_paths
from shared.workflow_ids import allocate_pflex_segment_workflow_id

_SCRIPT = Path(__file__).resolve().parent.parent / "deploy" / "block-sig-ci" / "scripts" / "allocate_pflex_segment.py"


def load_script(path: Path, name: str):
    """A block CI script as the job runs it: its own folder first on the import path (pflex_ci)."""
    folder = str(path.parent)
    if folder not in sys.path:
        sys.path.insert(0, folder)
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module  # dataclasses look their module up there
    writes_bytecode, sys.dont_write_bytecode = sys.dont_write_bytecode, True
    try:  # no __pycache__ beside the scripts: deploy/block-sig-ci/ is copied into block as is
        spec.loader.exec_module(module)
    finally:
        sys.dont_write_bytecode = writes_bytecode
    return module


ci = load_script(_SCRIPT, "block_ci_allocate_pflex")
common = sys.modules["pflex_ci"]

HOSTED = "sites/site1/prod/mces/ocp4-prod-mce-site1-a/ocp4-prod-cilab-1-site1/csi/csi.yaml"
HOSTED_2 = "sites/site2/prod/mces/ocp4-prod-mce-site2-a/ocp4-prod-cilab-2-site2/csi/csi.yaml"
MCE = "sites/site2/prod/mces/ocp4-prod-mce-cilab-site2-a/in-cluster/csi/csi.yaml"
UPI = "sites/site1/prod/upi/ocp4-prod-upi-site1/csi/csi.yaml"


@pytest.fixture(autouse=True)
def _no_waiting(monkeypatch):
    monkeypatch.setattr(common, "START_BACKOFF_CAP_SECONDS", 0.0)
    monkeypatch.setattr(common.time, "sleep", lambda _s: None)


# --- what it derives, against the workflow's own code ---------------------------------


@pytest.mark.parametrize("path", [HOSTED, HOSTED_2, MCE, "sites/s/test/mces/m/no-prefix/csi/csi.yaml"])
def test_cluster_and_workflow_id_are_the_workflows(path):
    location = day2_paths.parse_csi_path(path)
    target = ci.select([path])[0]
    assert target.cluster == location.cluster
    assert target.workflow_id == allocate_pflex_segment_workflow_id(location.cluster)
    assert target.sm_cluster == day2_paths.CLUSTER_PREFIX + location.cluster


def test_only_the_two_served_shapes_are_kept_and_upi_is_logged(capsys):
    targets = ci.select([UPI, HOSTED, "README.md", "sites/site1/prod/mces/m/c/csi/values.yaml", MCE, HOSTED])
    assert [t.path for t in targets] == sorted([HOSTED, MCE])
    assert "ignored — a UPI cluster's csi folder" in capsys.readouterr().out
    with pytest.raises(day2_paths.Day2PathError):
        day2_paths.parse_csi_path(UPI)


@pytest.mark.parametrize(
    "text",
    [
        "extraValuesFile: pflex/values-pflex-s1-01.yaml\n",
        "extraValuesFile: values-pflex-s1-01.yaml   # the array\n",
        'extraValuesFile: "a/b/values-pflex-s1-01.yaml"\n',
        "other: 1\nextraValuesFile: 'values-pflex_s1.02.yaml'\nmore: [1]\n",
    ],
)
def test_the_storage_name_is_the_workflows(text):
    _value, expected = csi_folder.parse(text, "csi.yaml")
    assert ci.storage_name_from(text) == expected


@pytest.mark.parametrize(
    "text",
    [
        "",  # no key
        "extraValuesFile: a.yaml\n",  # not values-<name>.yaml
        "extraValuesFile: values-a.yaml\nextraValuesFile: values-b.yaml\n",  # twice: ambiguous
        "nested:\n  extraValuesFile: values-a.yaml\n",  # not top-level
        "extraValuesFile: 'values-a.yaml\n",  # unterminated quote
        "extraValuesFile: *anchor\n",
    ],
)
def test_anything_unsure_names_no_array(text):
    assert ci.storage_name_from(text) is None


# --- a fake workflows API and Segments Manager -----------------------------------------


class Fake:
    """Both services on one server: layer 2 arrays, runs by workflow id, the starts received."""

    def __init__(self):
        self.arrays: list[dict] = []
        self.sm_status = 200
        self.runs: dict[str, list[dict]] = {}  # id -> responses, the last one sticks
        self.on_start: dict[str, tuple[int, list[dict]]] = {}  # csi_path -> (status, the run it makes)
        self.starts: list[dict] = []
        self.run_reads: dict[str, int] = {}

    def attach(self, storage_name, cluster):
        for array in self.arrays:
            if array["storage_name"] == storage_name:
                array["clusters"].append({"cluster_name": cluster, "segments": []})
                return
        self.arrays.append({"storage_name": storage_name, "vendor": "PowerFlex", "clusters": [
            {"cluster_name": cluster, "segments": []}]})


def _handler(fake: Fake):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def _send(self, status, body):
            raw = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self):
            url = urlparse(self.path)
            if url.path == ci.LAYER2_PATH:
                if fake.sm_status != 200:
                    return self._send(fake.sm_status, {"detail": "down"})
                query = parse_qs(url.query)
                assert query["vendor"] == ["PowerFlex"]
                name = query["cluster_name"][0]
                return self._send(200, [a for a in fake.arrays if any(c["cluster_name"] == name for c in a["clusters"])])
            if url.path.startswith(ci.RUNS_PATH):
                workflow_id = url.path[len(ci.RUNS_PATH):]
                fake.run_reads[workflow_id] = fake.run_reads.get(workflow_id, 0) + 1
                responses = fake.runs.get(workflow_id)
                if not responses:
                    return self._send(404, {"detail": f"Workflow not found: {workflow_id}"})
                body = responses.pop(0) if len(responses) > 1 else responses[0]
                if body is None:
                    return self._send(404, {"detail": "not yet"})
                return self._send(200, {"workflow_id": workflow_id, **body})
            self._send(404, {"detail": "no such route"})

        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            workflow = urlparse(self.path).path.rsplit("/", 1)[-1]  # allocate- or release-pflex-segment
            fake.starts.append({**body, "workflow": workflow})
            cluster = day2_paths.parse_csi_path(body["csi_path"]).cluster
            workflow_id = f"{workflow}-{cluster}"
            status, run = fake.on_start.get(body["csi_path"], (202, [{"status": "COMPLETED", "result": {}}]))
            if status == 202:
                fake.runs[workflow_id] = list(run)
                return self._send(202, {"workflow_id": workflow_id, "run_id": "r1"})
            if status == 409:
                return self._send(409, {"detail": f"already running: {workflow_id}"})
            self._send(status, {"detail": "refused by the edge"})

    return Handler


@pytest.fixture()
def fake():
    state = Fake()
    server = ThreadingHTTPServer(("127.0.0.1", 0), _handler(state))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    state.url = f"http://127.0.0.1:{server.server_address[1]}"
    yield state
    server.shutdown()


@pytest.fixture()
def block_repo(tmp_path, monkeypatch):
    """The block sig's working tree with csi.yaml files to name, as the job's checkout."""
    monkeypatch.chdir(tmp_path)

    def write(path, storage_name="pflex-s1-01"):
        file = tmp_path / path
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(f"extraValuesFile: pflex/values-{storage_name}.yaml\n")
        return path

    return write


def _env(fake, **extra):
    return {
        "WORKFLOWS_API_URL": fake.url, "SEGMENTS_MANAGER_URL": fake.url,
        "CI_COMMIT_BRANCH": "add-csi", "CI_DEFAULT_BRANCH": "main",
        "PFLEX_POLL_SECONDS": "0", "PFLEX_TIMEOUT_SECONDS": "5", **extra,
    }


def _done(**result):
    return {"status": "COMPLETED", "progress": {"phase": "completed"}, "result": {
        "storage_name": "pflex-s1-01", "cluster_seg": "10.1.2", "changed": True, "values_path": "x/nncp-pf/values.yaml",
        "commit_sha": "abc", "segments": [{"vlan_id": 3001, "segment": "172.16.0.0/24"}], **result}}


# --- the pre-check ------------------------------------------------------------------


@pytest.mark.parametrize(
    ("attached_to", "runs", "action"),
    [
        (None, None, "start"),  # on no array
        ("pflex-s1-02", None, "start"),  # on ANOTHER array: the workflow reports it
        ("pflex-s1-01", None, "skip"),  # done, no run on record (404 = none here)
        ("pflex-s1-01", [{"status": "COMPLETED"}], "skip"),
        ("pflex-s1-01", [{"status": "RUNNING"}], "adopt"),
        ("pflex-s1-01", [{"status": "FAILED"}], "start"),  # failed after allocating: again
        ("pflex-s1-01", [{"status": "TERMINATED"}], "start"),
    ],
)
def test_the_skip_rule(fake, attached_to, runs, action):
    target = ci.select([HOSTED])[0]
    target.storage_name = "pflex-s1-01"
    if attached_to:
        fake.attach(attached_to, target.sm_cluster)
    if runs:
        fake.runs[target.workflow_id] = runs
    api = ci.Api(fake.url, verify_tls=False)
    ci.precheck(target, api, api)
    assert target.action == action, target.reason


def test_a_cluster_attached_under_the_bare_name_is_not_done(fake):
    target = ci.select([HOSTED])[0]
    target.storage_name = "pflex-s1-01"
    fake.attach("pflex-s1-01", target.cluster)  # no ocp4-: not the name the workflow writes
    api = ci.Api(fake.url, verify_tls=False)
    ci.precheck(target, api, api)
    assert target.action == "start"


def test_the_check_fails_open(fake):
    target = ci.select([HOSTED])[0]
    target.storage_name = "pflex-s1-01"
    fake.sm_status = 503
    api = ci.Api(fake.url, verify_tls=False)
    ci.precheck(target, api, api)
    assert target.action == "start"
    target.storage_name = None  # csi.yaml not understood
    fake.sm_status = 200
    ci.precheck(target, api, api)
    assert target.action == "start"
    unreachable = ci.Api("http://127.0.0.1:9", verify_tls=False)
    target.storage_name = "pflex-s1-01"
    ci.precheck(target, unreachable, unreachable)
    assert target.action == "start"


# --- start, poll, exit code -----------------------------------------------------------------


def test_several_clusters_run_together_and_one_failure_reports_all(fake, block_repo, capsys):
    files = [block_repo(HOSTED), block_repo(HOSTED_2, "pflex-s2-01"), block_repo(MCE, "pflex-s2-01")]
    mce_id = allocate_pflex_segment_workflow_id("prod-mce-cilab-site2-a")
    fake.on_start[MCE] = (202, [
        {"status": "RUNNING", "progress": {"phase": "checking-nncp-target"}},
        {"status": "FAILED", "progress": {"phase": "checking-nncp-target"},
         "error": "NncpClusterFolderMissingError: no folder"},
    ])
    fake.on_start[HOSTED] = (202, [{"status": "RUNNING", "progress": {"phase": "reading-csi-folder"}}, _done()])
    fake.on_start[HOSTED_2] = (202, [_done(changed=False, warnings=["no nncp-pf deploy config"])])

    assert ci.main(files, _env(fake)) == 1
    out = capsys.readouterr().out
    assert len(fake.starts) == 3  # every run started before any was waited for
    assert all(s["branch"] == "add-csi" and s["workflow"] == "allocate-pflex-segment" for s in fake.starts)
    assert "COMPLETED  ocp4-prod-cilab-1-site1" in out and "commit abc" in out
    assert "COMPLETED  ocp4-prod-cilab-2-site2" in out and "WARNING: no nncp-pf deploy config" in out
    assert f"FAILED     ocp4-prod-mce-cilab-site2-a ({mce_id})" in out and "NncpClusterFolderMissingError" in out
    assert "1 of 3 csi.yaml did not get their storage networks" in out


def test_an_allocated_cluster_starts_nothing(fake, block_repo, capsys):
    files = [block_repo(HOSTED)]
    target = ci.select(files)[0]
    fake.attach("pflex-s1-01", target.sm_cluster)
    fake.runs[target.workflow_id] = [{"status": "COMPLETED"}]
    assert ci.main(files, _env(fake)) == 0
    assert fake.starts == []
    assert "SKIPPED    ocp4-prod-cilab-1-site1: already on pflex-s1-01, its last run COMPLETED" in capsys.readouterr().out


def test_a_running_run_is_adopted_by_its_id(fake, block_repo):
    files = [block_repo(HOSTED)]
    fake.on_start[HOSTED] = (409, [])
    fake.runs[ci.select(files)[0].workflow_id] = [{"status": "RUNNING"}, _done()]
    assert ci.main(files, _env(fake)) == 0
    assert len(fake.starts) == 1


def test_a_run_not_visible_yet_is_polled_again(fake, block_repo):
    """In the poll loop a 404 is the server catching up — unlike the pre-check's 404."""
    files = [block_repo(HOSTED)]
    fake.on_start[HOSTED] = (202, [None, None, _done()])
    assert ci.main(files, _env(fake)) == 0
    assert fake.run_reads[ci.select(files)[0].workflow_id] == 3


def test_a_refused_start_fails_the_job(fake, block_repo, capsys):
    files = [block_repo(HOSTED)]
    fake.on_start[HOSTED] = (422, [])
    assert ci.main(files, _env(fake)) == 1
    assert "REFUSED" in capsys.readouterr().out


def test_a_423_while_the_clusters_release_runs_is_refused_never_adopted(fake, block_repo, capsys):
    """The allocate route answers 423 (not 409) while release-pflex-segment runs for the
    cluster: a 409 would be adopted as this job's own run, and an old run's outcome reported."""
    files = [block_repo(HOSTED)]
    fake.on_start[HOSTED] = (423, [])
    target = ci.select(files)[0]
    fake.runs[target.workflow_id] = [{"status": "COMPLETED", "result": {}}]  # an OLD allocate run
    assert ci.main(files, _env(fake)) == 1
    assert "REFUSED" in capsys.readouterr().out
    assert fake.run_reads.get(target.workflow_id, 0) == 0  # its id was never adopted and polled
    assert len(fake.starts) == 1  # and not retried within the job


def test_the_deadline_fails_the_job_and_names_the_run(fake, block_repo, capsys):
    files = [block_repo(HOSTED)]
    fake.on_start[HOSTED] = (202, [{"status": "RUNNING", "progress": {"phase": "allocating-layer2-segments"}}])
    assert ci.main(files, _env(fake, PFLEX_TIMEOUT_SECONDS="0")) == 1
    out = capsys.readouterr().out
    assert "RUNNING    ocp4-prod-cilab-1-site1 (allocate-pflex-segment-prod-cilab-1-site1)" in out
    assert "still RUNNING after 0s" in out


def test_a_lost_start_is_retried(fake, block_repo, monkeypatch):
    files = [block_repo(HOSTED)]
    answers = iter([(0, {"detail": "no answer"}), (503, {"detail": "gateway"})])
    real = ci.Api.request

    def flaky(self, method, path, body=None):
        if method == "POST":
            nxt = next(answers, None)
            if nxt is not None:
                return nxt
        return real(self, method, path, body)

    monkeypatch.setattr(ci.Api, "request", flaky)
    assert ci.main(files, _env(fake)) == 0
    assert len(fake.starts) == 1


@pytest.mark.parametrize(
    ("drop", "branch"), [("WORKFLOWS_API_URL", "x"), ("SEGMENTS_MANAGER_URL", "x"), ("CI_COMMIT_BRANCH", "x"), (None, "main")]
)
def test_it_refuses_to_run_misconfigured(fake, drop, branch):
    env = _env(fake, CI_COMMIT_BRANCH=branch)
    if drop:
        env.pop(drop)
    assert ci.main([HOSTED], env) == 1
    assert fake.starts == []


def _mr_env(fake, **extra):
    """What a merge request's tenant child pipeline sees: no CI_COMMIT_BRANCH, the MR's branches."""
    env = _env(fake, **{"CI_MERGE_REQUEST_SOURCE_BRANCH_NAME": "add-csi", "CI_MERGE_REQUEST_TARGET_BRANCH_NAME": "main",
                        "CI_MERGE_REQUEST_SOURCE_PROJECT_ID": "15", "CI_MERGE_REQUEST_PROJECT_ID": "15",
                        "CI_PROJECT_ID": "15", **extra})
    env.pop("CI_COMMIT_BRANCH")
    return env


def test_in_a_merge_request_the_branch_is_its_source(fake, block_repo):
    files = [block_repo(HOSTED)]
    fake.on_start[HOSTED] = (202, [_done()])
    assert ci.main(files, _mr_env(fake)) == 0
    assert [s["branch"] for s in fake.starts] == ["add-csi"]


def test_the_merge_requests_source_wins_over_a_commit_branch(fake, block_repo):
    files = [block_repo(HOSTED)]
    fake.on_start[HOSTED] = (202, [_done()])
    assert ci.main(files, _mr_env(fake, CI_COMMIT_BRANCH="something-else")) == 0
    assert [s["branch"] for s in fake.starts] == ["add-csi"]


def test_a_merge_request_from_a_fork_is_refused(fake, block_repo, capsys):
    files = [block_repo(HOSTED)]
    # the pipeline runs in the fork: CI_PROJECT_ID is the fork's, only the target differs
    assert ci.main(files, _mr_env(fake, CI_MERGE_REQUEST_SOURCE_PROJECT_ID="99", CI_PROJECT_ID="99")) == 1
    assert fake.starts == []
    assert "fork" in capsys.readouterr().out


def test_a_merge_request_into_another_branch_from_the_default_one_is_refused(fake, block_repo):
    files = [block_repo(HOSTED)]
    env = _mr_env(fake, CI_MERGE_REQUEST_SOURCE_BRANCH_NAME="main", CI_MERGE_REQUEST_TARGET_BRANCH_NAME="release")
    assert ci.main(files, env) == 1
    assert fake.starts == []


# --- the CI files: a mistake there blocks every merge request ---------------------------

_CI_DIR = _SCRIPT.parent.parent
_CHILD_RULE = "$CI_PIPELINE_SOURCE =~ /^(pipeline|child_pipeline|parent_pipeline)$/"


def _ci_yaml(name):
    import yaml

    return yaml.safe_load((_CI_DIR / name).read_text(encoding="utf-8"))


def _jobs(tenant: dict) -> dict:
    """The visible jobs, each with its `extends` template folded in as GitLab merges it."""
    jobs = {}
    for name, job in tenant.items():
        if name in ("stages", "variables", "default") or name.startswith("."):
            continue
        merged = {}
        for template in ([job["extends"]] if isinstance(job.get("extends"), str) else job.get("extends", [])):
            assert template.startswith("."), f"{name} extends a visible job"
            merged.update(tenant[template])
        merged.update({k: v for k, v in job.items() if k != "extends"})
        jobs[name] = merged
    return jobs


def test_the_tenant_file_is_a_valid_child_config():
    tenant = _ci_yaml(".gitlab-ci-tenant.yml")
    assert "include" not in tenant  # the jobs are inline, as the other sigs' tenant jobs are
    jobs = _jobs(tenant)
    assert list(jobs) == ["release-pflex-segment", "allocate-pflex-segment"], "a child with no visible job fails tenant-ci"
    # Release first: freed /24s before another cluster of the merge request takes from the array,
    # and nothing allocated behind a release the job refused.
    assert tenant["stages"] == ["release-pflex-segment", "allocate-pflex-segment"]
    for name, job in jobs.items():
        assert job["stage"] == name, name
        # Every job runs in the MR's child pipeline, and NOTHING may drop it there: a child
        # that comes up empty fails tenant-ci, which blocks the merge request.
        assert job["rules"] == [{"if": _CHILD_RULE}], name
        assert "only" not in job and "except" not in job and "when" not in job, name
        assert job["script"] == [f"python3 scripts/{name.replace('-', '_')}.py"], name
        assert job["variables"]["GIT_DEPTH"] == "0" and job["tags"] and job["image"] == "$PFLEX_CI_IMAGE", name


def test_only_the_tenant_file_and_scripts_are_shipped():
    # .gitlab-ci.yml is the platform's (CODEOWNERS), and the platform's own CI treats a `ci/`
    # folder as its templates: block's files are the tenant file and scripts/ (the ocp sig's
    # shape), nothing day2's ApplicationSets or path checks read (sites/, defaults/, operators/).
    shipped = sorted(str(f.relative_to(_CI_DIR)) for f in _CI_DIR.rglob("*") if f.is_file() and "__pycache__" not in f.parts)
    assert shipped == [
        ".gitlab-ci-tenant.yml", "scripts/README.md", "scripts/allocate_pflex_segment.py",
        "scripts/pflex_ci.py", "scripts/release_pflex_segment.py",
    ]


# --- which files: a real git repo -----------------------------------------------------------


def _git(repo, *args):
    subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True, text=True)


def test_only_csi_yaml_the_branch_adds_are_new(tmp_path, monkeypatch):
    origin = tmp_path / "origin"
    origin.mkdir()
    _git(origin, "init", "-q", "-b", "main")
    _git(origin, "config", "user.email", "t@t"), _git(origin, "config", "user.name", "t")
    for path in (HOSTED, HOSTED_2):
        file = origin / path
        file.parent.mkdir(parents=True)
        file.write_text("extraValuesFile: values-pflex-s1-01.yaml\n")
    _git(origin, "add", "-A"), _git(origin, "commit", "-qm", "main")
    clone = tmp_path / "clone"
    subprocess.run(["git", "clone", "-q", str(origin), str(clone)], check=True)
    _git(clone, "config", "user.email", "t@t"), _git(clone, "config", "user.name", "t")
    _git(clone, "switch", "-qc", "add-csi")
    (clone / HOSTED).write_text("extraValuesFile: values-pflex-s1-01.yaml\nmore: 1\n")  # edited: not new
    moved = HOSTED_2.replace("ocp4-prod-cilab-2-site2", "ocp4-prod-cilab-3-site2")
    (clone / moved).parent.mkdir(parents=True)
    _git(clone, "mv", HOSTED_2, moved)  # moved to another cluster: new THERE
    (clone / MCE).parent.mkdir(parents=True)
    (clone / MCE).write_text("extraValuesFile: values-pflex-s2-01.yaml\n")
    _git(clone, "add", "-A"), _git(clone, "commit", "-qm", "branch")
    (origin / "sites" / "site9").mkdir()  # main moves on after the branch left it
    (origin / "sites" / "site9" / "x").write_text("x")
    _git(origin, "add", "-A"), _git(origin, "commit", "-qm", "later")

    monkeypatch.chdir(clone)
    assert [t.path for t in ci.select(ci.added_files("main"))] == sorted([moved, MCE])

    # A merged-results pipeline checks out the branch MERGED onto the target as it is now:
    # what the branch adds is still exactly the same.
    _git(clone, "fetch", "-q", "origin", "main")
    _git(clone, "switch", "-q", "--detach", "origin/main")
    _git(clone, "merge", "-q", "--no-ff", "-m", "merged result", "add-csi")
    assert [t.path for t in ci.select(ci.added_files("main"))] == sorted([moved, MCE])
