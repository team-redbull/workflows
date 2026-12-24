"""temporal_grpc_whitelist: the temporal-grpc Route's ipWhitelist, as text and against REAL local bare repos.

A bare repo stands in for redbull-platform's GitLab project. Pinned: one line
added or removed and every other byte kept, "already there" judged on the
network, the shapes refused (a string, a flow list, an unparsed entry, an
empty result), a second run pushing nothing, a raced push converging, and the
token never in an error.
"""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest
import yaml

from activities import git_repo
from activities.cluster_lifecycle import temporal_grpc_whitelist as whitelist
from shared.exceptions import TemporalGrpcWhitelistFileError, ValuesBranchNotFoundError, ValuesRepoGitError
from shared.models.segment_lifecycle import TemporalGrpcWhitelistRequest

PATH = "gitops/services/temporal-grpc-route/values.yaml"
WHERE = "values.yaml"
CLUSTER = "ocp4-prod-herzi-site1-a"
SEGMENT = "10.20.90.0/24"
TOKEN = "glpat-not-a-real-token"
VALUES = (
    "# The hub's temporal-grpc-route release.\n"
    'routeHost: "temporal-grpc.apps.hub.example"\n'
    "\n"
    "# Remote workers' networks.\n"
    "ipWhitelist:\n"
    "  - 10.1.0.0/24        # hub egress\n"
    '  - "10.30.0.0/24"\n'
    "\n"
    "replicaCount: 2\n"
)


def _request(cidr: str = SEGMENT, cluster: str = CLUSTER) -> TemporalGrpcWhitelistRequest:
    return TemporalGrpcWhitelistRequest(cidr=cidr, cluster=cluster)


def _listed(text: str) -> list[str]:
    return yaml.safe_load(text)["ipWhitelist"]


class TestAdded:
    def test_one_line_is_appended_after_the_last_entry_and_nothing_else_moves(self):
        after = whitelist.added(VALUES, SEGMENT, CLUSTER, WHERE)
        assert after == VALUES.replace(
            '  - "10.30.0.0/24"\n', f'  - "10.30.0.0/24"\n  - {SEGMENT}  # {CLUSTER}\n'
        )

    @pytest.mark.parametrize("entry", ["10.20.90.0/24", '"10.20.90.0/24"', "'10.20.90.0/24'  # someone"])
    def test_a_network_already_listed_however_written_is_already_so(self, entry):
        text = VALUES.replace("  - 10.1.0.0/24", f"  - {entry}\n  - 10.1.0.0/24")
        assert whitelist.added(text, SEGMENT, CLUSTER, WHERE) is None

    @pytest.mark.parametrize("empty", ["ipWhitelist: []\n", "ipWhitelist:\n", "ipWhitelist: []  # none yet\n"])
    def test_an_empty_list_becomes_a_block_list(self, empty):
        after = whitelist.added(f"routeHost: x\n{empty}replicaCount: 2\n", SEGMENT, CLUSTER, WHERE)
        assert _listed(after) == [SEGMENT]
        assert f"\n  - {SEGMENT}  # {CLUSTER}\nreplicaCount: 2\n" in after

    def test_entries_at_column_zero_keep_their_indent(self):
        after = whitelist.added("ipWhitelist:\n- 10.1.0.0/24\n", SEGMENT, CLUSTER, WHERE)
        assert after == f"ipWhitelist:\n- 10.1.0.0/24\n- {SEGMENT}  # {CLUSTER}\n"

    def test_the_cluster_cannot_put_anything_but_its_name_in_the_comment(self):
        after = whitelist.added("ipWhitelist: []\n", SEGMENT, "evil\n- 0.0.0.0/0 #", WHERE)
        assert _listed(after) == [SEGMENT]
        # No newline, space, `#` or `/` survives: it stays one comment on one line.
        assert after == f"ipWhitelist:\n  - {SEGMENT}  # evil-0.0.0.00\n"

    def test_crlf_files_stay_crlf(self):
        text = VALUES.replace("\n", "\r\n")
        after = whitelist.added(text, SEGMENT, CLUSTER, WHERE)
        assert "\n" not in after.replace("\r\n", "")
        assert _listed(after)[-1] == SEGMENT

    @pytest.mark.parametrize(
        ("text", "why"),
        [
            ('ipWhitelist: "10.1.0.0/24 10.30.0.0/24"\n', "block list"),
            ("ipWhitelist: [10.1.0.0/24]\n", "block list"),
            ("routeHost: x\n", "no top-level"),
            ("ipWhitelist:\n  - 10.1.0.0/24\n  -\n    10.2.0.0/24\n", "not an entry"),
            ("ipWhitelist:\n  - not-a-network\n", "not an IP network"),
            ("- a\n- b\n", "not one YAML mapping"),
            ("ipWhitelist: [\n", "not one YAML mapping"),
        ],
    )
    def test_a_shape_it_does_not_edit_is_refused(self, text, why):
        with pytest.raises(TemporalGrpcWhitelistFileError, match=why):
            whitelist.added(text, SEGMENT, CLUSTER, WHERE)

    @pytest.mark.parametrize("cidr", ["10.20.90.1/24", "not-a-cidr", "10.20.90.0/33"])
    def test_a_segment_that_is_no_network_is_refused(self, cidr):
        with pytest.raises(TemporalGrpcWhitelistFileError, match="not a CIDR"):
            whitelist.added(VALUES, cidr, CLUSTER, WHERE)


class TestRemoved:
    def test_only_the_lines_equal_to_the_network_go(self):
        text = whitelist.added(VALUES, SEGMENT, CLUSTER, WHERE)
        assert whitelist.removed(text, SEGMENT, WHERE) == VALUES

    def test_a_quoted_entry_a_person_wrote_is_removed_too(self):
        text = VALUES.replace('  - "10.30.0.0/24"\n', '  - "10.30.0.0/24"\n  - "10.20.90.0/24"  # by hand\n')
        assert whitelist.removed(text, SEGMENT, WHERE) == VALUES

    def test_not_listed_is_already_so(self):
        assert whitelist.removed(VALUES, SEGMENT, WHERE) is None

    def test_a_broader_entry_is_not_its_to_judge(self):
        text = VALUES.replace("10.30.0.0/24", "10.20.0.0/16")
        assert whitelist.removed(text, SEGMENT, WHERE) is None

    def test_the_last_entry_is_never_removed(self):
        with pytest.raises(TemporalGrpcWhitelistFileError, match="admits every source"):
            whitelist.removed(f"ipWhitelist:\n  - {SEGMENT}\n", SEGMENT, WHERE)


# --- against a real bare repo ---------------------------------------------------------------


def _git(*args: str, cwd: Path) -> str:
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True).stdout


def _bare(root: Path, files: dict[str, str], *, branch: str = "main") -> Path:
    bare = root / "redbull-platform.git"
    _git("init", "-q", "--bare", f"--initial-branch={branch}", str(bare), cwd=root)
    seed = root / "seed"
    _git("clone", "-q", str(bare), str(seed), cwd=root)
    for relative, content in files.items():
        (seed / relative).parent.mkdir(parents=True, exist_ok=True)
        (seed / relative).write_text(content)
    _git("add", "-A", cwd=seed)
    _git("-c", "user.name=seed", "-c", "user.email=seed@test", "commit", "-q", "-m", "seed", cwd=seed)
    _git("push", "-q", "origin", f"HEAD:{branch}", cwd=seed)
    return bare


def _show(origin: Path, branch: str = "main") -> str:
    return _git("show", f"{branch}:{PATH}", cwd=origin)


def _head(origin: Path, branch: str = "main") -> str:
    return _git("rev-parse", branch, cwd=origin).strip()


async def _add(origin: Path, request: TemporalGrpcWhitelistRequest | None = None, token: str = ""):
    return await whitelist.add(repo_url=str(origin), token=token, path=PATH, request=request or _request())


async def _remove(origin: Path, request: TemporalGrpcWhitelistRequest | None = None, token: str = ""):
    return await whitelist.remove(repo_url=str(origin), token=token, path=PATH, request=request or _request())


class TestAddInGit:
    async def test_it_pushes_the_line_to_the_default_branch(self, tmp_path):
        origin = _bare(tmp_path, {PATH: VALUES})
        change = await _add(origin)
        assert change.configured and change.present and change.changed
        assert change.path == PATH and change.branch == "main"
        assert change.commit_sha == _head(origin)
        assert _listed(_show(origin)) == ["10.1.0.0/24", "10.30.0.0/24", SEGMENT]
        assert _git("log", "-1", "--format=%an %s", "main", cwd=origin).strip() == (
            f"allocate-segment-workflow chore: temporal-grpc ipWhitelist += {SEGMENT} ({CLUSTER}) "
            "[allocate-segment-workflow]"
        )

    async def test_a_master_default_branch_is_used_as_found(self, tmp_path):
        origin = _bare(tmp_path, {PATH: VALUES}, branch="master")
        change = await _add(origin)
        assert change.branch == "master" and SEGMENT in _listed(_show(origin, "master"))

    async def test_a_second_run_pushes_nothing(self, tmp_path):
        origin = _bare(tmp_path, {PATH: VALUES})
        await _add(origin)
        head = _head(origin)
        again = await _add(origin)
        assert again.present and not again.changed and again.commit_sha is None
        assert _head(origin) == head

    async def test_a_missing_file_is_refused_and_nothing_is_pushed(self, tmp_path):
        origin = _bare(tmp_path, {"README.md": "x\n"})
        head = _head(origin)
        with pytest.raises(TemporalGrpcWhitelistFileError, match="does not exist"):
            await _add(origin)
        assert _head(origin) == head

    async def test_nothing_is_written_through_a_symbolic_link(self, tmp_path):
        origin = _bare(tmp_path, {"elsewhere.yaml": VALUES})
        seed = tmp_path / "seed"
        (seed / PATH).parent.mkdir(parents=True, exist_ok=True)
        (seed / PATH).symlink_to(seed / "elsewhere.yaml")
        _git("add", "-A", cwd=seed)
        _git("-c", "user.name=seed", "-c", "user.email=seed@test", "commit", "-q", "-m", "link", cwd=seed)
        _git("push", "-q", "origin", "HEAD:main", cwd=seed)
        with pytest.raises(TemporalGrpcWhitelistFileError, match="symbolic link"):
            await _add(origin)

    async def test_a_push_rejected_because_the_branch_moved_is_retryable_and_the_retry_converges(
        self, tmp_path, monkeypatch
    ):
        origin = _bare(tmp_path, {PATH: VALUES})
        real = git_repo.commit_and_push

        async def raced(clone_dir, **kwargs):
            seed = tmp_path / "seed"
            (seed / "other.txt").write_text("someone else\n")
            _git("add", "-A", cwd=seed)
            _git("-c", "user.name=x", "-c", "user.email=x@test", "commit", "-q", "-m", "race", cwd=seed)
            _git("push", "-q", "origin", "HEAD:main", cwd=seed)
            return await real(clone_dir, **kwargs)

        monkeypatch.setattr(git_repo, "commit_and_push", raced)
        with pytest.raises(ValuesRepoGitError):
            await _add(origin)
        monkeypatch.setattr(git_repo, "commit_and_push", real)
        change = await _add(origin)
        assert change.changed and SEGMENT in _listed(_show(origin))

    async def test_an_unreachable_repo_stays_retryable(self, tmp_path):
        with pytest.raises((ValuesRepoGitError, ValuesBranchNotFoundError)):
            await _add(tmp_path / "missing.git")

    async def test_the_token_is_never_in_an_error(self, tmp_path):
        with pytest.raises(ValuesRepoGitError) as raised:
            await whitelist.add(
                repo_url="https://127.0.0.1:1/redbull/redbull-platform.git", token=TOKEN, path=PATH,
                request=_request(),
            )
        assert TOKEN not in str(raised.value)


class TestRemoveInGit:
    async def test_it_pushes_the_removal(self, tmp_path):
        origin = _bare(tmp_path, {PATH: VALUES})
        await _add(origin)
        change = await _remove(origin)
        assert change.configured and not change.present and change.changed
        assert _show(origin) == VALUES
        assert _git("log", "-1", "--format=%an", "main", cwd=origin).strip() == "release-segment-workflow"

    async def test_not_listed_pushes_nothing(self, tmp_path):
        origin = _bare(tmp_path, {PATH: VALUES})
        head = _head(origin)
        change = await _remove(origin)
        assert not change.present and not change.changed and change.commit_sha is None
        assert _head(origin) == head
