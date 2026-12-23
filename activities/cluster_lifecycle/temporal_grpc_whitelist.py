"""The temporal-grpc Route's allow-list in git, for allocate-segment and release-segment.

The hub's `temporal-grpc-route` release (a passthrough Route to an nginx TLS
proxy in front of temporal-frontend) admits remote activity workers by SOURCE
NETWORK only: Temporal has no authentication of its own. Its chart value
`ipWhitelist` lists the networks, in the release's values file in
redbull-platform (TEMPORAL_GRPC_VALUES_REPO_URL / TEMPORAL_GRPC_VALUES_PATH),
whose default branch Argo CD deploys:

    ipWhitelist:
      - 10.1.0.0/24                   # entries a person wrote stay as written
      - 10.20.90.0/24  # ocp4-prod-herzi-site1-a      ← added by allocate-segment

allocate-segment (temporal_grpc_whitelist=true) adds the cluster's segment once
the allocation is verified; release-segment removes it before the segment goes
back to the pool, so a cluster that is given the segment next never inherits
the access.

Plain parameters, no settings and no Temporal (CLAUDE.md §1); git through
activities/git_repo.py: ONE fresh clone per attempt holds the check and the
push, a rejected push is the retryable ValuesRepoGitError, and the retry
re-clones and meets its own line as "already so".

What is this module's:
  * the file is edited as TEXT, one line added or removed, so every comment and
    every other key stays byte for byte; then it is parsed again and refused
    unless `ipWhitelist` now holds exactly what was meant and nothing else in
    the file moved.
  * `ipWhitelist` must be a top-level BLOCK list, one value per line with an
    optional `# comment`, or `[]`. Anything else (the chart's older one-string
    form, a flow list, a value spread over lines) is
    TemporalGrpcWhitelistFileError: a person rewrites it once, as a list.
  * "already there" is judged on the NETWORK (`10.20.90.0/24` and
    `"10.20.90.0/24"` are one entry); a removal takes out every line equal to
    it, and only those. A broader entry that covers the segment is not this
    module's to judge, and is left alone.
  * a removal never leaves the list EMPTY: an empty allow-list admits every
    source (and the chart refuses to render one) — refused instead.
"""

from __future__ import annotations

import ipaddress
import re
from collections.abc import Callable
from pathlib import Path

from activities import day1_repo, git_repo
from activities.cluster_lifecycle import sig_tree
from shared.exceptions import TemporalGrpcWhitelistFileError
from shared.models.segment_lifecycle import TemporalGrpcWhitelistChange, TemporalGrpcWhitelistRequest

# Who each commit is by. Hard-coded, like every writer's identity.
ADD_AUTHOR = git_repo.GitIdentity(name="allocate-segment-workflow", email="allocate-segment-workflow@redbull.local")
REMOVE_AUTHOR = git_repo.GitIdentity(name="release-segment-workflow", email="release-segment-workflow@redbull.local")

REPO = "redbull-platform"
WHITELIST_KEY = "ipWhitelist"
_ITEM_INDENT = "  "

_KEY_LINE = re.compile(rf"^{WHITELIST_KEY}:(?P<rest>.*)$")
# One entry: `- value`, the value optionally quoted, an optional comment.
_ITEM = re.compile(r"""^(?P<indent>[ ]*)-[ ]+(?P<q>["']?)(?P<value>[^\s"'#]+)(?P=q)[ \t]*(?:#.*)?$""")
_BLANK_OR_COMMENT = re.compile(r"^[ \t]*(?:#.*)?$")
# What the cluster's name may put in the entry's comment.
_COMMENT_UNSAFE = re.compile(r"[^A-Za-z0-9._-]")


def network_of(value: str, where: str) -> ipaddress.IPv4Network | ipaddress.IPv6Network:
    """`value` as a network (a bare address is its /32 or /128); TemporalGrpcWhitelistFileError if not one."""
    try:
        return ipaddress.ip_network(value.strip(), strict=False)
    except ValueError:
        raise TemporalGrpcWhitelistFileError(f"{where}: {value[:100]!r} is not an IP network") from None


def _segment(cidr: str) -> ipaddress.IPv4Network | ipaddress.IPv6Network:
    """The request's segment: a network written as one (no host bits), or refused."""
    try:
        return ipaddress.ip_network(cidr.strip(), strict=True)
    except ValueError:
        raise TemporalGrpcWhitelistFileError(
            f"segment {cidr[:100]!r} is not a CIDR network — nothing was written"
        ) from None


class _Block:
    """Where `ipWhitelist` is in the file's lines: its key line and each entry line."""

    def __init__(self, lines: list[str], where: str) -> None:
        keys = [index for index, line in enumerate(lines) if _KEY_LINE.match(line)]
        if len(keys) != 1:
            raise TemporalGrpcWhitelistFileError(
                f"{where} has {'no' if not keys else len(keys)} top-level `{WHITELIST_KEY}:` line"
                f"{'' if not keys else 's'} — it must have exactly one, at the start of a line"
            )
        self.key = keys[0]
        rest = _KEY_LINE.match(lines[self.key]).group("rest")  # type: ignore[union-attr]
        value, hash_mark, comment = rest.partition("#")
        self.key_comment = f"  #{comment}" if hash_mark else ""
        self.inline_empty = value.strip() == "[]"
        if value.strip() not in ("", "[]"):
            raise TemporalGrpcWhitelistFileError(
                f"{where}:{self.key + 1}: `{WHITELIST_KEY}` must be a block list (`- <cidr>` per line) or `[]`, "
                f"not {value.strip()[:100]!r} — rewrite it as a list once (the chart takes both), then run again"
            )
        self.items: list[tuple[int, str, str]] = []  # (line index, indent, value)
        for index in range(self.key + 1, len(lines)):
            line = lines[index]
            item = _ITEM.match(line)
            if item and not self.inline_empty:
                self.items.append((index, item.group("indent"), item.group("value")))
            elif _BLANK_OR_COMMENT.match(line):
                continue
            elif not line[:1].isspace() and not line.startswith("-"):
                break  # the next top-level key
            else:
                raise TemporalGrpcWhitelistFileError(
                    f"{where}:{index + 1}: {line.strip()[:100]!r} is not an entry this workflow edits — "
                    f"`{WHITELIST_KEY}` takes one value per line (`- <cidr>`, an optional `# comment`)"
                )


def _lines(text: str) -> tuple[list[str], str, bool]:
    newline = "\r\n" if "\r\n" in text else "\n"
    return text.splitlines(), newline, text.endswith(("\n", "\r"))


def _join(lines: list[str], newline: str, trailing: bool) -> str:
    return newline.join(lines) + (newline if trailing else "")


def _listed(text: str, where: str) -> tuple[dict, list]:
    """The document and its `ipWhitelist` as networks, refusing what this module does not edit."""
    document, problems = day1_repo.load_yaml(text, where)
    if not isinstance(document, dict):
        reason = f": {problems[0][:300]}" if problems else ""
        raise TemporalGrpcWhitelistFileError(f"{where} is not one YAML mapping{reason}")
    listed = document.get(WHITELIST_KEY)
    if listed is None:
        listed = []
    if not isinstance(listed, list) or not all(isinstance(entry, str) for entry in listed):
        raise TemporalGrpcWhitelistFileError(
            f"{where}: `{WHITELIST_KEY}` must be a list of networks (got {type(listed).__name__}) — rewrite it "
            "as a block list once (the chart takes both), then run again"
        )
    return document, [network_of(entry, where) for entry in listed]


def _checked(before: str, after: str, wanted: list, where: str) -> str:
    """`after`, once it parses to `wanted` with every other key as `before` had it."""
    old, _ = _listed(before, where)
    new, networks = _listed(after, where)
    others_moved = {k: v for k, v in old.items() if k != WHITELIST_KEY} != {
        k: v for k, v in new.items() if k != WHITELIST_KEY
    }
    if networks != wanted or others_moved:
        # The text edit and the parser disagree: never push what was not meant.
        raise TemporalGrpcWhitelistFileError(
            f"{where}: the edited file does not read back as intended (`{WHITELIST_KEY}` "
            f"{[str(n) for n in networks]}, expected {[str(n) for n in wanted]}"
            f"{', and another key moved' if others_moved else ''}) — nothing was pushed"
        )
    return after


def added(text: str, cidr: str, cluster: str, where: str) -> str | None:
    """The file with `cidr` appended to `ipWhitelist`, or None when it already lists it."""
    segment = _segment(cidr)
    _, networks = _listed(text, where)
    if segment in networks:
        return None
    lines, newline, trailing = _lines(text)
    block = _Block(lines, where)
    comment = _COMMENT_UNSAFE.sub("", cluster)[:100]
    if block.items:
        index, indent, _ = block.items[-1]
    else:
        index, indent = block.key, _ITEM_INDENT
        lines[block.key] = f"{WHITELIST_KEY}:{block.key_comment}"
    lines.insert(index + 1, f"{indent}- {segment}" + (f"  # {comment}" if comment else ""))
    return _checked(text, _join(lines, newline, trailing), [*networks, segment], where)


def removed(text: str, cidr: str, where: str) -> str | None:
    """The file without the `ipWhitelist` lines equal to `cidr`, or None when it lists none."""
    segment = _segment(cidr)
    _, networks = _listed(text, where)
    if segment not in networks:
        return None
    remaining = [network for network in networks if network != segment]
    if not remaining:
        raise TemporalGrpcWhitelistFileError(
            f"{where}: {segment} is the last entry of `{WHITELIST_KEY}`, and an empty allow-list admits every "
            "source — nothing was removed. Add the hub's own networks (or remove the Route), then run again"
        )
    lines, newline, trailing = _lines(text)
    block = _Block(lines, where)
    drop = {index for index, _, value in block.items if network_of(value, where) == segment}
    kept = [line for index, line in enumerate(lines) if index not in drop]
    return _checked(text, _join(kept, newline, trailing), remaining, where)


def _read(root: Path, path: str) -> str:
    where = f"{path} in {REPO}"
    link = sig_tree.link_in(root, path)
    if link is not None:
        raise TemporalGrpcWhitelistFileError(f"{where}: `{link}` is a symbolic link — nothing is written through one")
    target = root / path
    if not target.exists():
        raise TemporalGrpcWhitelistFileError(
            f"{where} does not exist — TEMPORAL_GRPC_VALUES_PATH must name the temporal-grpc-route values file"
        )
    if not target.is_file() or target.stat().st_size > sig_tree.MAX_FILE_BYTES:
        raise TemporalGrpcWhitelistFileError(f"{where} is not a values file this workflow can edit")
    try:
        return target.read_bytes().decode("utf-8")
    except UnicodeDecodeError:
        raise TemporalGrpcWhitelistFileError(f"{where} is not UTF-8 text") from None


async def _edit(
    *, repo_url: str, token: str, path: str, edit: Callable[[str], str | None], present: bool,
    message: str, author: git_repo.GitIdentity,
) -> TemporalGrpcWhitelistChange:
    branch = await git_repo.default_branch(repo_url=repo_url, token=token, repo=REPO)
    async with git_repo.fresh_clone(
        repo_url=repo_url, token=token, repo=REPO, prefix="temporal-grpc-", branch=branch,
        missing_message=f"the {REPO} repo's default branch {branch!r} vanished between ls-remote and the clone",
    ) as clone:
        new = edit(_read(clone.path, path))
        if new is None:
            return TemporalGrpcWhitelistChange(configured=True, present=present, changed=False, path=path, branch=branch)
        (clone.path / path).write_bytes(new.encode("utf-8"))
        sha = await clone.commit_and_push(paths=[path], message=message, author=author)
        return TemporalGrpcWhitelistChange(
            configured=True, present=present, changed=True, path=path, branch=branch, commit_sha=sha
        )


async def add(*, repo_url: str, token: str, path: str, request: TemporalGrpcWhitelistRequest) -> TemporalGrpcWhitelistChange:
    """The segment in `ipWhitelist` on redbull-platform's default branch: pushed, or already listed."""
    segment = _segment(request.cidr)
    return await _edit(
        repo_url=repo_url, token=token, path=path, present=True, author=ADD_AUTHOR,
        edit=lambda text: added(text, request.cidr, request.cluster, f"{path} in {REPO}"),
        message=f"chore: temporal-grpc ipWhitelist += {segment} ({request.cluster[:100]}) [allocate-segment-workflow]",
    )


async def remove(
    *, repo_url: str, token: str, path: str, request: TemporalGrpcWhitelistRequest
) -> TemporalGrpcWhitelistChange:
    """The segment out of `ipWhitelist` on redbull-platform's default branch: pushed, or not listed."""
    segment = _segment(request.cidr)
    return await _edit(
        repo_url=repo_url, token=token, path=path, present=False, author=REMOVE_AUTHOR,
        edit=lambda text: removed(text, request.cidr, f"{path} in {REPO}"),
        message=f"chore: temporal-grpc ipWhitelist -= {segment} ({request.cluster[:100]}) [release-segment-workflow]",
    )
