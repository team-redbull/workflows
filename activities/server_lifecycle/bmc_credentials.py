"""A STANDALONE server's own BMC login, from the Secret mounted as files.

Plain parameters, no settings and no Temporal (activities.py passes the
directory), so it is tested with a temporary directory.

A STANDALONE machine — read by server-scan's standalone Redfish collector, a
manufacturer it does not model — has a login of its own, not a vendor's. The
operator keeps them in ONE Secret, two keys per server:

    <server name>.username
    <server name>.password

mounted read-only as a volume (every key a file). Files rather than env on
purpose: the kubelet updates a mounted Secret in place, so an entry added for a
new server is read by the next install without a rollout, and no password sits
in the process environment.

The name is looked for lowercased first — as the BareMetalHost and its Secret
are named, and as Kubernetes shows it — then as server-scan spells it (an
uppercase serial), so either spelling an operator copies works. The name is
never a path: add-server-to-mce refuses one that cannot be a Kubernetes name
before any of this runs, and it is checked again here.
"""

from __future__ import annotations

from pathlib import Path

from shared.bmc_address import is_k8s_resource_name


def _spellings(server_name: str) -> list[str]:
    """The key stems to look for, in order, each once."""
    return list(dict.fromkeys([server_name.lower(), server_name]))


def _read_value(path: Path) -> str | None:
    """One key's value without the line ending `--from-file` often leaves; None when absent or empty."""
    try:
        value = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return None
    value = value.rstrip("\r\n")
    return value or None


def entry_keys(server_name: str) -> tuple[str, str]:
    """The two Secret keys a server's login is expected under (its lowercased name)."""
    stem = server_name.lower()
    return f"{stem}.username", f"{stem}.password"


def read_server_login(directory: str, server_name: str) -> tuple[str, str] | None:
    """This server's (username, password), or None when the Secret holds no complete entry.

    A half entry (a username with no password) is None too: a blank password
    reaches the BMC as a real, lockout-counted login. Any read error other
    than a missing file — a mount the pod cannot read — is raised as it is, for
    the activity to retry.
    """
    if not directory or "/" in server_name or not is_k8s_resource_name(server_name):
        return None
    base = Path(directory)
    for stem in _spellings(server_name):
        username = _read_value(base / f"{stem}.username")
        password = _read_value(base / f"{stem}.password")
        if username and password:
            return username, password
    return None
