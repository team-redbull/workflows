"""The MCEs named BEFORE the naming convention — read for their site, until they are gone.

The convention names an MCE `ocp4-<lifecycle>-mce-<site>-<id>`
(`shared/cluster_names.parse_mce_cluster`, unchanged and strict). Three MCEs
predate it and are going away: `ocp4-mce-<site>` (prod) and
`ocp4-mce-<site>-prep` (prep). Until they are deleted they must take VMs, and
a VM needs its MCE's SITE: it names the VM (`ocp-<flavor>-kv<cpu>-<site>-…`)
and picks the day1 folder its KV clusters are listed from. So this module
reads the site out of the legacy SHAPE (the operator, 2026-12-23).

Only the shape is here, never a name: the real names carry real site names,
which are written only where the MCEs run. `<site>` is ONE word (letters and
digits), so a convention name missing its lifecycle (`ocp4-mce-five-a`) is
refused, not read as site `five-a`. The two shapes cannot overlap: the
convention always has a lifecycle before `mce`.

The lifecycle is parsed for the record only: a VM's seeds are always prod
(`workflow_domains/vm_lifecycle/placement.KV_CLUSTER_LIFECYCLE`).

DELETE this module, and every branch that calls it, once the legacy MCEs are
gone. Never widen the shape. It lives apart from `shared/cluster_names.py`
on purpose: it is not the convention's grammar, and only the brain imports
it, so it re-tags no limb image.

Pure, so workflow code may import it.
"""

from __future__ import annotations

import re

from shared.cluster_names import MCE_FLAVOR, MceNameError, ParsedClusterName, parse_mce_cluster

_LEGACY_MCE = re.compile(r"^ocp4-mce-(?P<site>[a-z0-9]+)(?:-(?P<prep>prep))?$")
PREP_LIFECYCLE = "prep"
PROD_LIFECYCLE = "prod"


def parse_legacy_mce_cluster(name: str) -> ParsedClusterName | None:
    """`ocp4-mce-five` -> site five, prod; `ocp4-mce-five-prep` -> site five, prep; None otherwise.

    Takes the CANONICAL name (`canonical_mce_cluster` first). None also for a
    name the convention parses, so a caller never reads one name two ways."""
    match = _LEGACY_MCE.fullmatch(name)
    if match is None:
        return None
    try:
        parse_mce_cluster(name)
    except MceNameError:
        pass
    else:  # cannot happen with today's two shapes; kept so a later change to either cannot blur them
        return None
    return ParsedClusterName(
        name=name,
        lifecycle=PREP_LIFECYCLE if match.group("prep") else PROD_LIFECYCLE,
        flavor=MCE_FLAVOR,
        site=match.group("site"),
        id="",
    )


def mce_site(name: str) -> str:
    """The site of an MCE named by the convention, or by the legacy shape; MceNameError otherwise.

    A ValueError too, so a Pydantic validator turns it into a 422 naming both shapes."""
    try:
        return parse_mce_cluster(name).site
    except MceNameError:
        legacy = parse_legacy_mce_cluster(name)
        if legacy is None:
            raise MceNameError(
                f"MCE {name!r} is not named `ocp4-<lifecycle>-mce-<site>-<id>`, nor `ocp4-mce-<site>` / "
                "`ocp4-mce-<site>-prep` (an MCE named before the convention, its site one word), so its "
                "site is unknown"
            ) from None
        return legacy.site
