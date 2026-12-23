"""The MCEs named before the naming convention: their site, read from the legacy SHAPE only.

`ocp4-mce-<site>` (prod) and `ocp4-mce-<site>-prep` (prep), the site ONE word
(the operator, 2026-12-23). The convention's own parser stays strict: nothing
here may make it accept a legacy name, and no convention name may be read as a
legacy one.
"""

from __future__ import annotations

import pytest

from shared.cluster_names import MceNameError, parse_mce_cluster
from shared.legacy_mce_names import mce_site, parse_legacy_mce_cluster


@pytest.mark.parametrize(
    ("name", "site", "lifecycle"),
    [("ocp4-mce-five", "five", "prod"), ("ocp4-mce-five-prep", "five", "prep"), ("ocp4-mce-site4", "site4", "prod")],
)
def test_the_legacy_shape(name, site, lifecycle):
    parsed = parse_legacy_mce_cluster(name)
    assert parsed is not None and (parsed.site, parsed.lifecycle, parsed.flavor) == (site, lifecycle, "mce")
    assert mce_site(name) == site


@pytest.mark.parametrize(
    "name",
    [
        "ocp4-mce-five-a",       # a convention name without its lifecycle: not site `five-a`
        "ocp4-mce-bat-yam-01",   # a site of two words: not the legacy shape
        "ocp4-mce-five-prod",    # only `-prep` names a lifecycle
        "ocp4-mce-",
        "ocp4-mce-Five",
        "mce-five",              # not canonical: the edge adds `ocp4-` first
        "ocp4-prod-mce-five-a",  # a convention name is the convention's
    ],
)
def test_anything_else_is_not_legacy(name):
    assert parse_legacy_mce_cluster(name) is None


@pytest.mark.parametrize("name", ["ocp4-mce-five-a", "ocp4-mce-bat-yam-01", "ocp4-mce-five-prod", "ocp4-kv-five"])
def test_a_name_of_neither_shape_has_no_site(name):
    with pytest.raises(MceNameError, match=r"ocp4-mce-<site>-prep"):
        mce_site(name)


def test_a_convention_name_is_read_by_the_convention():
    assert mce_site("ocp4-prep-mce-bat-yam-b") == "bat-yam"


@pytest.mark.parametrize("name", ["ocp4-mce-five", "ocp4-mce-five-prep"])
def test_the_convention_parser_still_refuses_every_legacy_name(name):
    with pytest.raises(MceNameError):
        parse_mce_cluster(name)
