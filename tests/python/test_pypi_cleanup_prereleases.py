# SPDX-License-Identifier: MIT
"""The choice of PyPI prereleases that scripts/ci/pypi_cleanup_prereleases.py
deletes after a release."""

import importlib.util
import pathlib
import re

import pytest

_SCRIPT = (
    pathlib.Path(__file__).resolve().parents[2] / "scripts" / "ci" / "pypi_cleanup_prereleases.py"
)


def _load_script():
    spec = importlib.util.spec_from_file_location("pypi_cleanup_prereleases", _SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


cleanup = _load_script()


def test_keeps_the_newest_by_number_across_both_schemes():
    versions = [
        "0.0.15.dev2612230700",
        "0.0.14.post9.dev0",
        "0.0.15.dev2612220700",
        "0.0.14.post10.dev0",
    ]
    assert cleanup.plan(versions, 3) == (
        ["0.0.14.post10.dev0", "0.0.15.dev2612220700", "0.0.15.dev2612230700"],
        ["0.0.14.post9.dev0"],
    )


def test_never_touches_a_release():
    versions = ["0.0.13", "0.0.14", "0.0.14.post3", "0.0.14.post1.dev0.extra", "0.0.15rc1"]
    assert cleanup.plan(versions, 1) == ([], [])


def test_fewer_dev_builds_than_the_limit_deletes_nothing():
    assert cleanup.plan(["0.0.14", "0.0.15.dev1"], 10) == (["0.0.15.dev1"], [])


@pytest.mark.parametrize("keep", [0, -1])
def test_keeping_none_is_refused(keep):
    with pytest.raises(ValueError, match="at least 1"):
        cleanup.plan(["0.0.15.dev1"], keep)


def test_delete_regex_matches_exactly_the_delete_list():
    versions = ["0.0.14", "0.0.15.dev1", "0.0.15.dev10", "0.0.15.dev11", "0.0.15.dev100"]
    _, delete = cleanup.plan(versions, 2)
    regex = re.compile(cleanup.delete_regex(delete))
    # pypi-cleanup selects a version when the regex matches it with re.match.
    assert delete == ["0.0.15.dev1", "0.0.15.dev10"]
    assert [v for v in versions if regex.match(v)] == delete


def test_a_pinned_native_build_stays_and_does_not_count():
    requires = [
        "typing_extensions; python_version < '3.11'",
        "dftracer-utils-native==0.0.15.dev1",
        "dftracer_utils_native (==0.0.15.dev0)",
        "dftracer-utils-native-extra==0.0.15.dev2",
    ]
    pinned = cleanup.pins(requires, "dftracer-utils-native")
    assert pinned == {"0.0.15.dev0", "0.0.15.dev1"}
    versions = ["0.0.15.dev1", "0.0.15.dev2", "0.0.15.dev3"]
    assert cleanup.plan(versions, 1, pinned) == (["0.0.15.dev3"], ["0.0.15.dev2"])
