# SPDX-License-Identifier: MIT
"""A scan whose listed columns were all dropped: the data holds columns beyond
the schema, and no name is left for them. The error names that cause, and keeps
the one fault of a step after a pivot, to_dummies or describe apart.
"""

import pytest

pytest.importorskip("pyarrow")

from .test_cold_scan_agg import _runs, _Scans  # noqa: E402


@pytest.fixture(params=["file", "folder"])
def scans(request, tmp_path):
    return _Scans(tmp_path, request.param)


def _drop_all(scans):
    plan = scans()
    return plan.drop(*[field[0] for field in plan.output_schema()])


def test_a_drop_of_every_listed_column_names_the_cause_in_every_run(scans):
    runs = _runs(lambda: _drop_all(scans))
    assert len(runs) == 7
    for how, got in runs:
        assert got[0] == "err", (how, got)
        assert got[1] == "DFTUtilsValueError", (how, got)
        text = got[2][0]
        assert "listed columns were all dropped" in text, (how, text)
        assert "keep a listed column" in text, (how, text)


def test_a_drop_of_all_but_one_listed_column_keeps_the_rest(scans):
    plan = scans()
    names = [field[0] for field in plan.output_schema()]
    kept = plan.drop(*names[1:]).collect(0)
    assert names[0] in kept.columns
    assert kept.num_rows > 0
