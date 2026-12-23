# SPDX-License-Identifier: MIT
"""The mean of an integer group is the exact sum divided by the count, rounded once.

A group sum past 2**53 is not a double. The mean divides the exact sum, so a
group of integers has the mean Python's ``int / int`` gives (that division
rounds once), not the mean of the rounded sum, which is an ulp off.

========================  =========================================================
what                      test
========================  =========================================================
a group key               test_an_integer_group_mean_is_the_exact_quotient_rounded_once
no key                    test_an_integer_mean_with_no_key_is_the_exact_quotient_rounded_once
a Series                  test_a_series_mean_of_integers_is_the_exact_quotient_rounded_once
========================  =========================================================

Each plan is read at batch 0, 1 and 4096, with collect_async, collect_all and
stream, and the eager frame is read too.
"""

import random

import pytest

from dftracer.utils import DataFrame

from .test_owned_arguments import _runs, _snap_frame

SPECS = (("mean:i",), ("sum:i", "mean:i"), ("mean:i", "min:i", "max:i"))


def _groups(rows_per_group, groups, low, high):
    rng = random.Random(11)
    keys, values, sums = [], [], {}
    for g in range(groups):
        n = rng.randrange(*rows_per_group)
        vals = [rng.randrange(low, high) for _ in range(n)]
        keys.extend([g] * n)
        values.extend(vals)
        sums[g] = (sum(vals), n)
    return keys, values, {g: s / n for g, (s, n) in sums.items()}, sums


SHAPES = {
    "few_rows": _groups((3, 40), 300, 1 << 55, 1 << 62),
    "many_rows": _groups((3000, 5000), 40, 1 << 49, 1 << 51),
}


def _means(got):
    return {row["k"]: row["mean_i"] for row in got[2]}


@pytest.mark.parametrize("specs", SPECS)
@pytest.mark.parametrize("shape", SHAPES)
def test_an_integer_group_mean_is_the_exact_quotient_rounded_once(shape, specs):
    keys, values, want, sums = SHAPES[shape]
    # The data tell the exact quotient from the quotient of the rounded sum.
    assert any(float(s) / n != want[g] for g, (s, n) in sums.items())
    frame = DataFrame({"k": keys, "i": values})
    runs = [("eager", _snap_frame(lambda: frame.group_by(["k"], *specs)))]
    runs.extend(_runs(frame.lazy().group_by(["k"], *specs)))
    for how, got in runs:
        assert got[0] == "ok", (how, got)
        assert _means(got) == want, how


KEYLESS = {
    "positive": [9007199254743331] + [0] * 20,
    "negative": [-9007199254744719] + [0] * 33,
    "wide": [
        498938116803749853,
        308917610537468956,
        573511239931452155,
        436946424321307868,
        531005963651517839,
    ],
}


@pytest.mark.parametrize("name", KEYLESS)
def test_a_series_mean_of_integers_is_the_exact_quotient_rounded_once(name):
    values = KEYLESS[name]
    want = sum(values) / len(values)
    assert float(sum(values)) / len(values) != want
    assert DataFrame({"i": values})["i"].mean() == want


@pytest.mark.parametrize("name", KEYLESS)
def test_an_integer_mean_with_no_key_is_the_exact_quotient_rounded_once(name):
    values = KEYLESS[name]
    want = sum(values) / len(values)
    assert float(sum(values)) / len(values) != want
    frame = DataFrame({"i": values})
    runs = [("eager", _snap_frame(lambda: frame.group_by(None, "mean:i")))]
    runs.extend(_runs(frame.lazy().group_by(None, "mean:i")))
    for how, got in runs:
        assert got[0] == "ok", (how, got)
        assert [row["mean_i"] for row in got[2]] == [want], how
