# SPDX-License-Identifier: MIT
"""Run the longest frames separately to keep each file within the Valgrind limit."""

import pytest

from .test_group_float_sum_routes import CASES, _differences


@pytest.mark.parametrize(
    "name", ["four_up_down", "tiny_after", "three_up_down", "up_up_down", "near_max"]
)
def test_a_float_sum_and_mean_follow_one_rule_on_every_route(name):
    assert _differences(CASES[name], 131079, 20000) == []
