# SPDX-License-Identifier: MIT
"""Static-typing guard for dftracer.utils.formats.

Runs mypy --strict (on the newest Python and on 3.10) and ty on the fixtures under tests/python/typing/: the sample must check
clean, and the wrong fixture must be flagged on every deliberate mistake.
"""

from . import typing_common as tc

_SAMPLE = tc.TYPING_DIR / "formats_typed_sample.py"
_WRONG = tc.TYPING_DIR / "formats_typed_wrong.py"
_WRONG_LINES = tc.wrong_lines(_WRONG, "  # ")

pytestmark = tc.requires_uvx


def test_mypy_sample_checks_clean(tmp_path):
    tc.assert_clean(tc.run_mypy(tmp_path, _SAMPLE))


def test_mypy_sample_checks_clean_on_python_310(tmp_path):
    tc.assert_clean(tc.run_mypy(tmp_path, _SAMPLE, extra=("--python", "3.10")))


def test_ty_sample_checks_clean():
    tc.assert_clean(tc.run_ty(_SAMPLE))


def test_mypy_flags_the_wrong_fixture(tmp_path):
    out = tc.rejected_output(tc.run_mypy(tmp_path, _WRONG), "mypy")
    tc.assert_diagnostics(out, ("arg-type", "attr-defined"), "[{}]")
    tc.assert_line_per_mistake(out, _WRONG, _WRONG_LINES, ": error")


def test_ty_flags_the_wrong_fixture():
    out = tc.rejected_output(tc.run_ty(_WRONG), "ty")
    tc.assert_line_per_mistake(out, _WRONG, _WRONG_LINES)
