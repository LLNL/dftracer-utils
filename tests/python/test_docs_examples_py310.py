# SPDX-License-Identifier: MIT
"""Every Python example in the docs and in examples/ parses with the Python 3.10
grammar and imports no module or name that came later."""

import ast
import re
import textwrap
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
BLOCK = re.compile(r"^(\s*)\.\. code-block:: python\s*$")
NEW_MODULES = {"tomllib", "compression", "annotationlib"}
NEW_NAMES = {
    "typing": {
        *("Self", "TypeVarTuple", "Unpack", "LiteralString", "Never", "Required", "NotRequired"),
        *("assert_never", "assert_type", "dataclass_transform", "override", "TypeAliasType"),
        *("TypeIs", "ReadOnly"),
    },
    "datetime": {"UTC"},
    "enum": {"StrEnum"},
}


def _rst_blocks(path):
    lines = path.read_text(encoding="utf-8").splitlines()
    i = 0
    while i < len(lines):
        m = BLOCK.match(lines[i])
        i += 1
        if not m:
            continue
        indent = len(m.group(1))
        while i < len(lines) and lines[i].lstrip().startswith(":"):
            i += 1
        start = i
        body = []
        while i < len(lines):
            line = lines[i]
            if line.strip() and len(line) - len(line.lstrip()) <= indent:
                break
            body.append(line)
            i += 1
        yield start + 1, textwrap.dedent("\n".join(body))


def _examples():
    for path in sorted((ROOT / "docs" / "source").rglob("*.rst")):
        for line, code in _rst_blocks(path):
            yield f"{path.relative_to(ROOT)}:{line}", code
    for path in sorted((ROOT / "examples").rglob("*.py")):
        yield str(path.relative_to(ROOT)), path.read_text(encoding="utf-8")


EXAMPLES = list(_examples())


def _new_features(tree):
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names = {alias.name.split(".")[0] for alias in node.names} & NEW_MODULES
        elif isinstance(node, ast.ImportFrom):
            names = {(node.module or "").split(".")[0]} & NEW_MODULES
            names |= {alias.name for alias in node.names} & NEW_NAMES.get(node.module, set())
        else:
            continue
        for name in sorted(names):
            yield node.lineno, f"{name} needs a newer Python"


def test_examples_found():
    assert len(EXAMPLES) > 100


@pytest.mark.parametrize(("where", "code"), EXAMPLES, ids=[w for w, _ in EXAMPLES])
def test_example_runs_on_python_310(where, code):
    tree = ast.parse(code, filename=where, feature_version=(3, 10))
    found = [f"{where} +{line}: {msg}" for line, msg in _new_features(tree)]
    assert not found, "\n".join(found)
