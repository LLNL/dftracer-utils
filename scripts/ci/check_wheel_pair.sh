#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# check_wheel_pair.sh <python tag, such as 312> <wheel>...
# Install the wheels in the new environment .pair, over dftracer-utils 0.0.14 where it has a wheel,
# then load the extension, start each tool and compile against the plugin headers.
set -euo pipefail

python="3.${1#3}"
shift
uv venv --clear --seed --python "$python" .pair
if [ "$python" != 3.15 ]; then
  .pair/bin/pip install --quiet --only-binary dftracer-utils dftracer-utils==0.0.14
fi
.pair/bin/pip install --quiet "$@"
.pair/bin/pip check

.pair/bin/python - <<'PY'
import tempfile
from pathlib import Path

import dftracer.utils
from dftracer.utils import _build

native = Path(dftracer.utils.__file__).parents[2] / "dftracer_utils_native"
assert Path(_build.include_dir()) == native / "include", _build.include_dir()
source = '#include <dftracer/utils/plugins/plugin.h>\nint pair_check() { return 0; }\n'
with tempfile.TemporaryDirectory() as folder:
    _build.compile_source(source, "pair_check", cache=folder)
PY
for tool in .pair/lib/python*/site-packages/dftracer_utils_native/bin/*; do
  ".pair/bin/$(basename "$tool")" --help >/dev/null
done
