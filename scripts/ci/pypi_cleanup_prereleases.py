#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Delete the PyPI dev builds of a package but the newest ones.

PyPI has no API to delete a release, so this logs in to the website through
pypi-cleanup (https://github.com/arcivanov/pypi-cleanup). The account must own
the project and have TOTP two-factor authentication.

Modes: --query-only lists the plan with no login. The default also logs in and
has pypi-cleanup list its own plan, but deletes nothing. --do-it deletes.

Environment for a login: PYPI_CLEANUP_USERNAME, PYPI_CLEANUP_PASSWORD and
PYPI_CLEANUP_TOTP_SECRET (the base32 secret of the TOTP device).
"""

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.request


DEV_BUILD = re.compile(r"(\d+)\.(\d+)\.(\d+)(?:\.post(\d+))?\.dev(\d+)")


def plan(versions, keep, pinned=()):
    """Return (kept, deleted), oldest first, among the dev builds of versions.

    A build in pinned stays and does not count toward keep.
    """
    if keep < 1:
        raise ValueError(f"keep must be at least 1, got {keep}")
    found = []
    for v in versions:
        m = DEV_BUILD.fullmatch(v)
        if m and v not in pinned:
            found.append((tuple(int(part or 0) for part in m.groups()), v))
    ordered = [v for _, v in sorted(found)]
    return ordered[-keep:], ordered[:-keep]


def pins(requires, package):
    """The versions of package that the Requires-Dist lines pin with ==."""
    name = re.sub(r"[-_.]+", "[-_.]+", package)
    pattern = re.compile(rf"{name}\s*\(?\s*==\s*([^\s;,)]+)", re.IGNORECASE)
    return {m.group(1) for line in requires for m in [pattern.match(line)] if m}


def delete_regex(delete):
    return "^(" + "|".join(re.escape(v) for v in delete) + ")$"


def pypi_versions(host, package):
    request = urllib.request.Request(
        f"{host}/simple/{package}/",
        headers={"Accept": "application/vnd.pypi.simple.v1+json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            return json.load(response)["versions"]
    except urllib.error.HTTPError as error:
        # The project has no upload yet.
        if error.code == 404:
            return []
        raise


def pins_on_pypi(host, dependent, package):
    found = set()
    for version in pypi_versions(host, dependent):
        with urllib.request.urlopen(f"{host}/pypi/{dependent}/{version}/json", timeout=60) as r:
            found |= pins(json.load(r)["info"]["requires_dist"] or [], package)
    return found


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--package", required=True)
    parser.add_argument("--keep", type=int, default=10, help="how many dev builds stay")
    parser.add_argument("--pinned-by", help="keep each build that a version of this package pins")
    parser.add_argument("--host", default="https://pypi.org")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--query-only", action="store_true")
    mode.add_argument("--do-it", action="store_true")
    args = parser.parse_args()
    host = args.host.rstrip("/")

    pinned = pins_on_pypi(host, args.pinned_by, args.package) if args.pinned_by else set()
    for v in sorted(pinned):
        print(f"keep {v}, pinned by {args.pinned_by}")
    kept, delete = plan(pypi_versions(host, args.package), args.keep, pinned)
    for v in kept:
        print(f"keep {v}")
    for v in delete:
        print(f"delete {v}")
    if not delete or args.query_only:
        return 0

    tool = shutil.which("pypi-cleanup")
    if tool is None:
        sys.exit("pypi-cleanup is not on PATH")
    for name in ("PYPI_CLEANUP_USERNAME", "PYPI_CLEANUP_PASSWORD", "PYPI_CLEANUP_TOTP_SECRET"):
        if not os.environ.get(name):
            sys.exit(f"{name} is not set")

    import pyotp

    cmd = [
        tool,
        "-t",
        host + "/",
        "-p",
        args.package,
        "-r",
        delete_regex(delete),
        "-u",
        os.environ["PYPI_CLEANUP_USERNAME"],
    ]
    if args.do_it:
        cmd.append("--do-it")
    # pypi-cleanup reads the two-factor code from stdin after the password login.
    code = pyotp.TOTP(os.environ["PYPI_CLEANUP_TOTP_SECRET"]).now()
    result = subprocess.run(cmd, input=code + "\n", text=True, check=False)
    if result.returncode != 0 or not args.do_it:
        return result.returncode

    # The simple index sits behind a CDN, so give a delete time to show.
    for _ in range(10):
        left = set(delete) & set(pypi_versions(host, args.package))
        if not left:
            return 0
        time.sleep(30)
    sys.exit(f"after the delete {host} still lists {sorted(left)}")


if __name__ == "__main__":
    sys.exit(main())
