#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Print what to do about a workflow run, by what its jobs lacked.

``green``: no job failed.
``restart``: each bad job only got no machine from GitHub, and restarts are left.
``linux-only``: the restarts are used up, and only macOS jobs got no machine.
``failed``: anything else.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time

MAX_ATTEMPTS = 4
NO_MACHINE = "was not acquired by Runner"


def state(jobs: list[dict], attempt: int) -> str:
    """``jobs`` are the jobs of the GitHub API, each bad one with its ``annotations``."""
    bad = [job for job in jobs if is_bad(job)]
    if not bad:
        return "green"
    if not all(
        job["conclusion"] == "cancelled"
        and not job["runner_name"]
        and any(NO_MACHINE in message for message in job["annotations"])
        for job in bad
    ):
        return "failed"
    if attempt < MAX_ATTEMPTS:
        return "restart"
    only_macos = all(any(label.startswith("macos") for label in job["labels"]) for job in bad)
    return "linux-only" if only_macos else "failed"


def is_bad(job: dict) -> bool:
    # A job of a run that has not ended has no conclusion yet.
    return job["conclusion"] not in (None, "success", "skipped", "neutral")


def _api(path: str, jq: str) -> list:
    url = f"repos/{os.environ['GITHUB_REPOSITORY']}/{path}"
    for wait in (5, 30, None):
        reply = subprocess.run(
            ["gh", "api", "--paginate", url, "--jq", jq], stdout=subprocess.PIPE, text=True
        )
        if reply.returncode == 0:
            return [json.loads(line) for line in reply.stdout.splitlines()]
        if wait is not None:
            time.sleep(wait)
    raise SystemExit(f"run_state.py: cannot read {url}")


def main() -> int:
    run = sys.argv[1]
    attempt = _api(f"actions/runs/{run}", ".run_attempt")[0]
    jobs = _api(f"actions/runs/{run}/jobs?per_page=100", ".jobs[] | tojson")
    for job in jobs:
        if is_bad(job):
            job["annotations"] = _api(f"check-runs/{job['id']}/annotations", ".[].message | tojson")
    print(state(jobs, attempt))
    return 0


if __name__ == "__main__":
    sys.exit(main())
