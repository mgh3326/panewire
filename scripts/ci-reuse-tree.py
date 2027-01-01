#!/usr/bin/env python3
"""Did the tree of this push already pass the pull request run of CI?

Run in the checkout of the pushed commit, with GITHUB_REPOSITORY, GH_TOKEN
(actions: read) for gh and BEFORE_SHA, main's head before the push. It prints
two lines for $GITHUB_OUTPUT on stdout:

    tests=true|false   post-test and post-shard need not run again
    db=true|false      postgres and mysql need not run either

The pull request run's ci-ok job uploads the artifact tested-tree-<tree>.
tests=true only when an unexpired artifact of that exact name belongs to a
successful pull_request run of .github/workflows/ci.yml from this repository
and names the same tree. db=true only when it also records store=false (that
run skipped the databases because the change does not touch the inbox store)
and CI's push run on main succeeded for BEFORE_SHA. A red or cancelled run
there may be the only one that ran the databases on an earlier store change, so
this push then runs them. A green one ran them or, by this same rule, follows a
run that did.

Anything else, including an API error, an unreadable file or TIMEOUT seconds
gone by, answers false twice. The exit status is always 0.

Test hook (used by ci_reuse_tree_test.go):
    PANEWIRE_REUSE_TIMEOUT   seconds for the whole lookup, instead of TIMEOUT
"""

import io
import json
import os
import subprocess
import sys
import tempfile
import time
import zipfile

WORKFLOW = ".github/workflows/ci.yml"
TIMEOUT = 60


def note(message):
    print(message, file=sys.stderr, flush=True)


def output(args, deadline):
    """The stdout of a command that must succeed before the deadline."""
    # A file, not a pipe: after a timeout kills the command, nothing it
    # started can keep this script waiting for the pipe to close.
    with tempfile.TemporaryFile() as out:
        subprocess.run(args, stdout=out, check=True, timeout=max(deadline - time.monotonic(), 0))
        out.seek(0)
        return out.read()


def main_passed(api, repo, sha):
    """Whether CI's push run on main succeeded for sha."""
    listed = json.loads(api(f"workflows/ci.yml/runs?head_sha={sha}&event=push&branch=main&per_page=100"))
    wanted = (WORKFLOW, "push", "main", sha, "completed", "success", repo)
    return any(
        (run["path"], run["event"], run["head_branch"], run["head_sha"], run["status"], run["conclusion"],
         run["head_repository"]["full_name"]) == wanted
        for run in listed["workflow_runs"]
    )


def lookup(api, repo, tree):
    """(run id, the run skipped the databases) of a run that passed tree, or None."""
    name = f"tested-tree-{tree}"
    for artifact in json.loads(api(f"artifacts?name={name}&per_page=100"))["artifacts"]:
        if artifact["name"] != name or artifact["expired"] is not False:
            continue
        run_id = artifact["workflow_run"]["id"]
        run = json.loads(api(f"runs/{run_id}"))
        found = (run["path"], run["event"], run["status"], run["conclusion"], run["head_repository"]["full_name"])
        if found != (WORKFLOW, "pull_request", "completed", "success", repo):
            note(f"run {run_id} does not count: {found}")
            continue
        with zipfile.ZipFile(io.BytesIO(api(f"artifacts/{artifact['id']}/zip"))) as archive:
            (member,) = archive.namelist()
            record = json.loads(archive.read(member))
        if record["tree"] != tree:
            note(f"run {run_id} does not count: its artifact names tree {record['tree']!r}")
            continue
        return run_id, record["store"] == "false"
    return None


def main():
    tests = db = False
    try:
        deadline = time.monotonic() + float(os.environ.get("PANEWIRE_REUSE_TIMEOUT") or TIMEOUT)
        tree = output(["git", "rev-parse", "HEAD^{tree}"], deadline).decode().strip()
        repo = os.environ["GITHUB_REPOSITORY"]

        def api(path):
            return output(["gh", "api", f"repos/{repo}/actions/{path}"], deadline)

        found = lookup(api, repo, tree)
        if found is None:
            note(f"no pull request run passed tree {tree}; every test runs")
        else:
            run_id, no_store_change = found
            before = os.environ["BEFORE_SHA"]
            # Both answers or neither: an API error here must not leave tests=true.
            db = no_store_change and main_passed(api, repo, before)
            tests = True
            note(f"relied on run {run_id}: it passed tree {tree}")
            if no_store_change and not db:
                note(f"no green main run of {before}, so the databases run")
    except Exception as err:  # Any failure means "run everything".
        note(f"lookup failed, so every test runs: {type(err).__name__}: {err}")
    print(f"tests={str(tests).lower()}")
    print(f"db={str(db).lower()}")


if __name__ == "__main__":
    main()
