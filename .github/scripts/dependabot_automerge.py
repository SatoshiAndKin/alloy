"""Check an exact Dependabot revision and conditionally request native auto-merge."""

from __future__ import annotations

import argparse
import base64
import json
import os
import re
import subprocess
import tomllib
from datetime import UTC, datetime
from pathlib import PurePosixPath
from urllib.parse import quote

from dependabot_policy import LOCKS, action_changes, check_locks

SHA = re.compile(r"[0-9a-f]{40}")
REPOSITORY = re.compile(r"(?:BlinkyStitt|SatoshiAndKin)/[A-Za-z0-9_.-]+")


def gh(*args: str) -> str:
    return subprocess.check_output(["gh", *args], text=True, timeout=90)


def api(path: str):
    return json.loads(gh("api", "--hostname", "github.com", path))


def pages(path: str) -> list:
    raw = gh("api", "--hostname", "github.com", "--paginate", "--slurp", path)
    return json.loads(raw)


def identity(pr: dict, repo: dict) -> tuple[str, str]:
    if (
        pr["state"] != "open"
        or pr["draft"]
        or pr["user"]["login"] != "dependabot[bot]"
        or pr["head"]["repo"]["id"] != repo["id"]
        or not pr["head"]["ref"].startswith("dependabot/")
        or pr["base"]["repo"]["id"] != repo["id"]
        or pr["base"]["ref"] != repo["default_branch"]
    ):
        raise ValueError("PR does not match the Dependabot merge policy")
    base, head = pr["base"]["sha"], pr["head"]["sha"]
    if not SHA.fullmatch(base) or not SHA.fullmatch(head):
        raise ValueError("Missing full commit SHAs")
    return base, head


def required_tests(repository: str, repo: dict, pr: dict, policy: dict) -> None:
    prefix = f"repos/{repository}"
    branch = quote(repo["default_branch"], safe="")
    rules = api(f"{prefix}/rules/branches/{branch}")
    contexts = {
        entry["context"]
        for rule in rules
        if rule["type"] == "required_status_checks"
        for entry in rule["parameters"]["required_status_checks"]
        if entry.get("integration_id") == 15368
    }
    names = set(policy["required_test_checks"])
    if not names or not names <= contexts:
        raise ValueError("Repository rules must require the configured Actions tests")

    head = pr["head"]["sha"]
    runs = [
        run
        for page in pages(
            f"{prefix}/actions/runs?event=pull_request&head_sha={head}&per_page=100"
        )
        for run in page["workflow_runs"]
        if run["head_sha"] == head
        and run["head_repository"]["id"] == repo["id"]
        and run["head_branch"] == pr["head"]["ref"]
        and any(
            item["number"] == pr["number"]
            and item["base"]["sha"] == pr["base"]["sha"]
            and item["head"]["sha"] == head
            for item in run["pull_requests"]
        )
    ]
    latest: dict[int, dict] = {}
    for run in sorted(runs, key=lambda item: item["id"], reverse=True):
        latest.setdefault(run["workflow_id"], run)
    successful = {
        job["name"]
        for run in latest.values()
        # Match trusted workflows by path and job name. Push-only checks and
        # similarly named jobs in other workflows cannot replace the suite.
        if run["path"].split("@", 1)[0] in policy["test_workflows"]
        and run["conclusion"] == "success"
        for page in pages(
            f"{prefix}/actions/runs/{run['id']}/attempts/{run['run_attempt']}/jobs?per_page=100"
        )
        for job in page["jobs"]
        if job["conclusion"] == "success"
    }
    if not names <= successful:
        raise ValueError("Required tests have not passed in a PR run on this head")
    checks = json.loads(
        gh(
            "pr",
            "checks",
            str(pr["number"]),
            "--repo",
            repository,
            "--required",
            "--json",
            "name,state",
        )
    )
    if not contexts <= {c["name"] for c in checks if c["state"] == "SUCCESS"}:
        raise ValueError("A required GitHub check is missing or has not passed")


def source(repository: str, sha: str, path: str) -> str:
    response = api(f"repos/{repository}/contents/{quote(path)}?ref={sha}")
    if response["type"] != "file" or response["encoding"] != "base64":
        raise ValueError("GitHub did not return a complete source file")
    return base64.b64decode(response["content"]).decode()


def upstream_action_files(repository: str, sha: str) -> dict[str, str]:
    listing = api(f"repos/{repository}/contents?ref={sha}")
    if not isinstance(listing, list) or len(listing) >= 1000:
        raise ValueError("GitHub did not return the complete Actions source directory")
    relevant = LOCKS | {
        "action.yml",
        "action.yaml",
        "package.json",
        "yarn.lock",
        "bun.lock",
        "bun.lockb",
    }
    return {
        item["name"]: source(repository, sha, item["name"])
        for item in listing
        if item["name"] in relevant
    }


def check_manifest(path: str, original: str, changed: str, paths: set[str]) -> None:
    """Only accept dependency metadata covered by a changed frozen lockfile."""
    name = PurePosixPath(path).name
    parent = PurePosixPath(path).parent
    if name == "package.json":
        readers = json.loads
        fields = (
            "dependencies",
            "devDependencies",
            "optionalDependencies",
            "peerDependencies",
        )
        locks = ("package-lock.json", "pnpm-lock.yaml")
    elif name == "pyproject.toml":
        readers = tomllib.loads
        fields = ("dependency-groups",)
        locks = ("uv.lock",)
    else:
        raise ValueError("Unsupported manifest")
    if not any(str(parent / lock) in paths for lock in locks):
        raise ValueError("Manifest update requires its frozen lockfile")
    old, new = readers(original), readers(changed)
    if name == "pyproject.toml":
        for layer in (old, new):
            layer.get("project", {}).pop("dependencies", None)
            layer.get("project", {}).pop("optional-dependencies", None)
    for layer in (old, new):
        for field in fields:
            layer.pop(field, None)
    if old != new:
        raise ValueError("Manifest changes more than dependencies")


def scan(
    repository: str,
    base: str,
    head: str,
    files: list[dict],
    total: int,
    opened_at: datetime,
) -> None:
    if len(files) != total or not files:
        raise ValueError("GitHub did not return the complete PR diff")
    paths = {change["filename"] for change in files}
    before, after = {}, {}
    actions = []
    for change in files:
        path = change["filename"]
        if change["status"] != "modified" or not re.fullmatch(r"[\w./-]+", path):
            raise ValueError("Unsupported path or type of change")
        original, updated = [source(repository, sha, path) for sha in (base, head)]
        if PurePosixPath(path).name in LOCKS:
            before[path] = original
            after[path] = updated
        elif path.startswith(".github/workflows/"):
            actions.extend(action_changes(original, updated))
        else:
            check_manifest(path, original, updated, paths)
    check_locks(
        before,
        after,
        now=opened_at,
        actions=tuple(actions),
        action_files=upstream_action_files,
    )


def check(repository: str, repo: dict, number: int, policy: dict, apply: bool) -> None:
    prefix = f"repos/{repository}"
    endpoint = f"{prefix}/pulls/{number}"
    pr = api(endpoint)
    base, head = identity(pr, repo)
    compare = api(f"{prefix}/compare/{base}...{head}?per_page=1")
    if compare["merge_base_commit"]["sha"] != base:
        raise ValueError(
            "Wait for Dependabot to rebase onto the current default branch"
        )
    required_tests(repository, repo, pr, policy)
    files = [row for page in pages(f"{endpoint}/files?per_page=100") for row in page]
    opened_at = datetime.fromisoformat(pr["created_at"])
    if opened_at.tzinfo is None or opened_at > datetime.now(UTC):
        raise ValueError("Invalid GitHub PR creation time")
    scan(repository, base, head, files, pr["changed_files"], opened_at)
    current = api(endpoint)
    branch = quote(repo["default_branch"], safe="")
    tip = api(f"{prefix}/branches/{branch}")["commit"]["sha"]
    if identity(current, repo) != (base, head) or tip != base:
        raise ValueError("PR or default branch changed during the scan")
    required_tests(repository, repo, current, policy)
    print(
        f"#{number} {head}: release age at PR creation, fresh OSV and required tests passed",
        flush=True,
    )
    if not apply:
        return
    result = json.loads(
        gh(
            "api",
            "--hostname",
            "github.com",
            "--method",
            "PUT",
            f"{endpoint}/merge",
            "-f",
            f"sha={head}",
            "-f",
            "merge_method=merge",
        )
    )
    if result["merged"] is not True:
        raise ValueError("GitHub declined the exact-head merge")
    print(f"#{number}: merged the verified head as {result['sha']}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("repository")
    parser.add_argument("--pr", type=int)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    if not REPOSITORY.fullmatch(args.repository):
        raise ValueError("Repository outside policy")
    repo = api(f"repos/{args.repository}")
    if repo["archived"] or repo["disabled"] or not repo["allow_merge_commit"]:
        raise ValueError("Repository cannot accept a protected merge commit")
    if args.apply and (
        not repo["allow_auto_merge"]
        or os.environ.get("GITHUB_REPOSITORY") != args.repository
        or os.environ.get("GITHUB_REF") != f"refs/heads/{repo['default_branch']}"
        or os.environ.get("GITHUB_REF_PROTECTED") != "true"
        or os.environ.get("GITHUB_EVENT_NAME")
        not in {"workflow_run", "schedule", "workflow_dispatch"}
        or api(
            f"repos/{args.repository}/branches/{quote(repo['default_branch'], safe='')}"
        )["commit"]["sha"]
        != os.environ.get("GITHUB_SHA")
    ):
        raise ValueError("Merge requires the current protected default-branch workflow")
    with open(".github/dependabot-automerge.toml", "rb") as stream:
        policy = tomllib.load(stream)
    if args.pr:
        numbers = [args.pr]
    else:
        numbers = [
            pr["number"]
            for page in pages(f"repos/{args.repository}/pulls?state=open&per_page=100")
            for pr in page
            if pr["user"]["login"] == "dependabot[bot]"
            and pr["base"]["ref"] == repo["default_branch"]
            and not pr["draft"]
        ]
    held = False
    for number in numbers:
        try:
            check(args.repository, repo, number, policy, args.apply)
        except (
            KeyError,
            TypeError,
            ValueError,
            OSError,
            subprocess.SubprocessError,
        ) as error:
            reason = str(error) if type(error) is ValueError else type(error).__name__
            print(f"#{number}: held. {reason}", flush=True)
            held = True
    return int(held)


if __name__ == "__main__":
    raise SystemExit(main())
