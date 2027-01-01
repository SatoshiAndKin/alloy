"""Check published dependency age and current advisories without executing PR code."""

import base64
import hashlib
import json
import re
import tomllib
import urllib.request
from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import NamedTuple
from urllib.parse import quote

from ruamel.yaml import YAML

ACTION_PIN = re.compile(
    r"\s*(?:- )?uses:\s*([\w.-]+/[\w.-]+)@([0-9a-f]{40})"
    r"\s*#\s*(v?\d+\.\d+\.\d+)"
)
RELEASE_AGE = timedelta(hours=72)
LOCKS = {"uv.lock", "Cargo.lock", "pnpm-lock.yaml", "package-lock.json"}


def fetch(url: str, data: dict | None = None) -> bytes:
    request = urllib.request.Request(
        url,
        data=json.dumps(data).encode() if data is not None else None,
        headers={
            "User-Agent": "ski-dependabot-policy",
            "Accept": "application/json",
            "Content-Type": "application/json",
            "Cache-Control": "no-cache",
        },
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        limit = 32 * 1024 * 1024
        body = response.read(limit + 1)
    if len(body) > limit:
        raise ValueError("Registry response is too large")
    return body


class Dependency(NamedTuple):
    ecosystem: str
    name: str
    version: str
    hashes: tuple[str, ...]


class Advisory(NamedTuple):
    package: Dependency
    identifier: str


def action(name: str, tag: str, sha: str, read: Callable = fetch) -> Dependency:
    """Bind an immutable Actions pin to a published release, never a PR comment."""
    if not re.fullmatch(r"[\w.-]+/[\w.-]+", name) or not re.fullmatch(
        r"[0-9a-f]{40}", sha
    ):
        raise ValueError("Action must identify a repository and full SHA")
    if not re.fullmatch(r"v?\d+\.\d+\.\d+", tag):
        raise ValueError("Action requires an exact release tag")
    api = f"https://api.github.com/repos/{name}"
    release = json.loads(read(f"{api}/releases/tags/{tag}"))
    if (
        not release.get("immutable")
        or release["draft"]
        or release["prerelease"]
        or release["tag_name"] != tag
    ):
        raise ValueError("Action lacks an immutable stable release")
    target = json.loads(read(f"{api}/git/ref/tags/{tag}"))["object"]
    if target["type"] == "tag":
        target = json.loads(read(f"{api}/git/tags/{target['sha']}"))["object"]
    if target["type"] != "commit" or target["sha"] != sha:
        raise ValueError("Action release does not match the pinned commit")
    return Dependency(
        "GitHub Actions", name, tag.removeprefix("v"), (release["published_at"], sha)
    )


def inventory(path: str, text: str) -> set[Dependency]:
    """Read the complete resolved registry graph, including transitive versions."""
    result = set()
    if path.endswith("package-lock.json"):
        data = json.loads(text)
        if data["lockfileVersion"] not in (2, 3):
            raise ValueError("Unsupported npm lockfile")
        for key, entry in data["packages"].items():
            if not key:
                continue
            name = entry.get("name", key.rsplit("node_modules/", 1)[-1])
            if not key.startswith("node_modules/") or not entry["resolved"].startswith(
                f"https://registry.npmjs.org/{name}/-/"
            ):
                raise ValueError("Unsupported npm source")
            result.add(Dependency("npm", name, entry["version"], (entry["integrity"],)))
        return result
    if path.endswith("pnpm-lock.yaml"):
        data = YAML(typ="safe").load(text)
        if str(data["lockfileVersion"]) != "9.0":
            raise ValueError("Unsupported pnpm lockfile")
        for key, entry in data["packages"].items():
            name, version = key.rsplit("@", 1)
            resolution = entry["resolution"]
            if set(resolution) != {"integrity"}:
                raise ValueError("Unsupported npm source")
            result.add(Dependency("npm", name, version, (resolution["integrity"],)))
        return result
    for package in tomllib.loads(text)["package"]:
        name, version = package["name"], package["version"]
        if path.endswith("Cargo.lock"):
            source = package.get("source")
            if not source:
                continue
            if source != "registry+https://github.com/rust-lang/crates.io-index":
                raise ValueError("Unsupported Cargo source")
            result.add(Dependency("crates.io", name, version, (package["checksum"],)))
        elif path.endswith("uv.lock"):
            source = package["source"]
            if "registry" not in source:
                if not set(source) <= {"editable", "virtual", "directory"}:
                    raise ValueError("Unsupported Python source")
                continue
            if source["registry"].rstrip("/") != "https://pypi.org/simple":
                raise ValueError("Unsupported Python registry")
            files = [*package.get("wheels", [])]
            if "sdist" in package:
                files.append(package["sdist"])
            hashes = tuple(sorted(file["hash"] for file in files))
            if not hashes:
                raise ValueError("Missing PyPI hashes")
            result.add(Dependency("PyPI", name, version, hashes))
        else:
            raise ValueError("Unknown lockfile")
    return result


def verify_npm_integrity(package: Dependency, dist: dict, read: Callable) -> None:
    (locked,) = package.hashes
    integrity = dist["integrity"]
    if locked == integrity:
        return
    # Old npm locks can record the registry's SHA-1 for the same tarball.
    # Require the canonical SHA-1 and verify the complete tarball with SHA-512.
    if not locked.startswith("sha1-") or not integrity.startswith("sha512-"):
        raise ValueError("npm integrity mismatch")
    if base64.b64decode(locked[5:], validate=True).hex() != dist["shasum"]:
        raise ValueError("npm integrity mismatch")
    origin = "https://registry.npmjs.org/"
    tarball = dist["tarball"]
    if not tarball.startswith(f"{origin}{package.name}/-/"):
        raise ValueError("Unsupported npm tarball source")
    archive = read(tarball)
    if base64.b64encode(hashlib.sha512(archive).digest()).decode() != integrity[7:]:
        raise ValueError("npm integrity mismatch")


def published(package: Dependency, read: Callable = fetch) -> datetime:
    name = quote(package.name, safe="")
    version = quote(package.version, safe="")
    if package.ecosystem == "GitHub Actions":
        times = [package.hashes[0]]
    elif package.ecosystem == "PyPI":
        data = json.loads(read(f"https://pypi.org/pypi/{name}/{version}/json"))
        files = {
            "sha256:" + item["digests"]["sha256"]: item
            for item in data["urls"]
            if not item["yanked"]
        }
        times = [files[digest]["upload_time_iso_8601"] for digest in package.hashes]
    elif package.ecosystem == "crates.io":
        url = f"https://crates.io/api/v1/crates/{name}/{version}"
        info = json.loads(read(url))["version"]
        if info["yanked"] or (info["checksum"],) != package.hashes:
            raise ValueError("Crate withdrawn or checksum mismatch")
        times = [info["created_at"]]
    elif package.ecosystem == "npm":
        data = json.loads(read(f"https://registry.npmjs.org/{name}"))
        dist = data["versions"][package.version]["dist"]
        verify_npm_integrity(package, dist, read)
        times = [data["time"][package.version]]
    else:
        raise ValueError("Unknown package ecosystem")
    dates = [datetime.fromisoformat(value) for value in times]
    if any(date.tzinfo is None for date in dates):
        raise ValueError("Missing timezone in registry timestamp")
    return max(dates)


def advisories(packages: set[Dependency], read: Callable = fetch) -> list[Advisory]:
    findings = []
    ordered = sorted(packages)
    pairs = [
        (
            p,
            {
                "package": {"ecosystem": p.ecosystem, "name": p.name},
                "version": p.version,
            },
        )
        for p in ordered
    ]
    pairs.extend(
        (p, {"commit": p.hashes[1]}) for p in ordered if p.ecosystem == "GitHub Actions"
    )
    queries = [query for _, query in pairs]
    for start in range(0, len(queries), 100):
        batch = queries[start : start + 100]
        response = json.loads(
            read("https://api.osv.dev/v1/querybatch", {"queries": batch})
        )
        results = response["results"]
        if len(results) != len(batch):
            raise ValueError("Incomplete advisory coverage")
        for (package, _), result in zip(
            pairs[start : start + 100], results, strict=True
        ):
            if not isinstance(result, dict) or set(result) - {"vulns"}:
                raise ValueError("Incomplete advisory response")
            for entry in result.get("vulns", []):
                identifier = entry["id"]
                if not re.fullmatch(r"[A-Za-z0-9._-]+", identifier):
                    raise ValueError("Invalid advisory ID")
                findings.append(Advisory(package, identifier))
    return findings


def inspect_actions(
    pins: tuple[tuple[str, str, str], ...],
    files: Callable,
    read: Callable,
) -> set[Dependency]:
    """Inspect nested pin and registry metadata at the released commit."""
    pending = list(pins)
    seen = set()
    packages = set()
    while pending:
        name, tag, commit = pin = pending.pop()
        if pin in seen:
            continue
        if len(seen) >= 32:
            raise ValueError("Actions dependency graph is too large")
        seen.add(pin)
        packages.add(action(name, tag, commit, read))
        contents = files(name, commit)
        definitions = set(contents) & {"action.yml", "action.yaml"}
        if len(definitions) != 1:
            raise ValueError("Cannot verify the exact Actions definition")
        definition = contents[definitions.pop()]
        parsed = YAML(typ="rt").load(definition)["runs"]
        runtime = str(parsed["using"])
        if runtime == "composite":
            for step in parsed["steps"]:
                if "uses" not in step:
                    continue
                line = definition.splitlines()[step.lc.key("uses")[0]]
                match = ACTION_PIN.fullmatch(line)
                if not match or step["uses"] != f"{match[1]}@{match[2]}":
                    raise ValueError("Nested action lacks an immutable release pin")
                pending.append((match[1], match[3], match[2]))
        elif "package.json" not in contents or not re.fullmatch(r"node\d+", runtime):
            raise ValueError("Cannot verify Actions dependencies for this runtime")
        for path in LOCKS & contents.keys():
            packages.update(inventory(path, contents[path]))
        if "package.json" in contents and not (
            {"package-lock.json", "pnpm-lock.yaml"} & contents.keys()
        ):
            manifest = json.loads(contents["package.json"])
            if any(
                manifest.get(field)
                for field in (
                    "dependencies",
                    "optionalDependencies",
                    "peerDependencies",
                )
            ):
                raise ValueError(
                    "Action has package dependencies without a supported lock"
                )
        if {"yarn.lock", "bun.lock", "bun.lockb"} & contents.keys():
            raise ValueError("Action has an unsupported package lock")
    return packages


def check_locks(
    base: Mapping[str, str],
    head: Mapping[str, str],
    *,
    now: datetime | None = None,
    actions: tuple[tuple[str, str, str], ...] = (),
    action_files: Callable | None = None,
    read: Callable = fetch,
) -> None:
    """Check new artifacts by publication time and scan the entire resulting graph."""
    if head.keys() != base.keys():
        raise ValueError("Missing or changed lockfile coverage")
    cutoff = (now or datetime.now(UTC)) - RELEASE_AGE
    if actions and action_files is None:
        raise ValueError("Missing Actions dependency inventory")
    changed = inspect_actions(actions, action_files, read) if action_files else set()
    packages = changed.copy()
    for path, text in head.items():
        if Path(path).name not in LOCKS:
            raise ValueError("Unsupported lockfile")
        current = inventory(path, text)
        packages.update(current)
        changed.update(current - inventory(path, base[path]))
    if not changed:
        raise ValueError("No verifiable dependency update")
    for dependency in sorted(changed):
        if published(dependency, read) > cutoff:
            raise ValueError("Dependency too recent")
    findings = advisories(packages, read)
    if findings:
        reasons = [
            f"{f.identifier} ({'updated' if f.package in changed else 'existing'})"
            for f in findings
        ]
        raise ValueError("Advisory hold: " + ", ".join(reasons))


def action_changes(before: str, after: str) -> list[tuple[str, str, str]]:
    """Only exact action-pin replacements may change a workflow."""
    pins = []
    for old, new in zip(before.splitlines(), after.splitlines(), strict=True):
        if old == new:
            continue
        pattern = (
            r"(\s*(?:- )?uses:\s*([\w.-]+/[\w.-]+)@)[0-9a-f]{40}\s*#\s*v?\d+\.\d+\.\d+"
        )
        previous = re.fullmatch(pattern, old)
        current = re.fullmatch(pattern, new)
        if not previous or not current or previous[1] != current[1]:
            raise ValueError("Unexpected workflow change")
        sha, tag = new[len(current[1]) :].split("#")
        pins.append((current[2], tag.strip(), sha.strip()))
    return pins
