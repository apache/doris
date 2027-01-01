#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Detect PR-introduced BE execution version inversions without running PR code."""

import argparse
import json
import re
import subprocess
import sys
from dataclasses import dataclass

FE = "fe/fe-common/src/main/java/org/apache/doris/common/Config.java"
HEADER = "be/src/agent/be_exec_version_manager.h"
IMPL = "be/src/agent/be_exec_version_manager.cpp"
PATHS = (FE, HEADER, IMPL)
BRANCH = re.compile(r"branch-([0-9]+)\.([0-9]+)")
TAG = re.compile(r"(\d+\.\d+\.\d+(?:\.\d+)?)(?:-release|-rc(\d+))?")
SHA = re.compile(r"[0-9a-f]{40}")


@dataclass(frozen=True)
class Version:
    default: int  # FE value sent during a BE-first rollout
    maximum: int  # BE ceiling


def resolve(source, name):
    """Follow literal and named int initializers in Config.java or the BE manager."""
    source = re.sub(r'//[^\n]*|/\*.*?\*/', ' ', source, flags=re.S)
    definitions = {}
    for key, value in re.findall(r'\bint\s+((?:BeExecVersionManager::)?\w+)\s*=\s*(\w+)\s*;', source):
        definitions.setdefault(key, []).append(value)
    seen = set()
    while not name.isdecimal():
        values = definitions.get(name, [])
        if len(values) != 1 or name in seen:
            raise ValueError(f"Cannot resolve a unique integer value for {name}")
        seen.add(name)
        name = values[0]
    return int(name)


def parse_version(files):
    # Older releases define both limits inline in the header.
    manager = files[HEADER] + "\n" + files.get(IMPL, "")
    return Version(resolve(files[FE], "be_exec_version"),
                   resolve(manager, "BeExecVersionManager::max_be_exec_version"))


def series(branch):
    if branch == "master":
        return (float("inf"), 0)
    match = BRANCH.fullmatch(branch)
    if not match:
        raise ValueError(f"Unknown release branch {branch}")
    return tuple(map(int, match.groups()))


def release_tags(tags, published):
    """Keep shipped versions and only the latest unsuperseded RC per release line."""
    released = {}
    latest = {}
    candidates = {}
    for name, sha in tags.items():
        match = TAG.fullmatch(name)
        if not match:
            continue
        version = tuple(map(int, match[1].split(".")))
        line = version[:2]
        if line < (2, 0):
            continue
        # Some GitHub releases (e.g. 3.1.4-rc02) use the approved RC tag directly.
        # The release tools also support pushing a final tag without a GitHub release.
        if not match[2] or name in published:
            released[name] = (line, sha)
            latest[line] = max(latest.get(line, ()), version)
        else:
            candidates[line] = max(candidates.get(line, ()), (version, int(match[2]), name, sha))
    for line, (version, _, name, sha) in candidates.items():
        if version > latest.get(line, ()):
            released[name] = (line, sha)
    return released


def regressions(branch, before, after, peers):
    """Measure each edge separately so improvements cannot mask other regressions."""
    target = series(branch)
    for label, line, version, is_branch in peers:
        if line == target:
            continue
        if target < line:
            low, high = branch, label
            sources, limits = (before, after), (version.maximum, version.maximum)
        else:
            low, high = label, branch
            sources, limits = (version, version), (before.maximum, after.maximum)
        # Branch ceilings must be monotone. A shipped FE only sends its default
        # unless configured otherwise, so compare that value to the receiving BE.
        sent = {"FE default": (sources[0].default, sources[1].default)}
        if is_branch and any(v.default != v.maximum for v in sources):
            sent["BE maximum"] = (sources[0].maximum, sources[1].maximum)
        for field, values in sent.items():
            was, now = (max(0, a - b) for a, b in zip(values, limits))
            if now > was:
                yield (f"{low} -> {high}: {field} {values[0]} -> {values[1]}, "
                       f"BE maximum {limits[0]} -> {limits[1]}, inversion {was} -> {now}")


def api(*args):
    return json.loads(subprocess.check_output(["gh", "api", *args], text=True))


def snapshots(repository):
    pages = api("--paginate", "--slurp", f"repos/{repository}/releases?per_page=100")
    published = {item["tag_name"] for page in pages for item in page
                 if not item["draft"] and not item["prerelease"]}
    refs = subprocess.check_output([
        "git", "ls-remote", f"https://github.com/{repository}.git",
        "refs/heads/master", "refs/heads/branch-*", "refs/tags/[0-9]*",
    ], text=True)
    branches, tags = {}, {}
    for entry in refs.splitlines():
        sha, ref = entry.split()
        _, kind, name = ref.split("/", 2)
        if kind == "tags":
            # An annotated tag has two lines. Prefer its peeled commit.
            if name.endswith("^{}"):
                tags[name[:-3]] = sha
            else:
                tags.setdefault(name, sha)
        elif name == "master" or (BRANCH.fullmatch(name) and series(name) >= (2, 0)):
            branches[name] = sha
    if "master" not in branches or len(branches) < 2:
        raise ValueError("Missing release branch references")
    for name, sha in branches.items():
        yield name, series(name), sha, True
    for name, (line, sha) in release_tags(tags, published).items():
        yield name, line, sha, False


def read_versions(repository, commits):
    """Batch immutable blobs. No branch checkout, build or execution of PR content."""
    owner, repo = repository.split("/")
    versions = {}
    commits = list(dict.fromkeys(commits))
    for start in range(0, len(commits), 8):
        batch = commits[start:start + 8]
        fields = []
        for i, sha in enumerate(batch):
            if not SHA.fullmatch(sha):
                raise ValueError("Expected a full commit SHA")
            for j, path in enumerate(PATHS):
                fields.append(f'f{i}_{j}:object(expression:"{sha}:{path}")'
                              '{... on Blob{text isTruncated}}')
        query = ('query($owner:String!,$repo:String!){repository(owner:$owner,name:$repo){'
                 + " ".join(fields) + "}}")
        result = api("graphql", "-f", f"query={query}", "-f", f"owner={owner}", "-f", f"repo={repo}")
        data = result["data"]["repository"]
        for i, sha in enumerate(batch):
            files = {}
            for j, path in enumerate(PATHS):
                blob = data[f"f{i}_{j}"]
                if blob is None and path == IMPL:
                    continue
                if not blob or blob["isTruncated"] or blob["text"] is None:
                    raise ValueError(f"Missing or truncated {sha}:{path}")
                files[path] = blob["text"]
            try:
                versions[sha] = parse_version(files)
            except ValueError as exc:
                raise ValueError(f"{sha}: {exc}") from exc
    return versions


def check(repository, branch, base, head):
    # Compare with the PR's merge base. Changes made only on the target branch
    # since the fork are not changes introduced by this PR.
    diff = api(f"repos/{repository}/compare/{base}...{head}?per_page=1")
    files = diff["files"]
    # GitHub caps the first page at 300 files. At the cap always read the blobs.
    paths = {f.get(k) for f in files for k in ("filename", "previous_filename")}
    if len(files) < 300 and paths.isdisjoint(PATHS):
        print("No BE execution version sources changed.")
        return []
    original = diff["merge_base_commit"]["sha"]
    values = read_versions(repository, [original, head])
    before, after = values[original], values[head]
    print(f"{branch}: {original[:12]} {before} -> {head[:12]} {after}")
    if before == after or (branch == "master" and after.maximum >= before.maximum):
        return []

    # A lower line can only regress when we decrease our BE ceiling. A
    # higher line can only regress when we increase our default or ceiling.
    target = series(branch)
    refs = [(name, line, sha, is_branch) for name, line, sha, is_branch in snapshots(repository)
            if (line < target and after.maximum < before.maximum)
            or (line > target and (after.default > before.default or
                                   (is_branch and after.maximum > before.maximum)))]
    versions = read_versions(repository, [sha for _, _, sha, _ in refs])
    peers = []
    for label, line, sha, is_branch in refs:
        print(f"  {label} ({sha[:12]}): {versions[sha]}")
        peers.append((label, line, versions[sha], is_branch))
    return list(regressions(branch, before, after, peers))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repository", default="apache/doris")
    parser.add_argument("--branch", required=True)
    parser.add_argument("--base", required=True)
    parser.add_argument("--head", required=True)
    args = parser.parse_args()
    errors = check(args.repository, args.branch, args.base, args.head)
    for error in errors:
        print(f"::error::be_exec_version {error}")
    # Reserve 1 for unexpected execution failures and 2 for invalid CLI usage.
    return 3 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
