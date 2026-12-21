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

import errno
import json
import os
from pathlib import Path
import subprocess
import sys


def changed_files(pr):
    """Return the exact file list, or None to request a full check."""
    snapshot = Path(os.environ["RUNNER_TEMP"]) / "code-style-files.json"
    if snapshot.is_file():
        files = json.loads(snapshot.read_text())["files"]
        if len(files) < 300:
            return files

    endpoint = f"repos/{os.environ['GITHUB_REPOSITORY']}/pulls/{pr['number']}"
    files = json.loads(subprocess.check_output([
        "gh", "api", "--paginate", "--slurp", f"{endpoint}/files?per_page=100",
        "--jq", "add | map({filename, previous_filename, status})",
    ]))
    current = json.loads(subprocess.check_output([
        "gh", "api", endpoint, "--jq", "[.base.sha, .head.sha]",
    ]))
    if current == [pr["base"]["sha"], pr["head"]["sha"]] and len(files) == pr["changed_files"]:
        return files
    return None


def license_paths(files):
    if files is None or len(files) >= 3000:
        return None
    paths = []
    for f in files:
        path = f["filename"]
        if ".licenserc.yaml" in (path, f.get("previous_filename")):
            return None
        if f["status"] != "removed":
            # License Eye interprets its path arguments as glob patterns.
            if any(c in path for c in "*?[]{}\\"):
                return None
            paths.append(path)
    return paths


def main(binary):
    pr = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text())["pull_request"]
    try:
        paths = license_paths(changed_files(pr))
    except (OSError, ValueError, KeyError, TypeError, subprocess.CalledProcessError):
        print("Changed files unavailable; checking the full license configuration.", flush=True)
        paths = None

    command = [binary, "-c", ".licenserc.yaml", "header", "check"]
    if paths == []:
        print("No added or modified files to check.")
        return 0
    if paths is not None:
        try:
            return subprocess.run([*command, "--", *paths]).returncode
        except OSError as error:
            if error.errno != errno.E2BIG:
                raise
    return subprocess.run(command).returncode


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
