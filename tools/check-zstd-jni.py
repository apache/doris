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

"""Reject old or embedded zstd-jni copies in the directories of a distribution."""

import argparse
from pathlib import Path
import re
import zipfile


def check(paths, version, allow_empty=False):
    errors = []
    providers = 0
    for root in paths:
        if not root.is_dir():
            errors.append(f"{root}: missing distribution directory")
        for jar in sorted(root.rglob("*.jar")):
            with zipfile.ZipFile(jar) as archive:
                entries = archive.namelist()
            classes = any(re.search(r"(^|/)com/github/luben/zstd/", name) for name in entries)
            natives = [name for name in entries if re.search(r"(^|/)libzstd-jni-", name)]
            if classes or natives:
                providers += 1
                if jar.name != f"zstd-jni-{version}.jar":
                    errors.append(f"{jar}: embedded or unmanaged zstd-jni")
                for name in natives:
                    if not re.search(r"/libzstd-jni-" + re.escape(version) + r"\.(so|dylib|dll)$", name):
                        errors.append(f"{jar}!/{name}: unexpected native version")
    if providers == 0 and not allow_empty:
        errors.append("No zstd-jni provider found")
    for error in errors:
        print(error)
    print(f"Checked zstd-jni providers: {providers}; errors: {len(errors)}")
    return bool(errors)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--version", required=True)
    parser.add_argument("--allow-empty", action="store_true",
                        help="Allow packages whose selected modules do not need zstd-jni")
    parser.add_argument("directories", nargs="+", type=Path)
    args = parser.parse_args()
    raise SystemExit(check(args.directories, args.version, args.allow_empty))
