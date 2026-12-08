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

"""Give a Rust static library's bundled zstd its own C symbol namespace."""

import argparse
import os
from pathlib import Path
import re
import subprocess
import tempfile


# Include zstd's entropy, dictionary, thread-pool and legacy decoder symbols.
# ERR_* also belongs to OpenSSL, which Paimon embeds. Only ERR_getErrorString
# belongs to zstd; renaming the whole ERR_* family would change OpenSSL too.
ZSTD_SYMBOL = re.compile(
    r"^(?:(?:ZSTD|ZBUFF|FSE|HUF)(?:_|v[0-9])"
    r"|(?:ZSTDMT|ZDICT|HIST|POOL|COVER|FASTCOVER|g_ZSTD)_"
    r"|ERR_getErrorString$|g_debuglevel$|divbwt$|divsufsort$)"
)


def zstd_symbols(nm, archive):
    output = subprocess.check_output([nm, "-g", "-P", str(archive)],
                                     universal_newlines=True)
    symbols = {}
    for line in output.splitlines():
        fields = line.split()
        if len(fields) < 2:
            continue  # Archive member headings and blank lines.
        symbol, kind = fields[:2]
        name = symbol[1:] if symbol.startswith("_") else symbol
        if ZSTD_SYMBOL.match(name):
            symbols.setdefault(symbol, set()).add(kind)
    return symbols


def isolate(nm, objcopy, prefix, source, destination):
    symbols = zstd_symbols(nm, source)
    if not ({"ZSTD_versionNumber", "_ZSTD_versionNumber"} & symbols.keys()):
        raise RuntimeError("No bundled zstd found in " + str(source))
    # A strong reference without a bundled definition would still need an
    # external codec. Weak tracing hooks can remain undefined in their namespace.
    missing = [name for name, kinds in symbols.items()
               if "U" in kinds and not (kinds - {"U", "w", "v"})]
    if missing:
        raise RuntimeError("Missing bundled zstd definitions: " + ", ".join(sorted(missing)))
    destination.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".zstd-", dir=str(destination.parent)) as temporary:
        directory = Path(temporary)
        mapping = directory / "symbols"
        with mapping.open("w") as output:
            for symbol in sorted(symbols):
                # Preserve the Mach-O C ABI's leading underscore.
                renamed = "_" + prefix + symbol[1:] if symbol.startswith("_") else prefix + symbol
                output.write("{} {}\n".format(symbol, renamed))
        staged = directory / destination.name
        subprocess.check_call([objcopy, "--redefine-syms=" + str(mapping), str(source), str(staged)])
        if zstd_symbols(nm, staged):
            raise RuntimeError("Unisolated zstd symbols remain in " + str(staged))
        os.replace(str(staged), str(destination))
    print("Isolated {} zstd symbols in {}".format(len(symbols), destination))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("nm", "objcopy", "prefix", "input", "output"):
        parser.add_argument("--" + name, required=True)
    args = parser.parse_args()
    isolate(args.nm, args.objcopy, args.prefix, Path(args.input), Path(args.output))


if __name__ == "__main__":
    main()
