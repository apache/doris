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

"""Extract Apple flat .pkg (XAR + gzipped CPIO Payload) without /usr/sbin/pkgutil.

Used by cloud/cmake/install_fdb.cmake when cross-compiling macOS Cloud targets
from non-Darwin build hosts (e.g. Linux x86_64/aarch64).
"""

import gzip
import io
import os
import struct
import sys
import xml.etree.ElementTree as ET
import zlib


def _safe_join(root: str, rel: str) -> str:
    norm = os.path.normpath(rel.lstrip("/"))
    if norm in ("", "."):
        return root
    dest = os.path.abspath(os.path.join(root, norm))
    if os.path.commonpath([os.path.abspath(root), dest]) != os.path.abspath(root):
        raise ValueError(f"Refusing to extract path outside destination: {rel}")
    return dest


def _extract_cpio(stream: io.BufferedIOBase, out_dir: str) -> None:
    os.makedirs(out_dir, exist_ok=True)
    while True:
        magic = stream.read(6)
        if not magic:
            break
        if magic == b"070707":
            hdr = stream.read(70)
            if len(hdr) < 70:
                raise ValueError("Truncated POSIX odc cpio header")
            mode = int(hdr[12:18], 8)
            namesize = int(hdr[53:59], 8)
            filesize = int(hdr[59:70], 8)
            name = stream.read(namesize)[:-1].decode("utf-8", errors="surrogateescape")
            data = stream.read(filesize)
        elif magic in (b"070701", b"070702"):
            hdr = stream.read(104)
            if len(hdr) < 104:
                raise ValueError("Truncated SVR4 newc cpio header")
            mode = int(hdr[8:16], 16)
            filesize = int(hdr[48:56], 16)
            namesize = int(hdr[88:96], 16)
            name = stream.read(namesize)[:-1].decode("utf-8", errors="surrogateescape")
            pad_name = (4 - ((6 + 104 + namesize) % 4)) % 4
            if pad_name:
                stream.read(pad_name)
            data = stream.read(filesize)
            pad_data = (4 - (filesize % 4)) % 4
            if pad_data:
                stream.read(pad_data)
        else:
            raise ValueError(f"Unsupported cpio header magic: {magic!r}")

        if name == "TRAILER!!!":
            break
        dest = _safe_join(out_dir, name)
        ftype = mode & 0o170000
        if ftype == 0o040000:
            os.makedirs(dest, exist_ok=True)
        elif ftype == 0o120000:
            os.makedirs(os.path.dirname(dest), exist_ok=True)
            if os.path.lexists(dest):
                os.unlink(dest)
            os.symlink(data.decode("utf-8", errors="surrogateescape"), dest)
        elif ftype == 0o100000:
            os.makedirs(os.path.dirname(dest), exist_ok=True)
            with open(dest, "wb") as out_fp:
                out_fp.write(data)
            os.chmod(dest, mode & 0o777)


def extract_pkg(pkg_path: str, out_dir: str, subpkg_filter: str = "FoundationDB-clients.pkg") -> None:
    with open(pkg_path, "rb") as fp:
        hdr = fp.read(28)
        if len(hdr) < 28:
            raise ValueError(f"Not a valid XAR archive: {pkg_path}")
        magic, hdr_size, _ver, toc_comp_len, _toc_uncomp_len, _cksum = struct.unpack(">4sHHQQI", hdr)
        if magic != b"xar!":
            raise ValueError(f"Unexpected XAR magic {magic!r} in {pkg_path}")
        fp.seek(hdr_size)
        toc_xml = zlib.decompress(fp.read(toc_comp_len))
        heap_offset = hdr_size + toc_comp_len

        root = ET.fromstring(toc_xml)

        def walk(elem: ET.Element, prefix: str = "") -> None:
            for fnode in elem.findall("file"):
                fname = fnode.findtext("name") or ""
                rel = f"{prefix}/{fname}" if prefix else fname
                if subpkg_filter and not (
                    rel == subpkg_filter
                    or rel.startswith(f"{subpkg_filter}/")
                    or subpkg_filter.startswith(f"{rel}/")
                ):
                    continue
                data_node = fnode.find("data")
                if fname == "Payload" and data_node is not None:
                    off = int(data_node.findtext("offset") or "0")
                    ln = int(data_node.findtext("length") or "0")
                    fp.seek(heap_offset + off)
                    payload_bytes = fp.read(ln)
                    payload_dest = _safe_join(out_dir, rel)
                    with gzip.GzipFile(fileobj=io.BytesIO(payload_bytes)) as gz:
                        _extract_cpio(gz, payload_dest)
                walk(fnode, rel)

        toc_elem = root.find("toc")
        if toc_elem is None:
            raise ValueError(f"Missing <toc> in XAR archive {pkg_path}")
        walk(toc_elem)


def main() -> int:
    if len(sys.argv) < 3:
        print(f"Usage: {sys.argv[0]} <input.pkg> <output_dir> [subpkg_name]", file=sys.stderr)
        return 1
    pkg_path = sys.argv[1]
    out_dir = sys.argv[2]
    subpkg = sys.argv[3] if len(sys.argv) > 3 else "FoundationDB-clients.pkg"
    extract_pkg(pkg_path, out_dir, subpkg)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
