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

"""Regenerate the fixtures with pyarrow 24.0.0 and fastparquet 2026.5.0.

Arrow supplies schema/footer statistics and verifies the physical row oracle.
Compact Thrift serialization preserves exact mixed V1/V2 page boundaries.
"""

from collections import Counter
from pathlib import Path
import struct
import tempfile

import pyarrow as pa
import pyarrow.parquet as pq
from fastparquet import ParquetFile, parquet_thrift as thrift


DIRECTORY = Path(__file__).resolve().parent


def levels(values):
    """One-bit RLE/bit-packed hybrid, padded to groups of eight."""
    groups = (len(values) + 7) // 8
    assert groups < 64
    return bytes([(groups << 1) | 1]) + bytes(
        sum(value << bit for bit, value in enumerate(values[start:start + 8]))
        for start in range(0, groups * 8, 8))


def page(rows, version, repeated):
    values = [value for row in rows for value in row] if repeated else rows
    payload = struct.pack("<" + "i" * len(values), *values)
    repetitions = levels([level for row in rows for level in [0] + [1] * (len(row) - 1)]) if repeated else b""
    definitions = levels([1] * len(values)) if repeated else b""
    # New fastparquet structs need explicit i32 field IDs; its default integer width is i64.
    if version == 1:
        prefix = b"".join(struct.pack("<I", len(stream)) + stream
                          for stream in (repetitions, definitions)) if repeated else b""
        payload = prefix + payload
        header = thrift.PageHeader(
            i32list=[1, 2, 3],
            type=thrift.PageType.DATA_PAGE,
            uncompressed_page_size=len(payload), compressed_page_size=len(payload),
            data_page_header=thrift.DataPageHeader(
                i32list=[1, 2, 3, 4],
                num_values=len(values), encoding=thrift.Encoding.PLAIN,
                definition_level_encoding=thrift.Encoding.RLE,
                repetition_level_encoding=thrift.Encoding.RLE))
    else:
        payload = repetitions + definitions + payload
        header = thrift.PageHeader(
            i32list=[1, 2, 3],
            type=thrift.PageType.DATA_PAGE_V2,
            uncompressed_page_size=len(payload), compressed_page_size=len(payload),
            data_page_header_v2=thrift.DataPageHeaderV2(
                i32list=[1, 2, 3, 4, 5, 6],
                num_values=len(values), num_nulls=0, num_rows=len(rows),
                encoding=thrift.Encoding.PLAIN, is_compressed=False,
                repetition_levels_byte_length=len(repetitions),
                definition_levels_byte_length=len(definitions)))
    return bytes(header.to_bytes()) + payload


def write_file(filename, table, column_pages, stale_span=False, omit_page=False, omit_counts=False):
    with tempfile.TemporaryDirectory() as directory:
        template = Path(directory) / "template.parquet"
        # Preserve the parsed i32 wire types of ColumnChunk's optional index-length fields.
        pq.write_table(table, template, use_dictionary=False, compression="NONE", write_page_index=True)
        metadata = ParquetFile(template).fmd
    data = bytearray(b"PAR1")
    indexes = []
    for ordinal, pages in enumerate(column_pages):
        column = metadata.row_groups[0].columns[ordinal]
        locations, minima, maxima, types = [], [], [], []
        row_start, chunk_start = 0, len(data)
        for version, rows, repeated in pages:
            encoded = page(rows, version, repeated)
            values = [value for row in rows for value in row] if repeated else rows
            locations.append(thrift.PageLocation(
                i32list=[2],
                offset=len(data), compressed_page_size=len(encoded), first_row_index=row_start))
            minima.append(struct.pack("<i", min(values)))
            maxima.append(struct.pack("<i", max(values)))
            types.append(thrift.PageType.DATA_PAGE if version == 1 else thrift.PageType.DATA_PAGE_V2)
            data.extend(encoded)
            row_start += len(rows)
        column.file_offset = chunk_start
        column.meta_data.data_page_offset = chunk_start
        column.meta_data.total_compressed_size = len(data) - chunk_start
        column.meta_data.total_uncompressed_size = len(data) - chunk_start
        column.meta_data.encoding_stats = None if omit_counts else [thrift.PageEncodingStats(
            i32list=[1, 2, 3],
            page_type=kind, encoding=thrift.Encoding.PLAIN, count=count)
            for kind, count in sorted(Counter(types).items())]
        if stale_span and ordinal == 1:
            # Physical row starts are 0,1,3; bytes and page count remain intact.
            locations[2].first_row_index = 2
        if omit_page:
            assert len(locations) == 3
            # Two index entries still tile all three physical pages after absorbing the middle.
            locations[0].compressed_page_size += locations[1].compressed_page_size
            locations, minima, maxima = [locations[0], locations[2]], [minima[0], minima[2]], [maxima[0], maxima[2]]
        indexes.append((column, thrift.OffsetIndex(page_locations=locations), thrift.ColumnIndex(
            i32list=[4],
            null_pages=[False] * len(locations), min_values=minima, max_values=maxima,
            boundary_order=thrift.BoundaryOrder.UNORDERED, null_counts=[0] * len(locations))))
    for column, offsets, statistics in indexes:
        for kind, index in [("offset", offsets), ("column", statistics)]:
            encoded = bytes(index.to_bytes())
            setattr(column, kind + "_index_offset", len(data))
            setattr(column, kind + "_index_length", len(encoded))
            data.extend(encoded)
    metadata.row_groups[0].total_byte_size = sum(
        column.meta_data.total_uncompressed_size for column in metadata.row_groups[0].columns)
    metadata.row_groups[0].total_compressed_size = sum(
        column.meta_data.total_compressed_size for column in metadata.row_groups[0].columns)
    encoded_footer = bytes(metadata.to_bytes())
    destination = DIRECTORY / filename
    destination.write_bytes(data + encoded_footer + struct.pack("<I", len(encoded_footer)) + b"PAR1")
    result_metadata = pq.read_metadata(destination)
    assert all(result_metadata.row_group(0).column(i).has_offset_index and
               result_metadata.row_group(0).column(i).has_column_index
               for i in range(result_metadata.num_columns)), filename
    assert pq.read_table(destination).equals(table), filename
    print(f"{filename}: {destination.stat().st_size} bytes, {table.num_rows} rows")


def main():
    items = [[100 + 2 * row, 101 + 2 * row] for row in range(5)]
    schema = pa.schema([pa.field("id", pa.int32(), nullable=False), pa.field(
        "items", pa.list_(pa.field("element", pa.int32(), nullable=False)), nullable=False)])
    nested = pa.Table.from_arrays([pa.array(range(5), type=pa.int32()), pa.array(
        items, type=schema.field("items").type)], schema=schema)
    nested_pages = [[(2, list(range(5)), False)], [
        (2, items[:1], True), (1, items[1:3], True), (1, items[3:], True)]]
    write_file("parquet_index_nested_valid.parquet", nested, nested_pages)
    write_file("parquet_index_nested_understated.parquet", nested, nested_pages, stale_span=True)
    lazy = pa.table({"filter_key": [0, 100, 0, 100, 42, 42], "payload": list(range(100, 106))},
                    schema=pa.schema([pa.field("filter_key", pa.int32(), nullable=False),
                                      pa.field("payload", pa.int32(), nullable=False)]))
    lazy_pages = [
        [(2, [0, 100], False), (2, [0, 100], False), (2, [42, 42], False)],
        [(2, [100, 101], False), (2, [102, 103], False), (2, [104, 105], False)]]
    write_file("parquet_index_runtime_filter.parquet", lazy, lazy_pages)
    write_file("parquet_index_runtime_filter_no_counts.parquet", lazy, lazy_pages, omit_counts=True)
    flat = pa.table({"value": list(range(24))},
                    schema=pa.schema([pa.field("value", pa.int32(), nullable=False)]))
    flat_pages = [[(2, list(range(start, start + 8)), False) for start in (0, 8, 16)]]
    write_file("parquet_index_absorbed_page.parquet", flat, flat_pages, omit_page=True)
    write_file("parquet_index_absorbed_page_no_counts.parquet", flat, flat_pages,
               omit_page=True, omit_counts=True)
    # BEUT packages its own test_data tree; keep the physical fixture byte-identical.
    unit_fixture = Path(__file__).resolve().parents[5] / (
        "be/test/format_v2/parquet/test_data/parquet_index_runtime_filter_no_counts.parquet")
    unit_fixture.write_bytes((DIRECTORY / "parquet_index_runtime_filter_no_counts.parquet").read_bytes())


if __name__ == "__main__":
    main()
