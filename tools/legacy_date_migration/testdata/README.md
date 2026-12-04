<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Mixed physical timestamp fixture

`mixed_timestamp_empty.parquet` is an empty, readable Parquet file with DATE,
INT96 and UTC-adjusted INT64-microsecond timestamp columns. It exercises schema
rejection before a file-wide INT96 writer option can change the INT64 column.

Generated with PyArrow 24.0.0 and fastparquet 2026.5.0:

```python
import struct
from pathlib import Path
import pyarrow as pa
import pyarrow.parquet as pq
from fastparquet import ParquetFile, parquet_thrift

path = Path('mixed_timestamp_empty.parquet')
schema = pa.schema([('d', pa.date32()), ('legacy', pa.timestamp('us')),
                    ('adjusted', pa.timestamp('us', tz='UTC'))])
pq.write_table(pa.Table.from_batches([], schema=schema), path,
               use_deprecated_int96_timestamps=True)
metadata = ParquetFile(path).fmd
metadata.schema[3].type = parquet_thrift.Type.INT64
metadata.schema[3].converted_type = parquet_thrift.ConvertedType.TIMESTAMP_MICROS
for group in metadata.row_groups:
    group.columns[2].meta_data.type = parquet_thrift.Type.INT64
footer = bytes(metadata.to_bytes())
data = path.read_bytes()
length = struct.unpack('<I', data[-8:-4])[0]
path.write_bytes(data[:-8-length] + footer + struct.pack('<I', len(footer)) + b'PAR1')
assert pq.read_table(path).num_rows == 0
```
