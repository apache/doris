<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements. See the NOTICE file
distributed with this work for additional information
regarding copyright ownership. The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License. You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied. See the License for the
specific language governing permissions and limitations
under the License.
-->

# Faiss 1.11 ANN compatibility fixtures

The fixtures were generated with the Doris Faiss pin
`032afe95f671cd50b82d52d901345600776d7855`. The 64 cases cover HNSW with implicit
IDs and with an IDMap, IVF, and IVF_ON_DISK. Each has Flat, SQ4, SQ8, and PQ
variants for L2 and inner product, populated and empty.

`indexes.txt` records the layout, quantizer, metric, empty flag, metadata byte
count, and sidecar byte count. Each row consumes that many bytes in order from
`indexes.faiss` and `indexes.ivfdata`. The payloads are raw `ann.faiss` and
`ann.ivfdata` bytes for the corresponding segment.

To reproduce them, build the old Faiss pin as a CPU static library and link
`generate.cc` against that build. For example, with GCC and OpenBLAS on Linux:

```sh
g++ -std=c++17 -O2 -I"$faiss_source" generate.cc \
  "$faiss_build/faiss/libfaiss.a" -fopenmp -lopenblas -o /tmp/faiss-1.11-generate
OMP_NUM_THREADS=1 /tmp/faiss-1.11-generate
```
