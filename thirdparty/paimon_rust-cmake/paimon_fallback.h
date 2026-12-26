/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
#ifndef PAIMON_C_H
#define PAIMON_C_H

#pragma once

#include <stdarg.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdlib.h>

/**
 * C-compatible byte buffer.
 */
typedef struct paimon_bytes {
  uint8_t *data;
  uintptr_t len;
} paimon_bytes;

/**
 * C-compatible error type.
 */
typedef struct paimon_error {
  int32_t code;
  struct paimon_bytes message;
} paimon_error;

typedef struct paimon_table {
  void *inner;
} paimon_table;

typedef struct paimon_plan {
  void *inner;
} paimon_plan;

typedef struct paimon_result_plan {
  struct paimon_plan *plan;
  struct paimon_error *error;
} paimon_result_plan;

typedef struct paimon_read_builder {
  void *inner;
} paimon_read_builder;

typedef struct paimon_record_batch_reader {
  void *inner;
} paimon_record_batch_reader;

typedef struct paimon_result_record_batch_reader {
  struct paimon_record_batch_reader *reader;
  struct paimon_error *error;
} paimon_result_record_batch_reader;

typedef struct paimon_table_read {
  void *inner;
} paimon_table_read;

typedef struct paimon_blob_reader {
  void *inner;
} paimon_blob_reader;

typedef struct paimon_result_blob_reader {
  struct paimon_blob_reader *reader;
  struct paimon_error *error;
} paimon_result_blob_reader;

/**
 * C-compatible key-value pair for options.
 */
typedef struct paimon_option {
  const char *key;
  const char *value;
} paimon_option;

typedef struct paimon_bytes_array {
  struct paimon_bytes *data;
  uintptr_t len;
} paimon_bytes_array;

typedef struct paimon_result_read_blobs {
  struct paimon_bytes_array blobs;
  struct paimon_error *error;
} paimon_result_read_blobs;

typedef struct paimon_byte_slice {
  const uint8_t *data;
  uintptr_t len;
} paimon_byte_slice;

typedef struct paimon_blob_stream {
  void *inner;
} paimon_blob_stream;

typedef struct paimon_result_blob_stream {
  struct paimon_blob_stream *stream;
  struct paimon_error *error;
} paimon_result_blob_stream;

typedef struct paimon_result_blob_stream_read {
  uintptr_t bytes_read;
  struct paimon_error *error;
} paimon_result_blob_stream_read;

typedef struct paimon_result_blob_stream_seek {
  uint64_t position;
  struct paimon_error *error;
} paimon_result_blob_stream_seek;

/**
 * Opaque handle to a Paimon bucket router.
 *
 * Concurrent routing is supported. Setting a plan or freeing the router
 * requires exclusive access. Free it with `paimon_bucket_router_free`.
 */
typedef struct paimon_bucket_router {
  void *inner;
} paimon_bucket_router;

typedef struct paimon_result_bucket_router {
  struct paimon_bucket_router *router;
  struct paimon_error *error;
} paimon_result_bucket_router;

/**
 * A single Arrow record batch exported via the Arrow C Data Interface.
 *
 * `array` and `schema` point to heap-allocated ArrowArray and ArrowSchema
 * structs. After importing the data, call `paimon_arrow_batch_free` to free
 * the container structs.
 */
typedef struct paimon_arrow_batch {
  /**
   * Pointer to a heap-allocated ArrowArray.
   */
  void *array;
  /**
   * Pointer to a heap-allocated ArrowSchema.
   */
  void *schema;
} paimon_arrow_batch;

typedef struct paimon_result_next_batch {
  struct paimon_arrow_batch batch;
  struct paimon_error *error;
} paimon_result_next_batch;

/**
 * A decoded Java PK bucket split. Free with paimon_bucket_vector_search_split_free.
 */
typedef struct paimon_bucket_vector_search_split {
  void *inner;
} paimon_bucket_vector_search_split;

typedef struct paimon_result_bucket_vector_search_split {
  struct paimon_bucket_vector_search_split *split;
  struct paimon_error *error;
} paimon_result_bucket_vector_search_split;

/**
 * Opaque wrapper around a heap-allocated Rust object.
 */
typedef struct paimon_catalog {
  void *inner;
} paimon_catalog;

typedef struct paimon_result_catalog_new {
  struct paimon_catalog *catalog;
  struct paimon_error *error;
} paimon_result_catalog_new;

typedef struct paimon_identifier {
  void *inner;
} paimon_identifier;

typedef struct paimon_result_get_table {
  struct paimon_table *table;
  struct paimon_error *error;
} paimon_result_get_table;

/**
 * C-compatible list of owned, null-terminated C strings.
 *
 * `items` points to `len` string pointers. Free the whole list, including
 * every string, with [`paimon_string_list_free`].
 */
typedef struct paimon_string_list {
  char **items;
  uintptr_t len;
} paimon_string_list;

typedef struct paimon_result_string_list {
  struct paimon_string_list string_list;
  struct paimon_error *error;
} paimon_result_string_list;

typedef struct paimon_result_get_tag {
  struct paimon_bytes tag;
  struct paimon_error *error;
} paimon_result_get_tag;

/**
 * Opaque wrapper around a cloneable Paimon FileIO.
 */
typedef struct paimon_file_io {
  void *inner;
} paimon_file_io;

typedef struct paimon_result_file_io_new {
  struct paimon_file_io *file_io;
  struct paimon_error *error;
} paimon_result_file_io_new;

/**
 * Version 1 callbacks for an externally managed file-block cache.
 *
 * Callbacks may run concurrently on arbitrary Rust runtime blocking threads.
 * They must not unwind across the C ABI. `get` returns the number of bytes
 * copied into `output`; return `-1` for a miss and any value other than the
 * requested length for a fail-open miss. All callback buffers and paths are
 * borrowed only for the duration of the call. Paths use pointer-plus-length
 * because canonical storage keys may contain embedded NUL separators.
 */
typedef struct paimon_file_cache_callbacks_v1 {
  void *context;
  int64_t (*get)(void *context,
                 const uint8_t *path_data,
                 uintptr_t path_length,
                 uint64_t offset,
                 uintptr_t length,
                 uint8_t *output);
  int32_t (*put)(void *context,
                 const uint8_t *path_data,
                 uintptr_t path_length,
                 uint64_t offset,
                 const uint8_t *data,
                 uintptr_t length);
  int32_t (*invalidate_path)(void *context, const uint8_t *path_data, uintptr_t path_length);
  int32_t (*invalidate_prefix)(void *context, const uint8_t *prefix_data, uintptr_t prefix_length);
  /**
   * Releases `context` after the last FileIO/table clone is dropped.
   */
  void (*destroy)(void *context);
} paimon_file_cache_callbacks_v1;

typedef struct paimon_result_identifier_new {
  struct paimon_identifier *identifier;
  struct paimon_error *error;
} paimon_result_identifier_new;

typedef struct paimon_resource_context {
  void *inner;
} paimon_resource_context;

typedef struct paimon_result_resource_context {
  struct paimon_resource_context *context;
  struct paimon_error *error;
} paimon_result_resource_context;

typedef struct paimon_resource_metrics {
  uintptr_t reserved_memory_bytes;
  uintptr_t peak_reserved_memory_bytes;
} paimon_resource_metrics;

typedef struct paimon_result_latest_snapshot {
  struct paimon_bytes snapshot;
  struct paimon_error *error;
} paimon_result_latest_snapshot;

typedef struct paimon_result_read_builder {
  struct paimon_read_builder *read_builder;
  struct paimon_error *error;
} paimon_result_read_builder;

/**
 * Opaque wrapper around a Predicate.
 */
typedef struct paimon_predicate {
  void *inner;
} paimon_predicate;

typedef struct paimon_table_scan {
  void *inner;
} paimon_table_scan;

typedef struct paimon_result_table_scan {
  struct paimon_table_scan *scan;
  struct paimon_error *error;
} paimon_result_table_scan;

typedef struct paimon_result_new_read {
  struct paimon_table_read *read;
  struct paimon_error *error;
} paimon_result_new_read;

typedef struct paimon_result_predicate {
  struct paimon_predicate *predicate;
  struct paimon_error *error;
} paimon_result_predicate;

/**
 * A typed literal value for predicate comparison, passed across FFI.
 *
 * # Design
 *
 * We use a tagged flat struct instead of opaque heap-allocated handles
 * (like DuckDB's `duckdb_value`). The trade-off:
 *
 * - **Pro**: Zero allocation — the entire datum is passed by value on the
 *   stack, with no heap round-trips or free calls needed. This keeps the
 *   FFI surface minimal and the Go/C caller simple.
 * - **Con**: The struct is larger than any single variant needs, wasting
 *   some bytes per datum (currently ~56 bytes vs. ~16 for the largest
 *   single variant).
 *
 * Since datums are only used for predicate construction (not a hot path),
 * the extra size is acceptable.
 *
 * # Tags
 *
 * - 0: Bool, 1: TinyInt, 2: SmallInt, 3: Int, 4: Long
 * - 5: Float, 6: Double, 7: String, 8: Date, 9: Time
 * - 10: Timestamp, 11: LocalZonedTimestamp, 12: Decimal, 13: Bytes
 *
 * `tag` determines which value fields are valid:
 * - `Bool`/`TinyInt`/`SmallInt`/`Int`/`Long`/`Date`/`Time` → `int_val`
 * - `Float`/`Double` → `double_val`
 * - `String`/`Bytes` → `str_data` + `str_len`
 * - `Timestamp`/`LocalZonedTimestamp` → `int_val` (millis) + `int_val2` (nanos)
 * - `Decimal` → `int_val` + `int_val2` (unscaled i128) + `uint_val` (precision) + `uint_val2` (scale)
 */
typedef struct paimon_datum {
  int32_t tag;
  int64_t int_val;
  double double_val;
  const uint8_t *str_data;
  uintptr_t str_len;
  int64_t int_val2;
  uint32_t uint_val;
  uint32_t uint_val2;
} paimon_datum;

/**
 * Owned vector query and output projection.
 */
typedef struct paimon_vector_read {
  void *inner;
} paimon_vector_read;

/**
 * Owned snapshot-scoped vector plan, shared by DE and PK reads.
 */
typedef struct paimon_vector_plan {
  void *inner;
} paimon_vector_plan;

typedef struct paimon_result_vector_plan {
  struct paimon_vector_plan *plan;
  struct paimon_error *error;
} paimon_result_vector_plan;

/**
 * Owned vector scan, usable after its builder is freed.
 */
typedef struct paimon_vector_scan {
  void *inner;
} paimon_vector_scan;

/**
 * Opaque wrapper around a vector-search builder.
 */
typedef struct paimon_vector_search_builder {
  void *inner;
} paimon_vector_search_builder;

typedef struct paimon_result_vector_search_builder {
  struct paimon_vector_search_builder *builder;
  struct paimon_error *error;
} paimon_result_vector_search_builder;

typedef struct paimon_result_vector_scan {
  struct paimon_vector_scan *scan;
  struct paimon_error *error;
} paimon_result_vector_scan;

typedef struct paimon_result_vector_read {
  struct paimon_vector_read *read;
  struct paimon_error *error;
} paimon_result_vector_read;

typedef struct paimon_write_builder {
  void *inner;
} paimon_write_builder;

typedef struct paimon_result_write_builder {
  struct paimon_write_builder *write_builder;
  struct paimon_error *error;
} paimon_result_write_builder;

typedef struct paimon_postpone_fixed_bucket_write_builder {
  void *inner;
} paimon_postpone_fixed_bucket_write_builder;

typedef struct paimon_result_postpone_fixed_bucket_write_builder {
  struct paimon_postpone_fixed_bucket_write_builder *write_builder;
  struct paimon_error *error;
} paimon_result_postpone_fixed_bucket_write_builder;

typedef struct paimon_table_write {
  void *inner;
} paimon_table_write;

typedef struct paimon_result_table_write {
  struct paimon_table_write *write;
  struct paimon_error *error;
} paimon_result_table_write;

typedef struct paimon_postpone_fixed_bucket_table_write {
  void *inner;
} paimon_postpone_fixed_bucket_table_write;

typedef struct paimon_result_postpone_fixed_bucket_table_write {
  struct paimon_postpone_fixed_bucket_table_write *write;
  struct paimon_error *error;
} paimon_result_postpone_fixed_bucket_table_write;

/**
 * Opaque container for commit messages and their write or import context.
 */
typedef struct paimon_commit_messages {
  void *inner;
} paimon_commit_messages;

typedef struct paimon_result_prepare_commit {
  struct paimon_commit_messages *messages;
  struct paimon_error *error;
} paimon_result_prepare_commit;

typedef struct paimon_postpone_fixed_bucket_commit_messages {
  void *inner;
} paimon_postpone_fixed_bucket_commit_messages;

typedef struct paimon_result_postpone_fixed_bucket_prepare_commit {
  struct paimon_postpone_fixed_bucket_commit_messages *messages;
  struct paimon_error *error;
} paimon_result_postpone_fixed_bucket_prepare_commit;

typedef struct paimon_table_commit {
  void *inner;
} paimon_table_commit;

typedef struct paimon_result_table_commit {
  struct paimon_table_commit *commit;
  struct paimon_error *error;
} paimon_result_table_commit;

typedef struct paimon_postpone_fixed_bucket_table_commit {
  void *inner;
} paimon_postpone_fixed_bucket_table_commit;

typedef struct paimon_result_postpone_fixed_bucket_table_commit {
  struct paimon_postpone_fixed_bucket_table_commit *commit;
  struct paimon_error *error;
} paimon_result_postpone_fixed_bucket_table_commit;

typedef struct paimon_result_bytes_array {
  struct paimon_bytes_array bytes;
  struct paimon_error *error;
} paimon_result_bytes_array;

#ifdef __cplusplus
extern "C" {
#endif // __cplusplus

/**
 * Export the full current-state audit schema, including rowkind and the
 * optional configured sequence number, through the Arrow C Data Interface.
 * The output remains valid after the table is freed. Release it using its
 * ArrowSchema release callback. Errors leave the output unchanged.
 *
 * # Safety
 * `table` must be a live table or null (returns error). `schema` must point to
 * initialized, writable, empty ArrowSchema storage or be null (returns error).
 */
struct paimon_error *paimon_table_export_audit_arrow_schema(const struct paimon_table *table,
                                                            void *schema);

/**
 * Plan a current-state audit scan using an ordinary ReadBuilder's table view,
 * user-column projection, case sensitivity and filters. Core audit planning
 * preserves retracts and complete merge groups; its LIMIT pruning is disabled.
 * Free the result with `paimon_plan_free`.
 *
 * # Safety
 * `builder` must be a live ReadBuilder or null (returns error).
 */
struct paimon_result_plan paimon_read_builder_plan_audit(const struct paimon_read_builder *builder);

/**
 * Read current-state audit rows from the selected logical splits. `plan` can
 * come from audit planning or `paimon_plan_from_split_bytes`; external callers
 * must preserve audit merge groups, including first-row/DV overlap boundaries.
 * This entry point does not interpret incremental or changelog plans.
 *
 * The ordinary read selects user columns. Output prepends rowkind and the
 * table-configured optional sequence column; an empty user projection reads
 * only those system columns. Enforce final system-column filters and LIMIT in
 * the caller. Offset/length select complete splits and saturate as for ordinary
 * reads. The stream owns its inputs and outlives the read and plan handles.
 *
 * # Safety
 * `read` and `plan` must be live handles or null (returns error).
 */
struct paimon_result_record_batch_reader paimon_table_read_to_audit_log_arrow(const struct paimon_table_read *read,
                                                                              const struct paimon_plan *plan,
                                                                              uintptr_t offset,
                                                                              uintptr_t length);

/**
 * # Safety
 * `options` is null for zero length or points to valid UTF-8 C-string pairs.
 */
struct paimon_result_blob_reader paimon_blob_reader_new(const struct paimon_option *options,
                                                        uintptr_t options_len);

/**
 * Create a reader using a table's FileIO.
 *
 * # Safety
 * `table` is a valid handle returned by the Paimon C API.
 */
struct paimon_result_blob_reader paimon_table_new_blob_reader(const struct paimon_table *table);

/**
 * # Safety
 * The handle and input slices are valid for this call. Free the output with
 * `paimon_bytes_array_free`.
 */
struct paimon_result_read_blobs paimon_blob_reader_read_blobs(const struct paimon_blob_reader *reader,
                                                              const struct paimon_byte_slice *descriptors,
                                                              uintptr_t descriptors_len);

/**
 * Open one descriptor for incremental reads.
 *
 * # Safety
 * `reader` is valid and `descriptor` points to `descriptor_len` bytes.
 */
struct paimon_result_blob_stream paimon_blob_reader_open_blob(const struct paimon_blob_reader *reader,
                                                              const uint8_t *descriptor,
                                                              uintptr_t descriptor_len);

/**
 * Read at most `buffer_len` bytes into caller-owned memory.
 *
 * A zero `bytes_read` result means end of stream when `buffer_len` is nonzero.
 *
 * # Safety
 * `stream` is valid and `buffer` points to `buffer_len` writable bytes.
 */
struct paimon_result_blob_stream_read paimon_blob_stream_read(struct paimon_blob_stream *stream,
                                                              uint8_t *buffer,
                                                              uintptr_t buffer_len);

/**
 * Seek within the descriptor's range. `whence` uses the standard 0, 1, 2 values.
 *
 * # Safety
 * `stream` is valid.
 */
struct paimon_result_blob_stream_seek paimon_blob_stream_seek(struct paimon_blob_stream *stream,
                                                              int64_t offset,
                                                              int32_t whence);

/**
 * # Safety
 * `stream` is null or was returned by `paimon_blob_reader_open_blob`.
 */
void paimon_blob_stream_free(struct paimon_blob_stream *stream);

/**
 * # Safety
 * `reader` is null or was returned by `paimon_blob_reader_new`.
 */
void paimon_blob_reader_free(struct paimon_blob_reader *reader);

/**
 * Create a bucket router directly from a Paimon TableSchema JSON.
 *
 * Does not open a catalog, touch storage, or allocate file writers. Supports
 * fixed-bucket (`default`, `mod`, `hive`) and postpone-bucket schemas.
 * For postpone buckets with per-partition counts, pass the same plan to
 * `paimon_bucket_router_with_bucket_plan` and
 * `paimon_postpone_fixed_bucket_write_builder_with_bucket_plan`. After shuffling,
 * call `paimon_postpone_fixed_bucket_table_write_write_arrow_batch`; that writer
 * routes rows using the shared plan.
 *
 * # Safety
 * `table_schema_json` must be a valid null-terminated UTF-8 C string, or null
 * (returns an error). Free the returned handle with `paimon_bucket_router_free`.
 */
struct paimon_result_bucket_router paimon_bucket_router_new_from_schema_json(const char *table_schema_json);

/**
 * Replace the routing plan of a postpone-bucket router, including its default.
 * The Arrow batch uses the writer's plan format: partition columns followed
 * by an Int32 `total_buckets` column. An error leaves the router unchanged.
 * Once Arrow import starts this call consumes both Arrow structs.
 *
 * # Safety
 * The caller must have exclusive access to a live router for this call.
 * `array` and `schema` must point to initialized Arrow C Data structs.
 */
struct paimon_error *paimon_bucket_router_with_bucket_plan(struct paimon_bucket_router *router,
                                                           void *array,
                                                           void *schema);

/**
 * Compute the Paimon bucket ID for every row of an Arrow record batch.
 *
 * `out_buckets` must point to caller-allocated storage for `out_len` `int32_t`
 * elements, where `out_len` must equal the batch row count. When `out_len == 0`,
 * `out_buckets` may be null.
 *
 * For fixed-bucket routers, the input batch may contain only the bucket-key
 * columns (plus any unrelated columns in any order). Ownership of `array` and
 * `schema` is transferred once Arrow import starts.
 *
 * This function is thread-safe and may be called concurrently on the same
 * `router` handle from multiple threads.
 *
 * # Safety
 * `router` must be a live bucket router handle. `array` and `schema` must
 * point to valid Arrow C Data Interface structs. `out_buckets` must be valid
 * for writes of `out_len` `i32` values when `out_len > 0`.
 */
struct paimon_error *paimon_bucket_router_route_arrow(const struct paimon_bucket_router *router,
                                                      void *array,
                                                      void *schema,
                                                      int32_t *out_buckets,
                                                      uintptr_t out_len);

/**
 * Export required routing fields into an initialized empty ArrowSchema.
 * The result has independent ownership and must be released by its callback.
 * Shared read-only calls are allowed. Plan mutation and free require exclusive
 * access to the router, including exclusion of in-flight route/schema calls.
 *
 * # Safety
 * router must be live and schema must point to writable initialized empty
 * ArrowSchema storage. Null pointers return an error.
 */
struct paimon_error *paimon_bucket_router_export_arrow_schema(const struct paimon_bucket_router *router,
                                                              void *schema);

/**
 * Return a row-aligned Arrow batch with partition_key (LargeBinary) and
 * bucket_id (Int32), using fixed-bucket routing. Release the output containers
 * with paimon_arrow_batch_free, including after moving their Arrow contents.
 * Output can outlive the router. Empty input returns an owned empty batch.
 *
 * Once pointer validation succeeds, both input Arrow structs are consumed,
 * including on routing/import errors. Before import, validation errors leave
 * input ownership with the caller. No input references survive this call.
 * Calls may share a router concurrently with independent input/output storage.
 * Plan mutation and free require exclusive access. Temporary allocations and
 * output scale with batch rows and key sizes and use the normal Rust allocator.
 *
 * # Safety
 * router must be live. array and schema must point to valid initialized Arrow
 * C Data structs with a Struct root. Null pointers return an error.
 */
struct paimon_result_next_batch paimon_bucket_router_route_with_partitions_arrow(const struct paimon_bucket_router *router,
                                                                                 void *array,
                                                                                 void *schema);

/**
 * Free a bucket router handle.
 *
 * # Safety
 * Only call with a handle returned from `paimon_bucket_router_new_from_schema_json`
 * once, or pass null. Exclude all in-flight router calls before freeing.
 */
void paimon_bucket_router_free(struct paimon_bucket_router *router);

/**
 * Decode one Java BucketVectorSearchSplit.serialize buffer. The returned handle
 * owns the decoded metadata; input bytes may be released immediately. This does
 * not accept Java ObjectOutputStream envelopes or DE index/raw split formats.
 * Free the handle with paimon_bucket_vector_search_split_free.
 *
 * # Safety
 * data must point to len readable bytes. Null/empty/oversized buffers return an error.
 */
struct paimon_result_bucket_vector_search_split paimon_bucket_vector_search_split_deserialize(const uint8_t *data,
                                                                                              uintptr_t len);

/**
 * Free a decoded split. Null is accepted.
 * # Safety
 * split must be a live handle returned by paimon_bucket_vector_search_split_deserialize, or null.
 */
void paimon_bucket_vector_search_split_free(struct paimon_bucket_vector_search_split *split);

/**
 * Create a catalog using CatalogFactory with the given options.
 *
 * # Safety
 * `options` must be a valid pointer to an array of `paimon_option` with `options_len` elements.
 * Each key and value in the options must be valid null-terminated C strings.
 */
struct paimon_result_catalog_new paimon_catalog_create(const struct paimon_option *options,
                                                       uintptr_t options_len);

/**
 * Free a paimon_catalog.
 *
 * # Safety
 * Only call with a catalog returned from `paimon_catalog_create`.
 */
void paimon_catalog_free(struct paimon_catalog *catalog);

/**
 * Create a database. Returns null on success, or an error to free with
 * `paimon_error_free`. A null `properties_json` or JSON null means no properties.
 *
 * # Safety
 * `catalog` must be a valid catalog handle from a previous paimon C call.
 * `name` and any non-null `properties_json` must be valid null-terminated C strings.
 */
struct paimon_error *paimon_catalog_create_database(const struct paimon_catalog *catalog,
                                                    const char *name,
                                                    const char *properties_json,
                                                    bool ignore_if_exists);

/**
 * Create a table from Paimon's DDL Schema JSON. Returns null on success, or
 * an error to free with `paimon_error_free`.
 *
 * # Safety
 * `catalog` and `identifier` must be valid handles from previous paimon C calls.
 * `schema_json` must be a valid null-terminated C string.
 */
struct paimon_error *paimon_catalog_create_table(const struct paimon_catalog *catalog,
                                                 const struct paimon_identifier *identifier,
                                                 const char *schema_json,
                                                 bool ignore_if_exists);

/**
 * Apply an ordered JSON array of Paimon schema changes in one catalog call.
 * Returns null on success, or an error to free with `paimon_error_free`.
 *
 * # Safety
 * `catalog` and `identifier` must be valid handles from previous paimon C calls.
 * `changes_json` must be a valid null-terminated C string.
 */
struct paimon_error *paimon_catalog_alter_table(const struct paimon_catalog *catalog,
                                                const struct paimon_identifier *identifier,
                                                const char *changes_json,
                                                bool ignore_if_not_exists);

/**
 * Get a table from the catalog.
 *
 * # Safety
 * `catalog` and `identifier` must be valid pointers from previous paimon C calls, or null (returns error).
 */
struct paimon_result_get_table paimon_catalog_get_table(const struct paimon_catalog *catalog,
                                                        const struct paimon_identifier *identifier);

/**
 * Drop a table. Returns null on success, or an error to free with
 * `paimon_error_free`. If `ignore_if_not_exists` is true, a missing table is accepted.
 *
 * # Safety
 * `catalog` and `identifier` must be valid handles from previous paimon C calls.
 */
struct paimon_error *paimon_catalog_drop_table(const struct paimon_catalog *catalog,
                                               const struct paimon_identifier *identifier,
                                               bool ignore_if_not_exists);

/**
 * List the databases in a catalog.
 *
 * On success `error` is null and `string_list` owns the database names; free it
 * with `paimon_string_list_free`. On error `string_list` is empty.
 *
 * # Safety
 * `catalog` must be a valid pointer from a previous paimon C call, or null (returns error).
 */
struct paimon_result_string_list paimon_catalog_list_databases(const struct paimon_catalog *catalog);

/**
 * List the tables in a database.
 *
 * On success `error` is null and `string_list` owns the table names; free it
 * with `paimon_string_list_free`. On error `string_list` is empty.
 *
 * # Safety
 * `catalog` must be a valid pointer from a previous paimon C call, or null (returns error).
 * `database` must be a valid null-terminated C string.
 */
struct paimon_result_string_list paimon_catalog_list_tables(const struct paimon_catalog *catalog,
                                                            const char *database);

/**
 * Create a tag for a snapshot, or the latest snapshot when `snapshot_id` is null.
 *
 * # Safety
 * `catalog` and `identifier` must be valid pointers from previous paimon C calls.
 * `tag_name` must be a valid null-terminated C string.
 * If non-null, `snapshot_id` must point to a valid `i64`.
 */
struct paimon_error *paimon_catalog_create_tag(const struct paimon_catalog *catalog,
                                               const struct paimon_identifier *identifier,
                                               const char *tag_name,
                                               const int64_t *snapshot_id,
                                               bool ignore_if_exists);

/**
 * Create a tag with an optional retention duration such as `"1d"` or `"12h"`.
 *
 * Pass a null `time_retained` to create a tag without retention metadata.
 *
 * # Safety
 * `catalog` and `identifier` must be valid pointers from previous paimon C calls.
 * `tag_name` must be a valid null-terminated C string.
 * If non-null, `snapshot_id` must point to a valid `i64`.
 * If non-null, `time_retained` must be a valid null-terminated C string.
 */
struct paimon_error *paimon_catalog_create_tag_with_retention(const struct paimon_catalog *catalog,
                                                              const struct paimon_identifier *identifier,
                                                              const char *tag_name,
                                                              const int64_t *snapshot_id,
                                                              const char *time_retained,
                                                              bool ignore_if_exists);

/**
 * Get a tag and its snapshot metadata as JSON.
 *
 * # Safety
 * `catalog` and `identifier` must be valid pointers from previous paimon C calls.
 * `tag_name` must be a valid null-terminated C string.
 */
struct paimon_result_get_tag paimon_catalog_get_tag(const struct paimon_catalog *catalog,
                                                    const struct paimon_identifier *identifier,
                                                    const char *tag_name);

/**
 * Delete a tag.
 *
 * # Safety
 * `catalog` and `identifier` must be valid pointers from previous paimon C calls.
 * `tag_name` must be a valid null-terminated C string.
 */
struct paimon_error *paimon_catalog_delete_tag(const struct paimon_catalog *catalog,
                                               const struct paimon_identifier *identifier,
                                               const char *tag_name);

/**
 * Free a paimon_error.
 *
 * # Safety
 * Only call with errors returned from paimon C functions.
 */
void paimon_error_free(struct paimon_error *err);

/**
 * Create a reusable FileIO from a representative storage path and options.
 */
struct paimon_result_file_io_new paimon_file_io_create(const char *path,
                                                       const struct paimon_option *options,
                                                       uintptr_t options_len);

/**
 * Create a reusable FileIO backed by a caller-managed block cache.
 *
 * A non-null `callbacks->get` and a non-zero `block_size` are required.
 * `whitelist` may be null to use `meta,global-index`. Once validation and
 * storage construction succeed, Rust owns `callbacks->context` and invokes
 * `destroy` exactly once after the last derived FileIO/table is dropped.
 */
struct paimon_result_file_io_new paimon_file_io_create_with_cache_v1(const char *path,
                                                                     const struct paimon_option *options,
                                                                     uintptr_t options_len,
                                                                     const struct paimon_file_cache_callbacks_v1 *callbacks,
                                                                     uint64_t block_size,
                                                                     const char *whitelist);

/**
 * Free a FileIO handle. Tables created from it retain their own clone.
 */
void paimon_file_io_free(struct paimon_file_io *file_io);

/**
 * Create a new Identifier.
 *
 * # Safety
 * `database` and `object` must be valid null-terminated C strings, or null (returns error).
 */
struct paimon_result_identifier_new paimon_identifier_new(const char *database, const char *object);

/**
 * Free a paimon_identifier.
 *
 * # Safety
 * Only call with an identifier returned from `paimon_identifier_new`.
 */
void paimon_identifier_free(struct paimon_identifier *id);

/**
 * Create a shared reader and writer reservation budget in bytes.
 * Zero rejects nonempty reservations.
 */
struct paimon_result_resource_context paimon_resource_context_create(uintptr_t memory_limit_bytes);

/**
 * Read current and peak reservation bytes from a shared context.
 *
 * The counters are sampled independently. They are not process allocation metrics.
 *
 * # Safety
 * `context` must be a valid resource context handle, or null (returns error).
 * `metrics` must point to writable storage, or be null (returns error).
 */
struct paimon_error *paimon_resource_context_metrics(const struct paimon_resource_context *context,
                                                     struct paimon_resource_metrics *metrics);

/**
 * Free a resource context handle. Builders, streams, and writers retain their own clones.
 *
 * # Safety
 * `context` must be a handle returned by `paimon_resource_context_create`, or null.
 */
void paimon_resource_context_free(struct paimon_resource_context *context);

/**
 * Export the pinned table's write schema through the Arrow C Data Interface.
 * Uses the core Paimon-to-Arrow mapping without querying the catalog.
 *
 * The table is borrowed. The output remains valid after the table is freed.
 * Release it with its ArrowSchema release callback, not paimon_arrow_batch_free.
 * Errors leave the output unchanged. A live output must be released before reuse.
 *
 * # Safety
 * table must be a live table handle. schema must point to an initialized,
 * writable, empty ArrowSchema (release is null). Null pointers return an error.
 */
struct paimon_error *paimon_table_export_arrow_schema(const struct paimon_table *table,
                                                      void *schema);

/**
 * Create a table directly from a resolved Paimon table schema JSON.
 *
 * This constructor does not create a catalog or derive a warehouse. Storage
 * options are used only to build FileIO; they are not merged into the supplied
 * table schema. `branch` selects the branch-scoped managers while preserving
 * the supplied schema; pass null to default to the `main` branch.
 *
 * # Safety
 * All string pointers except `branch` must be valid null-terminated C strings.
 * `branch` may be null to select the default `main` branch, or a valid
 * null-terminated C string. `storage_options` must point to
 * `storage_options_len` valid `paimon_option` values, or be null when
 * `storage_options_len` is 0.
 */
struct paimon_result_get_table paimon_table_from_schema_json(const char *table_path,
                                                             const char *table_schema_json,
                                                             const char *database,
                                                             const char *table_name,
                                                             const char *branch,
                                                             const struct paimon_option *storage_options,
                                                             uintptr_t storage_options_len);

/**
 * Create a table from a resolved schema and a caller-created FileIO.
 *
 * The FileIO is cloned into the table, so its handle may be freed immediately
 * after this call. This additive API allows native embedders to share storage
 * and an externally managed cache across tables.
 *
 * # Safety
 * `file_io` must be returned by a Paimon FileIO constructor. All string
 * pointers except `branch` must be valid null-terminated C strings. `branch`
 * may be null to select `main`.
 */
struct paimon_result_get_table paimon_table_from_schema_json_with_file_io(const struct paimon_file_io *file_io,
                                                                          const char *table_path,
                                                                          const char *table_schema_json,
                                                                          const char *database,
                                                                          const char *table_name,
                                                                          const char *branch);

/**
 * Free a paimon_table.
 *
 * # Safety
 * Only call with a table returned from `paimon_catalog_get_table`,
 * `paimon_table_from_schema_json`, or
 * `paimon_table_from_schema_json_with_file_io`.
 */
void paimon_table_free(struct paimon_table *table);

/**
 * Return the latest snapshot as JSON, or JSON null when the table is empty.
 *
 * # Safety
 * `table` must be a valid pointer from a previous paimon C call.
 */
struct paimon_result_latest_snapshot paimon_table_latest_snapshot(const struct paimon_table *table);

/**
 * Create a new ReadBuilder from a Table.
 *
 * # Safety
 * `table` must be a valid pointer from `paimon_catalog_get_table` or
 * `paimon_table_from_schema_json`, or null (returns error).
 */
struct paimon_result_read_builder paimon_table_new_read_builder(const struct paimon_table *table);

/**
 * Create a ReadBuilder from a Table with scan options (e.g. time-travel
 * selectors `scan.snapshot-id` / `scan.tag-name` / `scan.timestamp-millis` / `scan.timestamp` /
 * `scan.watermark` / `scan.version`). At most one time-travel selector may be
 * set. A selector that does not resolve to a snapshot is an error (never a
 * silent read-of-latest).
 *
 * # Safety
 * `table` must be a valid pointer. `options` must be a valid pointer to
 * `options_len` `paimon_option` values, or null when `options_len` is 0.
 */
struct paimon_result_read_builder paimon_table_new_read_builder_with_options(const struct paimon_table *table,
                                                                             const struct paimon_option *options,
                                                                             uintptr_t options_len);

/**
 * Share a resource context with reads created from this builder.
 *
 * The builder clones the context, so the caller may free its handle after this call.
 * Passing null returns an error and leaves the builder unchanged.
 *
 * # Safety
 * `rb` must be a valid read builder handle, or null (returns error).
 * `context` must be a valid resource context handle, or null (returns error).
 */
struct paimon_error *paimon_read_builder_with_resources(struct paimon_read_builder *rb,
                                                        const struct paimon_resource_context *context);

/**
 * Free a paimon_read_builder.
 *
 * # Safety
 * Only call with a read_builder returned from `paimon_table_new_read_builder`.
 */
void paimon_read_builder_free(struct paimon_read_builder *rb);

/**
 * Set column projection for a ReadBuilder.
 *
 * The `columns` parameter is a null-terminated array of null-terminated C strings.
 * Output order follows the caller-specified order. An empty list is a valid
 * zero-column projection. An obvious typo — a name that matches no field under
 * any case sensitivity — is rejected by this call. Case-dependent resolution
 * (a name that matches only case-insensitively, or a case-fold ambiguity) is
 * deferred to `paimon_read_builder_new_read`, which uses the case sensitivity
 * effective then, so this stays order-independent with
 * `paimon_read_builder_with_case_sensitive`.
 *
 * # Safety
 * `rb` must be a valid pointer from `paimon_table_new_read_builder`, or null (returns error).
 * `columns` must be a null-terminated array of null-terminated C strings, or null for no projection.
 */
struct paimon_error *paimon_read_builder_with_projection(struct paimon_read_builder *rb,
                                                         const char *const *columns);

/**
 * Append a nullable Float32 field containing the selected IndexedSplit's score.
 * The caller supplies the output name. A null name clears this projection.
 * Ordinary projection calls affect only table fields. An unscored selection
 * produces nulls. The reader accepts one indexed split per call.
 *
 * # Safety
 * `rb` must be a live builder. A non-null `name` must be a UTF-8 C string.
 */
struct paimon_error *paimon_read_builder_with_index_score(struct paimon_read_builder *rb,
                                                          const char *name);

/**
 * Set a structured read type, including nested ROW/ARRAY/MAP projections.
 *
 * `read_type_json` uses Paimon's JSON array of DataFields, preserving field IDs
 * and the requested recursive types. The input is copied and can be freed
 * after this call. Core read-type semantics and validation apply when building
 * and executing the read; this does not modify the table's stored schema.
 *
 * The last successful call to this function or `with_projection` selects the
 * projection. An empty JSON array selects zero columns; null clears both
 * selectors. Invalid JSON leaves the builder unchanged. Name-based case
 * sensitivity does not rewrite the explicitly supplied field identities.
 *
 * # Safety
 * `rb` must be a valid read builder or null (returns error).
 * `read_type_json` must be null or a valid null-terminated UTF-8 string.
 */
struct paimon_error *paimon_read_builder_with_read_type_json(struct paimon_read_builder *rb,
                                                             const char *read_type_json);

/**
 * Set whether column-name matching for **projection** is case-sensitive for
 * this ReadBuilder. Defaults to `true` (exact match). When `false`, projected
 * column names are matched by ASCII case-folding and an ambiguous
 * (case-colliding) request errors.
 *
 * This does **not** affect predicate resolution: a predicate is resolved when
 * it is constructed, so its case sensitivity is chosen by which constructor
 * you call — `paimon_predicate_*` (case-sensitive) or the additive
 * `paimon_predicate_*_with_case_sensitive` variant — independently of this
 * setting.
 *
 * # Safety
 * `rb` must be a valid pointer from `paimon_table_new_read_builder`, or null (returns error).
 */
struct paimon_error *paimon_read_builder_with_case_sensitive(struct paimon_read_builder *rb,
                                                             bool case_sensitive);

/**
 * Set a row-count limit hint for scan planning.
 *
 * This lets planning stop selecting splits once the retained splits already
 * cover `limit` rows, cutting the plan-time I/O of listing every split's
 * stats when only the first N rows are wanted. It is a hint only: it does not
 * guarantee exactly `limit` rows are returned, so the caller still enforces
 * the final row limit when reading.
 *
 * # Safety
 * `rb` must be a valid pointer from `paimon_table_new_read_builder`, or null (returns error).
 */
struct paimon_error *paimon_read_builder_with_limit(struct paimon_read_builder *rb,
                                                    uintptr_t limit);

/**
 * Set a filter predicate for scan planning.
 *
 * The predicate is consumed (ownership transferred to the read builder).
 * Pass null to clear any previously set filter.
 *
 * # Safety
 * `rb` must be a valid pointer from `paimon_table_new_read_builder`, or null (returns error).
 * `predicate` must be a valid pointer from a `paimon_predicate_*` function, or null.
 */
struct paimon_error *paimon_read_builder_with_filter(struct paimon_read_builder *rb,
                                                     struct paimon_predicate *predicate);

/**
 * Create a new TableScan from a ReadBuilder.
 *
 * # Safety
 * `rb` must be a valid pointer from `paimon_table_new_read_builder`, or null (returns error).
 */
struct paimon_result_table_scan paimon_read_builder_new_scan(const struct paimon_read_builder *rb);

/**
 * Create a new TableRead from a ReadBuilder.
 *
 * # Safety
 * `rb` must be a valid pointer from `paimon_table_new_read_builder`, or null (returns error).
 */
struct paimon_result_new_read paimon_read_builder_new_read(const struct paimon_read_builder *rb);

/**
 * Free a paimon_table_scan.
 *
 * # Safety
 * Only call with a scan returned from `paimon_read_builder_new_scan`.
 */
void paimon_table_scan_free(struct paimon_table_scan *scan);

/**
 * Execute a scan plan to get splits.
 *
 * # Safety
 * `scan` must be a valid pointer from `paimon_read_builder_new_scan`, or null (returns error).
 */
struct paimon_result_plan paimon_table_scan_plan(const struct paimon_table_scan *scan);

/**
 * Build a one-split `paimon_plan` from a serialized Paimon-native `DataSplit`
 * or raw Java `IndexedSplit` byte buffer. `data` must be raw bytes (Base64
 * already decoded by the caller). IndexedSplit row ranges and scores are
 * preserved for `paimon_table_read_to_arrow`.
 *
 * The returned plan is usable with `paimon_table_read_to_arrow` and must be
 * freed with `paimon_plan_free`.
 *
 * # Safety
 * `data` must point to `len` valid bytes, or be null when `len == 0`.
 */
struct paimon_result_plan paimon_plan_from_split_bytes(const uint8_t *data, uintptr_t len);

/**
 * Free a paimon_plan.
 *
 * # Safety
 * Only call with a plan returned from `paimon_table_scan_plan`.
 * A plan returned from `paimon_plan_from_split_bytes` is also a valid source.
 */
void paimon_plan_free(struct paimon_plan *plan);

/**
 * Return the number of data splits in a plan.
 *
 * # Safety
 * `plan` must be a valid pointer from `paimon_table_scan_plan`, or null (returns 0).
 * A plan returned from `paimon_plan_from_split_bytes` is also a valid source.
 */
uintptr_t paimon_plan_num_splits(const struct paimon_plan *plan);

/**
 * Free a paimon_table_read.
 *
 * # Safety
 * Only call with a read returned from `paimon_read_builder_new_read`.
 */
void paimon_table_read_free(struct paimon_table_read *read);

/**
 * Read table data as Arrow record batches via a streaming reader.
 *
 * Returns a `paimon_record_batch_reader` that yields one batch at a time
 * via `paimon_record_batch_reader_next`. This avoids loading all batches
 * into memory at once.
 *
 * `offset` and `length` select a contiguous sub-range of splits from the
 * plan. The range is clamped to the available splits (out-of-range values
 * are silently adjusted).
 *
 * # Safety
 * `read` and `plan` must be valid pointers from previous paimon C calls, or null (returns error).
 */
struct paimon_result_record_batch_reader paimon_table_read_to_arrow(const struct paimon_table_read *read,
                                                                    const struct paimon_plan *plan,
                                                                    uintptr_t offset,
                                                                    uintptr_t length);

/**
 * Get the next Arrow record batch from the reader.
 *
 * When the stream is exhausted, both `batch.array` and `batch.schema` will
 * be null. On error, `error` will be non-null.
 *
 * After importing each batch, call `paimon_arrow_batch_free` to free the
 * ArrowArray and ArrowSchema container structs.
 *
 * # Safety
 * `reader` must be a valid pointer from `paimon_table_read_to_arrow`, or null (returns error).
 */
struct paimon_result_next_batch paimon_record_batch_reader_next(struct paimon_record_batch_reader *reader);

/**
 * Free a paimon_record_batch_reader.
 *
 * # Safety
 * Only call with a reader returned from `paimon_table_read_to_arrow` or
 * `paimon_vector_search_builder_execute_read`.
 */
void paimon_record_batch_reader_free(struct paimon_record_batch_reader *reader);

/**
 * Free the ArrowArray and ArrowSchema container structs for a single batch.
 *
 * # Safety
 * `batch` must contain valid pointers returned by `paimon_record_batch_reader_next`.
 */
void paimon_arrow_batch_free(struct paimon_arrow_batch batch);

/**
 * Create an equality predicate: `column = datum` (case-sensitive column match).
 *
 * For case-insensitive column matching use
 * `paimon_predicate_equal_with_case_sensitive`.
 *
 * # Safety
 * `table` and `column` must be valid pointers.
 */
struct paimon_result_predicate paimon_predicate_equal(const struct paimon_table *table,
                                                      const char *column,
                                                      struct paimon_datum datum);

/**
 * Create an equality predicate with configurable column-name case sensitivity.
 *
 * # Safety
 * `table` and `column` must be valid pointers.
 */
struct paimon_result_predicate paimon_predicate_equal_with_case_sensitive(const struct paimon_table *table,
                                                                          const char *column,
                                                                          struct paimon_datum datum,
                                                                          bool case_sensitive);

/**
 * Create a not-equal predicate: `column != datum` (case-sensitive column match).
 *
 * # Safety
 * `table` and `column` must be valid pointers.
 */
struct paimon_result_predicate paimon_predicate_not_equal(const struct paimon_table *table,
                                                          const char *column,
                                                          struct paimon_datum datum);

/**
 * Create a not-equal predicate with configurable column-name case sensitivity.
 *
 * # Safety
 * `table` and `column` must be valid pointers.
 */
struct paimon_result_predicate paimon_predicate_not_equal_with_case_sensitive(const struct paimon_table *table,
                                                                              const char *column,
                                                                              struct paimon_datum datum,
                                                                              bool case_sensitive);

/**
 * Create a less-than predicate: `column < datum` (case-sensitive column match).
 *
 * # Safety
 * `table` and `column` must be valid pointers.
 */
struct paimon_result_predicate paimon_predicate_less_than(const struct paimon_table *table,
                                                          const char *column,
                                                          struct paimon_datum datum);

/**
 * Create a less-than predicate with configurable column-name case sensitivity.
 *
 * # Safety
 * `table` and `column` must be valid pointers.
 */
struct paimon_result_predicate paimon_predicate_less_than_with_case_sensitive(const struct paimon_table *table,
                                                                              const char *column,
                                                                              struct paimon_datum datum,
                                                                              bool case_sensitive);

/**
 * Create a less-or-equal predicate: `column <= datum` (case-sensitive column match).
 *
 * # Safety
 * `table` and `column` must be valid pointers.
 */
struct paimon_result_predicate paimon_predicate_less_or_equal(const struct paimon_table *table,
                                                              const char *column,
                                                              struct paimon_datum datum);

/**
 * Create a less-or-equal predicate with configurable column-name case sensitivity.
 *
 * # Safety
 * `table` and `column` must be valid pointers.
 */
struct paimon_result_predicate paimon_predicate_less_or_equal_with_case_sensitive(const struct paimon_table *table,
                                                                                  const char *column,
                                                                                  struct paimon_datum datum,
                                                                                  bool case_sensitive);

/**
 * Create a greater-than predicate: `column > datum` (case-sensitive column match).
 *
 * # Safety
 * `table` and `column` must be valid pointers.
 */
struct paimon_result_predicate paimon_predicate_greater_than(const struct paimon_table *table,
                                                             const char *column,
                                                             struct paimon_datum datum);

/**
 * Create a greater-than predicate with configurable column-name case sensitivity.
 *
 * # Safety
 * `table` and `column` must be valid pointers.
 */
struct paimon_result_predicate paimon_predicate_greater_than_with_case_sensitive(const struct paimon_table *table,
                                                                                 const char *column,
                                                                                 struct paimon_datum datum,
                                                                                 bool case_sensitive);

/**
 * Create a greater-or-equal predicate: `column >= datum` (case-sensitive column match).
 *
 * # Safety
 * `table` and `column` must be valid pointers.
 */
struct paimon_result_predicate paimon_predicate_greater_or_equal(const struct paimon_table *table,
                                                                 const char *column,
                                                                 struct paimon_datum datum);

/**
 * Create a greater-or-equal predicate with configurable column-name case sensitivity.
 *
 * # Safety
 * `table` and `column` must be valid pointers.
 */
struct paimon_result_predicate paimon_predicate_greater_or_equal_with_case_sensitive(const struct paimon_table *table,
                                                                                     const char *column,
                                                                                     struct paimon_datum datum,
                                                                                     bool case_sensitive);

/**
 * Create an IS NULL predicate (case-sensitive column match).
 *
 * # Safety
 * `table` and `column` must be valid pointers.
 */
struct paimon_result_predicate paimon_predicate_is_null(const struct paimon_table *table,
                                                        const char *column);

/**
 * Create an IS NULL predicate with configurable column-name case sensitivity.
 *
 * # Safety
 * `table` and `column` must be valid pointers.
 */
struct paimon_result_predicate paimon_predicate_is_null_with_case_sensitive(const struct paimon_table *table,
                                                                            const char *column,
                                                                            bool case_sensitive);

/**
 * Create an IS NOT NULL predicate (case-sensitive column match).
 *
 * # Safety
 * `table` and `column` must be valid pointers.
 */
struct paimon_result_predicate paimon_predicate_is_not_null(const struct paimon_table *table,
                                                            const char *column);

/**
 * Create an IS NOT NULL predicate with configurable column-name case sensitivity.
 *
 * # Safety
 * `table` and `column` must be valid pointers.
 */
struct paimon_result_predicate paimon_predicate_is_not_null_with_case_sensitive(const struct paimon_table *table,
                                                                                const char *column,
                                                                                bool case_sensitive);

/**
 * Create an IN predicate: `column IN (datum1, datum2, ...)` (case-sensitive column match).
 *
 * # Safety
 * `table`, `column`, and `datums` must be valid pointers. `datums_len` must be the length.
 */
struct paimon_result_predicate paimon_predicate_is_in(const struct paimon_table *table,
                                                      const char *column,
                                                      const struct paimon_datum *datums,
                                                      uintptr_t datums_len);

/**
 * Create an IN predicate with configurable column-name case sensitivity.
 *
 * # Safety
 * `table`, `column`, and `datums` must be valid pointers. `datums_len` must be the length.
 */
struct paimon_result_predicate paimon_predicate_is_in_with_case_sensitive(const struct paimon_table *table,
                                                                          const char *column,
                                                                          const struct paimon_datum *datums,
                                                                          uintptr_t datums_len,
                                                                          bool case_sensitive);

/**
 * Create a NOT IN predicate: `column NOT IN (datum1, datum2, ...)` (case-sensitive column match).
 *
 * # Safety
 * `table`, `column`, and `datums` must be valid pointers. `datums_len` must be the length.
 */
struct paimon_result_predicate paimon_predicate_is_not_in(const struct paimon_table *table,
                                                          const char *column,
                                                          const struct paimon_datum *datums,
                                                          uintptr_t datums_len);

/**
 * Create a NOT IN predicate with configurable column-name case sensitivity.
 *
 * # Safety
 * `table`, `column`, and `datums` must be valid pointers. `datums_len` must be the length.
 */
struct paimon_result_predicate paimon_predicate_is_not_in_with_case_sensitive(const struct paimon_table *table,
                                                                              const char *column,
                                                                              const struct paimon_datum *datums,
                                                                              uintptr_t datums_len,
                                                                              bool case_sensitive);

/**
 * Create a starts-with predicate: `column LIKE 'datum%'` (case-sensitive column match).
 *
 * # Safety
 * `table` and `column` must be valid pointers.
 */
struct paimon_result_predicate paimon_predicate_starts_with(const struct paimon_table *table,
                                                            const char *column,
                                                            struct paimon_datum datum);

/**
 * Create a starts-with predicate with configurable column-name case sensitivity.
 *
 * # Safety
 * `table` and `column` must be valid pointers.
 */
struct paimon_result_predicate paimon_predicate_starts_with_with_case_sensitive(const struct paimon_table *table,
                                                                                const char *column,
                                                                                struct paimon_datum datum,
                                                                                bool case_sensitive);

/**
 * Create an ends-with predicate: `column LIKE '%datum'` (case-sensitive column match).
 *
 * # Safety
 * `table` and `column` must be valid pointers.
 */
struct paimon_result_predicate paimon_predicate_ends_with(const struct paimon_table *table,
                                                          const char *column,
                                                          struct paimon_datum datum);

/**
 * Create an ends-with predicate with configurable column-name case sensitivity.
 *
 * # Safety
 * `table` and `column` must be valid pointers.
 */
struct paimon_result_predicate paimon_predicate_ends_with_with_case_sensitive(const struct paimon_table *table,
                                                                              const char *column,
                                                                              struct paimon_datum datum,
                                                                              bool case_sensitive);

/**
 * Create a contains predicate: `column LIKE '%datum%'` (case-sensitive column match).
 *
 * # Safety
 * `table` and `column` must be valid pointers.
 */
struct paimon_result_predicate paimon_predicate_contains(const struct paimon_table *table,
                                                         const char *column,
                                                         struct paimon_datum datum);

/**
 * Create a contains predicate with configurable column-name case sensitivity.
 *
 * # Safety
 * `table` and `column` must be valid pointers.
 */
struct paimon_result_predicate paimon_predicate_contains_with_case_sensitive(const struct paimon_table *table,
                                                                             const char *column,
                                                                             struct paimon_datum datum,
                                                                             bool case_sensitive);

/**
 * Create a LIKE predicate: `column LIKE pattern ESCAPE escape` (case-sensitive
 * column match). `escape == 0` uses the default escape character.
 *
 * # Safety
 * `table` and `column` must be valid pointers.
 */
struct paimon_result_predicate paimon_predicate_like(const struct paimon_table *table,
                                                     const char *column,
                                                     struct paimon_datum pattern,
                                                     char escape);

/**
 * Create a LIKE predicate with configurable column-name case sensitivity.
 *
 * # Safety
 * `table` and `column` must be valid pointers.
 */
struct paimon_result_predicate paimon_predicate_like_with_case_sensitive(const struct paimon_table *table,
                                                                         const char *column,
                                                                         struct paimon_datum pattern,
                                                                         char escape,
                                                                         bool case_sensitive);

/**
 * Create a BETWEEN predicate: `low <= column <= high` (inclusive, case-sensitive
 * column match).
 *
 * # Safety
 * `table` and `column` must be valid pointers.
 */
struct paimon_result_predicate paimon_predicate_between(const struct paimon_table *table,
                                                        const char *column,
                                                        struct paimon_datum low,
                                                        struct paimon_datum high);

/**
 * Create a BETWEEN predicate with configurable column-name case sensitivity.
 *
 * # Safety
 * `table` and `column` must be valid pointers.
 */
struct paimon_result_predicate paimon_predicate_between_with_case_sensitive(const struct paimon_table *table,
                                                                            const char *column,
                                                                            struct paimon_datum low,
                                                                            struct paimon_datum high,
                                                                            bool case_sensitive);

/**
 * Create a NOT BETWEEN predicate: `column < low OR column > high`
 * (case-sensitive column match).
 *
 * # Safety
 * `table` and `column` must be valid pointers.
 */
struct paimon_result_predicate paimon_predicate_not_between(const struct paimon_table *table,
                                                            const char *column,
                                                            struct paimon_datum low,
                                                            struct paimon_datum high);

/**
 * Create a NOT BETWEEN predicate with configurable column-name case sensitivity.
 *
 * # Safety
 * `table` and `column` must be valid pointers.
 */
struct paimon_result_predicate paimon_predicate_not_between_with_case_sensitive(const struct paimon_table *table,
                                                                                const char *column,
                                                                                struct paimon_datum low,
                                                                                struct paimon_datum high,
                                                                                bool case_sensitive);

/**
 * Combine two predicates with AND. Consumes both inputs.
 *
 * If either input is null — e.g. forwarded straight from a leaf constructor
 * that failed and returned a null predicate — both inputs are freed and null
 * is returned instead of dereferencing the null pointer (which is undefined
 * behavior and crashes the host). This mirrors the null tolerance of
 * `paimon_predicate_free` and `paimon_read_builder_with_filter`.
 *
 * # Safety
 * `a` and `b` must each be a valid pointer from a predicate function, or null.
 */
struct paimon_predicate *paimon_predicate_and(struct paimon_predicate *a,
                                              struct paimon_predicate *b);

/**
 * Combine two predicates with OR. Consumes both inputs.
 *
 * If either input is null — e.g. forwarded straight from a leaf constructor
 * that failed and returned a null predicate — both inputs are freed and null
 * is returned instead of dereferencing the null pointer (which is undefined
 * behavior and crashes the host). This mirrors the null tolerance of
 * `paimon_predicate_free` and `paimon_read_builder_with_filter`.
 *
 * # Safety
 * `a` and `b` must each be a valid pointer from a predicate function, or null.
 */
struct paimon_predicate *paimon_predicate_or(struct paimon_predicate *a,
                                             struct paimon_predicate *b);

/**
 * Negate a predicate with NOT. Consumes the input.
 *
 * If the input is null — e.g. forwarded straight from a leaf constructor that
 * failed and returned a null predicate — null is returned instead of
 * dereferencing the null pointer (which is undefined behavior and crashes the
 * host). This mirrors the null tolerance of `paimon_predicate_free`.
 *
 * # Safety
 * `p` must be a valid pointer from a predicate function, or null.
 */
struct paimon_predicate *paimon_predicate_not(struct paimon_predicate *p);

/**
 * Free a paimon_predicate.
 *
 * # Safety
 * Only call with a predicate returned from paimon predicate functions.
 */
void paimon_predicate_free(struct paimon_predicate *p);

/**
 * Free a paimon_bytes buffer.
 *
 * # Safety
 * Only call with bytes returned from paimon C functions.
 */
void paimon_bytes_free(struct paimon_bytes bytes);

/**
 * Free a paimon_string_list and every string it owns.
 *
 * # Safety
 * Only call with a list returned from a paimon C function, exactly once.
 */
void paimon_string_list_free(struct paimon_string_list list);

/**
 * # Safety
 * `array` was returned by a Paimon C function and has not been freed.
 * This frees every buffer and the array itself; do not free elements separately.
 */
void paimon_bytes_array_free(struct paimon_bytes_array array);

/**
 * Search a DE or PK plan and read projected rows plus __paimon_search_score.
 * The plan is borrowed and can be reused by other queries. Neither the plan nor
 * the reader needs to remain alive after the returned Arrow stream is created.
 * # Safety
 * read and plan must be live handles from vector API constructors, or null (error).
 */
struct paimon_result_record_batch_reader paimon_vector_read_read(const struct paimon_vector_read *read,
                                                                 const struct paimon_vector_plan *plan);

/**
 * Free a vector reader. Null is accepted.
 * # Safety
 * read must be a live owned vector reader handle, or null.
 */
void paimon_vector_read_free(struct paimon_vector_read *read);

/**
 * Resolve a snapshot and plan vector search for either a DE or PK table.
 * The returned plan is independent of the scan; free it with paimon_vector_plan_free.
 * # Safety
 * scan must be a live handle from paimon_vector_search_builder_new_scan, or null (error).
 */
struct paimon_result_vector_plan paimon_vector_scan_plan(const struct paimon_vector_scan *scan);

/**
 * Construct a common read plan from already-decoded Java PK bucket splits.
 * Capture the supplied snapshot ID, or the scan's configured snapshot for
 * unversioned buckets, without replanning the index manifest.
 * Handles are borrowed and copied;
 * callers may free them as soon as this returns. Failure leaves inputs intact.
 * Empty input, DE scans and mixed snapshots are rejected.
 * # Safety
 * scan must be a live scan handle. splits must point to count live split pointers;
 * null pointers, uninitialized handles and zero/oversized counts return an error.
 */
struct paimon_result_vector_plan paimon_vector_scan_plan_from_bucket_splits(const struct paimon_vector_scan *scan,
                                                                            const struct paimon_bucket_vector_search_split *const *splits,
                                                                            uintptr_t count);

/**
 * Free a vector scan. Null is accepted.
 * # Safety
 * scan must be a live owned scan handle, or null.
 */
void paimon_vector_scan_free(struct paimon_vector_scan *scan);

/**
 * Free a vector plan. Null is accepted.
 * # Safety
 * plan must be a live owned vector plan handle, or null.
 */
void paimon_vector_plan_free(struct paimon_vector_plan *plan);

/**
 * Create a new vector-search builder from a Table.
 *
 * # Safety
 * `table` must be a valid pointer from `paimon_catalog_get_table` or
 * `paimon_table_from_schema_json`, or null (returns error).
 */
struct paimon_result_vector_search_builder paimon_table_new_vector_search_builder(const struct paimon_table *table);

/**
 * Set the target vector column for a vector-search builder.
 *
 * # Safety
 * `b` must be a valid pointer from `paimon_table_new_vector_search_builder`, or
 * null (returns error). `column` must be a valid C string.
 */
struct paimon_error *paimon_vector_search_builder_with_vector_column(struct paimon_vector_search_builder *b,
                                                                     const char *column);

/**
 * Set the query vector for a vector-search builder.
 *
 * The `len` floats at `data` are copied into the builder; the caller retains
 * ownership of `data`. An empty vector (`len == 0`) is rejected.
 *
 * # Safety
 * `b` must be a valid pointer from `paimon_table_new_vector_search_builder`, or
 * null (returns error). `data` must point to `len` `f32` values when `len > 0`.
 */
struct paimon_error *paimon_vector_search_builder_with_query_vector(struct paimon_vector_search_builder *b,
                                                                    const float *data,
                                                                    uintptr_t len);

/**
 * Set the maximum number of results for a vector-search builder.
 *
 * # Safety
 * `b` must be a valid pointer from `paimon_table_new_vector_search_builder`, or
 * null (returns error).
 */
struct paimon_error *paimon_vector_search_builder_with_limit(struct paimon_vector_search_builder *b,
                                                             uintptr_t limit);

/**
 * Restrict candidates to the inclusive global row-ID interval before Top-K.
 *
 * # Safety
 * A non-null builder must be a live vector-search handle.
 */
struct paimon_error *paimon_vector_search_builder_with_row_range(struct paimon_vector_search_builder *b,
                                                                 int64_t from,
                                                                 int64_t to);

/**
 * Require the persisted vector metric to match the requested metric.
 *
 * # Safety
 * A non-null builder must be a live vector-search handle. A non-null metric must be a null-terminated UTF-8 string.
 */
struct paimon_error *paimon_vector_search_builder_with_distance_metric(struct paimon_vector_search_builder *b,
                                                                       const char *metric);

/**
 * Set scan/search options for a vector-search builder.
 *
 * # Safety
 * `b` must be a valid pointer from `paimon_table_new_vector_search_builder`, or
 * null (returns error). `options` must be a valid pointer to `len`
 * `paimon_option` values, or null when `len` is 0.
 */
struct paimon_error *paimon_vector_search_builder_with_options(struct paimon_vector_search_builder *b,
                                                               const struct paimon_option *options,
                                                               uintptr_t len);

/**
 * Set an optional scalar predicate applied before vector Top-K.
 *
 * The Rust core resolves the predicate to an allow-list for the selected
 * primary-key or data-evolution/global-index search path.
 *
 * The predicate is consumed (ownership transferred to the builder). Pass null
 * to clear any previously set filter.
 *
 * # Safety
 * `b` must be a valid pointer from `paimon_table_new_vector_search_builder`, or
 * null (returns error). `predicate` must be a valid pointer from a
 * `paimon_predicate_*` function, or null.
 */
struct paimon_error *paimon_vector_search_builder_with_filter(struct paimon_vector_search_builder *b,
                                                              struct paimon_predicate *predicate);

/**
 * Restrict the columns materialized by `paimon_vector_search_builder_execute_read`
 * to `columns` (plus the always-appended `__paimon_search_score`). Without this
 * call `execute_read` materializes every user table column. Only affects
 * `execute_read`.
 *
 * `columns` is a null-terminated array of null-terminated C strings; output
 * order follows the caller-specified order. An empty list is a valid zero-column
 * projection (only the score column is materialized). Pass null to clear any
 * previously set projection.
 *
 * Unlike `paimon_read_builder_with_projection`, this does not validate column
 * names eagerly: the vector builder resolves the projection against the schema
 * when the search runs, so an unknown column surfaces as an error from
 * `paimon_vector_search_builder_execute_read`.
 *
 * # Safety
 * `b` must be a valid pointer from `paimon_table_new_vector_search_builder`, or
 * null (returns error). `columns` must be a null-terminated array of
 * null-terminated C strings, or null to clear the projection.
 */
struct paimon_error *paimon_vector_search_builder_with_projection(struct paimon_vector_search_builder *b,
                                                                  const char *const *columns);

/**
 * Free a paimon_vector_search_builder.
 *
 * # Safety
 * Only call with a builder returned from `paimon_table_new_vector_search_builder`.
 */
void paimon_vector_search_builder_free(struct paimon_vector_search_builder *b);

/**
 * Execute the vector search and return a streaming Arrow reader over the
 * materialized rows (projected user columns plus `__paimon_search_score`).
 * Works for both primary-key and data-evolution tables. Consume via
 * `paimon_record_batch_reader_next` and free with `paimon_record_batch_reader_free`.
 *
 * # Safety
 * `b` must be a valid pointer from `paimon_table_new_vector_search_builder`, or
 * null (returns an error result).
 */
struct paimon_result_record_batch_reader paimon_vector_search_builder_execute_read(struct paimon_vector_search_builder *b);

/**
 * Return an Arrow reader of global Int64 row IDs and Float32 scores. Free the returned reader with paimon_record_batch_reader_free.
 *
 * # Safety
 * A non-null builder must be a live vector-search handle.
 */
struct paimon_result_record_batch_reader paimon_vector_search_builder_execute_scored(struct paimon_vector_search_builder *b);

/**
 * Create an owned DE or PK vector scan. The vector column must be configured;
 * a query vector and limit are not required. Free with paimon_vector_scan_free.
 * # Safety
 * builder must be a live vector-search builder handle, or null (error).
 */
struct paimon_result_vector_scan paimon_vector_search_builder_new_scan(const struct paimon_vector_search_builder *builder);

/**
 * Create an owned DE or PK reader from configured query parameters and projection.
 * The builder may then be freed. Free the reader with paimon_vector_read_free.
 * # Safety
 * builder must be a live vector-search builder handle, or null (error).
 */
struct paimon_result_vector_read paimon_vector_search_builder_new_read(const struct paimon_vector_search_builder *builder);

/**
 * Create a new WriteBuilder from a Table.
 *
 * The returned WriteBuilder holds a shared `commit_user` (UUID) that will be
 * used by both `new_write()` and `new_commit()` for duplicate-commit detection.
 *
 * # Safety
 * `table` must be a valid pointer from `paimon_catalog_get_table` or
 * `paimon_table_from_schema_json`, or null (returns error).
 */
struct paimon_result_write_builder paimon_table_new_write_builder(const struct paimon_table *table);

/**
 * Create a one-shot fixed-bucket WriteBuilder for a postpone table.
 * An explicit bucket plan is optional. Without one, core reuses existing
 * layouts and uses the configured default or infers new partition counts.
 *
 * # Safety
 * `table` must be a valid table pointer, or null (returns error).
 */
struct paimon_result_postpone_fixed_bucket_write_builder paimon_table_new_postpone_fixed_bucket_write_builder(const struct paimon_table *table);

/**
 * Create a WriteBuilder with a caller-provided stable commit identity.
 *
 * Writers whose messages are merged into one logical commit must use the
 * same `commit_user`.
 *
 * # Safety
 * `table` must be a valid table pointer. `commit_user` must be a valid UTF-8
 * C string and a safe file-name segment.
 */
struct paimon_result_write_builder paimon_table_new_write_builder_with_commit_user(const struct paimon_table *table,
                                                                                   const char *commit_user);

/**
 * Create a fixed-bucket WriteBuilder with a stable commit identity.
 * Share an explicit bucket plan across distributed writers. Without one, core
 * reuses existing layouts and infers new counts independently per writer.
 *
 * # Safety
 * `table` must be a valid table pointer. `commit_user` must be a valid UTF-8
 * C string and a safe file-name segment.
 */
struct paimon_result_postpone_fixed_bucket_write_builder paimon_table_new_postpone_fixed_bucket_write_builder_with_commit_user(const struct paimon_table *table,
                                                                                                                               const char *commit_user);

/**
 * Free a paimon_write_builder.
 *
 * # Safety
 * Only call with a write_builder returned from `paimon_table_new_write_builder`.
 */
void paimon_write_builder_free(struct paimon_write_builder *wb);

/**
 * Enable overwrite mode for the WriteBuilder.
 *
 * # Safety
 * `wb` must be a valid pointer from `paimon_table_new_write_builder`, or null (returns error).
 */
struct paimon_error *paimon_write_builder_with_overwrite(struct paimon_write_builder *wb);

/**
 * Share a resource context with writers created from this builder.
 * The builder clones the context, so the caller may free its handle afterward.
 * Passing null returns an error and leaves the builder unchanged.
 *
 * # Safety
 * `wb` must be a valid write builder handle, or null (returns error).
 * `context` must be a valid resource context handle, or null (returns error).
 */
struct paimon_error *paimon_write_builder_with_resources(struct paimon_write_builder *wb,
                                                         const struct paimon_resource_context *context);

/**
 * Free a postpone fixed-bucket write builder.
 *
 * # Safety
 * Only call with a builder returned from
 * `paimon_table_new_postpone_fixed_bucket_write_builder`.
 */
void paimon_postpone_fixed_bucket_write_builder_free(struct paimon_postpone_fixed_bucket_write_builder *wb);

/**
 * Enable overwrite mode for a postpone fixed-bucket write operation.
 *
 * # Safety
 * `wb` must be a valid fixed-bucket builder, or null (returns error).
 */
struct paimon_error *paimon_postpone_fixed_bucket_write_builder_with_overwrite(struct paimon_postpone_fixed_bucket_write_builder *wb);

/**
 * Share a resource context with fixed-bucket writers created from this builder.
 * The builder clones the context, so the caller may free its handle afterward.
 * Passing null returns an error and leaves the builder unchanged.
 *
 * # Safety
 * `wb` must be a valid fixed-bucket builder handle, or null (returns error).
 * `context` must be a valid resource context handle, or null (returns error).
 */
struct paimon_error *paimon_postpone_fixed_bucket_write_builder_with_resources(struct paimon_postpone_fixed_bucket_write_builder *wb,
                                                                               const struct paimon_resource_context *context);

/**
 * Set a shared `partition -> total_buckets` plan.
 * The caller retains ownership when pointer or builder validation fails. Once
 * Arrow import starts, this call consumes both structs even if plan validation
 * returns an error.
 *
 * # Safety
 * `wb` must be a valid postpone fixed-bucket builder. `array` and
 * `schema` must point to initialized Arrow C Data structs.
 */
struct paimon_error *paimon_postpone_fixed_bucket_write_builder_with_bucket_plan(struct paimon_postpone_fixed_bucket_write_builder *wb,
                                                                                 void *array,
                                                                                 void *schema);

/**
 * Create a standard TableWrite from a standard WriteBuilder.
 *
 * # Safety
 * wb must be a valid standard builder, or null (returns error).
 */
struct paimon_result_table_write paimon_write_builder_new_write(const struct paimon_write_builder *wb);

/**
 * Create a postpone fixed-bucket TableWrite.
 *
 * # Safety
 * wb must be a valid fixed-bucket builder, or null (returns error).
 */
struct paimon_result_postpone_fixed_bucket_table_write paimon_postpone_fixed_bucket_write_builder_new_write(const struct paimon_postpone_fixed_bucket_write_builder *wb);

/**
 * Close a standard TableWrite with best-effort cleanup of unprepared output.
 * May flush buffered output to storage before attempting deletion.
 * Deletion failures are not reported and may leave uncommitted files.
 *
 * Previously prepared commit messages remain owned by the caller. This does not free
 * the handle; call `paimon_table_write_free` after closing it.
 *
 * # Safety
 * `tw` must be a live standard TableWrite handle, or null (returns an error).
 * The handle must not be used concurrently.
 */
struct paimon_error *paimon_table_write_close(struct paimon_table_write *tw);

/**
 * Free a standard TableWrite.
 *
 * # Safety
 * Only call with a write returned from paimon_write_builder_new_write.
 */
void paimon_table_write_free(struct paimon_table_write *tw);

/**
 * Free a postpone fixed-bucket TableWrite.
 *
 * # Safety
 * Only call with a write returned from
 * paimon_postpone_fixed_bucket_write_builder_new_write.
 */
void paimon_postpone_fixed_bucket_table_write_free(struct paimon_postpone_fixed_bucket_table_write *tw);

/**
 * Write one Arrow record batch with a standard TableWrite.
 *
 * Ownership of array and schema is transferred once Arrow import starts.
 */
struct paimon_error *paimon_table_write_write_arrow_batch(struct paimon_table_write *tw,
                                                          void *array,
                                                          void *schema);

/**
 * Write a batch whose rows all belong to the supplied bucket and a single partition.
 * Supports HASH_FIXED and HASH_DYNAMIC (excluding cross-partition updates).
 * Postpone-bucket tables (`bucket = -2`) are rejected even if a routing plan
 * has been configured. The caller is responsible for routing the rows to the correct bucket.
 * Ownership of `array` and `schema` is transferred once Arrow import starts.
 *
 * # Safety
 * `tw` must be a live writer. `array` and `schema` must point to valid Arrow C Data structures.
 */
struct paimon_error *paimon_table_write_write_arrow_batch_with_bucket(struct paimon_table_write *tw,
                                                                      void *array,
                                                                      void *schema,
                                                                      int32_t bucket);

/**
 * Write one Arrow record batch with a postpone fixed-bucket TableWrite.
 *
 * Ownership of array and schema is transferred once Arrow import starts.
 */
struct paimon_error *paimon_postpone_fixed_bucket_table_write_write_arrow_batch(struct paimon_postpone_fixed_bucket_table_write *tw,
                                                                                void *array,
                                                                                void *schema);

/**
 * Prepare standard commit messages.
 *
 * The returned handle remains owned by the caller.
 */
struct paimon_result_prepare_commit paimon_table_write_prepare_commit(struct paimon_table_write *tw);

/**
 * Prepare postpone fixed-bucket commit messages.
 *
 * The returned handle remains owned by the caller.
 */
struct paimon_result_postpone_fixed_bucket_prepare_commit paimon_postpone_fixed_bucket_table_write_prepare_commit(struct paimon_postpone_fixed_bucket_table_write *tw);

/**
 * Create a standard TableCommit from a standard WriteBuilder.
 */
struct paimon_result_table_commit paimon_write_builder_new_commit(const struct paimon_write_builder *wb);

/**
 * Create a postpone fixed-bucket TableCommit.
 */
struct paimon_result_postpone_fixed_bucket_table_commit paimon_postpone_fixed_bucket_write_builder_new_commit(const struct paimon_postpone_fixed_bucket_write_builder *wb);

/**
 * Free a standard TableCommit.
 */
void paimon_table_commit_free(struct paimon_table_commit *tc);

/**
 * Free a postpone fixed-bucket TableCommit.
 */
void paimon_postpone_fixed_bucket_table_commit_free(struct paimon_postpone_fixed_bucket_table_commit *tc);

/**
 * Version of the Java CommitMessageSerializer bodies exported by this library.
 * The version is not embedded in each body; transport it alongside the bytes.
 */
int32_t paimon_commit_messages_serializer_version(void);

/**
 * Write the number of messages in a standard message handle to count.
 * The handle is borrowed; count is unchanged on error.
 *
 * # Safety
 * msgs must be a live standard message handle and count must point to writable
 * storage, or either may be null (returns an error).
 */
struct paimon_error *paimon_commit_messages_count(const struct paimon_commit_messages *msgs,
                                                  uintptr_t *count);

/**
 * Export one unframed Java v14 body per message, preserving message order.
 * Table identity, commit_user and overwrite mode are not part of the bodies.
 * Format Table messages are unsupported. No postpone-specific handle is accepted.
 *
 * The input handle is borrowed. The returned buffers own their bytes and must
 * be freed with paimon_bytes_array_free, independently of the input handle.
 * On failure, the returned array is empty and the input remains usable.
 *
 * # Safety
 * msgs must be a live standard message handle, or null (returns an error).
 */
struct paimon_result_bytes_array paimon_commit_messages_serialize(const struct paimon_commit_messages *msgs);

/**
 * Export count messages starting at offset, in order, limiting the sum of
 * their unframed Java body lengths to max_bytes. No list or RPC framing is added.
 * The output uses the same version and ownership as paimon_commit_messages_serialize.
 *
 * An empty range at or before the end is valid, including with a zero limit.
 * Invalid ranges return InvalidInput; an exceeded limit returns ResourceExhausted.
 * Errors return no partial output and leave the messages usable for a smaller
 * range retry. This bounds output length, not temporary allocations or peak memory.
 *
 * # Safety
 * msgs must be a live standard message handle, or null (returns an error).
 */
struct paimon_result_bytes_array paimon_commit_messages_serialize_range(const struct paimon_commit_messages *msgs,
                                                                        uintptr_t offset,
                                                                        uintptr_t count,
                                                                        uintptr_t max_bytes);

/**
 * Import Java v14 bodies and bind them to the target standard committer.
 * The target supplies table location, commit_user and overwrite mode; the wire
 * bodies contain none of these. The caller must route messages to the correct
 * table and operation. This function cannot authenticate their original context.
 * Format Table committers are unsupported.
 *
 * Input buffers and tc are borrowed only for this call. The returned handle
 * owns its metadata and a copy of the context; free it with
 * paimon_commit_messages_free. An empty list is valid. Any error returns a null
 * handle, without changing the committer or transferring input ownership.
 *
 * # Safety
 * tc must be a live standard committer, or null (returns an error). For nonzero
 * bodies_len, bodies must point to that many initialized paimon_byte_slice
 * values, each referring to readable bytes for this call. Null, empty and
 * oversized individual buffers return an error.
 */
struct paimon_result_prepare_commit paimon_commit_messages_deserialize(const struct paimon_table_commit *tc,
                                                                       int32_t version,
                                                                       const struct paimon_byte_slice *bodies,
                                                                       uintptr_t bodies_len);

/**
 * Free standard commit messages.
 */
void paimon_commit_messages_free(struct paimon_commit_messages *msgs);

/**
 * Free postpone fixed-bucket commit messages.
 */
void paimon_postpone_fixed_bucket_commit_messages_free(struct paimon_postpone_fixed_bucket_commit_messages *msgs);

/**
 * Merge standard commit messages for one logical commit.
 */
struct paimon_error *paimon_commit_messages_merge(struct paimon_commit_messages *target,
                                                  const struct paimon_commit_messages *source);

/**
 * Merge postpone fixed-bucket messages for one logical commit.
 */
struct paimon_error *paimon_postpone_fixed_bucket_commit_messages_merge(struct paimon_postpone_fixed_bucket_commit_messages *target,
                                                                        const struct paimon_postpone_fixed_bucket_commit_messages *source);

/**
 * Commit standard append messages.
 */
struct paimon_error *paimon_table_commit_commit(const struct paimon_table_commit *tc,
                                                struct paimon_commit_messages *msgs);

/**
 * Commit standard append messages with an identifier.
 */
struct paimon_error *paimon_table_commit_commit_with_identifier(const struct paimon_table_commit *tc,
                                                                struct paimon_commit_messages *msgs,
                                                                int64_t commit_identifier);

/**
 * Filter a committed identifier before committing standard append messages.
 */
struct paimon_error *paimon_table_commit_filter_and_commit_with_identifier(const struct paimon_table_commit *tc,
                                                                           struct paimon_commit_messages *msgs,
                                                                           int64_t commit_identifier);

/**
 * Commit standard overwrite messages.
 */
struct paimon_error *paimon_table_commit_overwrite(const struct paimon_table_commit *tc,
                                                   struct paimon_commit_messages *msgs);

/**
 * Commit standard overwrite messages with an identifier.
 */
struct paimon_error *paimon_table_commit_overwrite_with_identifier(const struct paimon_table_commit *tc,
                                                                   struct paimon_commit_messages *msgs,
                                                                   int64_t commit_identifier);

/**
 * Truncate a table with a standard TableCommit.
 */
struct paimon_error *paimon_table_commit_truncate_table(const struct paimon_table_commit *tc);

/**
 * Truncate a table with a stable identifier.
 */
struct paimon_error *paimon_table_commit_truncate_table_with_identifier(const struct paimon_table_commit *tc,
                                                                        int64_t commit_identifier);

/**
 * Abort standard commit messages.
 */
struct paimon_error *paimon_table_commit_abort(const struct paimon_table_commit *tc,
                                               struct paimon_commit_messages *msgs);

/**
 * Commit postpone fixed-bucket messages using the builder's mode.
 */
struct paimon_error *paimon_postpone_fixed_bucket_table_commit_commit(const struct paimon_postpone_fixed_bucket_table_commit *tc,
                                                                      struct paimon_postpone_fixed_bucket_commit_messages *msgs);

/**
 * Commit postpone fixed-bucket messages with an identifier.
 */
struct paimon_error *paimon_postpone_fixed_bucket_table_commit_commit_with_identifier(const struct paimon_postpone_fixed_bucket_table_commit *tc,
                                                                                      struct paimon_postpone_fixed_bucket_commit_messages *msgs,
                                                                                      int64_t commit_identifier);

/**
 * Filter a committed identifier before committing fixed-bucket messages.
 */
struct paimon_error *paimon_postpone_fixed_bucket_table_commit_filter_and_commit_with_identifier(const struct paimon_postpone_fixed_bucket_table_commit *tc,
                                                                                                 struct paimon_postpone_fixed_bucket_commit_messages *msgs,
                                                                                                 int64_t commit_identifier);

/**
 * Truncate a table with a postpone fixed-bucket TableCommit.
 */
struct paimon_error *paimon_postpone_fixed_bucket_table_commit_truncate_table(const struct paimon_postpone_fixed_bucket_table_commit *tc);

/**
 * Truncate a table with a stable identifier.
 */
struct paimon_error *paimon_postpone_fixed_bucket_table_commit_truncate_table_with_identifier(const struct paimon_postpone_fixed_bucket_table_commit *tc,
                                                                                              int64_t commit_identifier);

/**
 * Abort postpone fixed-bucket commit messages.
 */
struct paimon_error *paimon_postpone_fixed_bucket_table_commit_abort(const struct paimon_postpone_fixed_bucket_table_commit *tc,
                                                                     struct paimon_postpone_fixed_bucket_commit_messages *msgs);

#ifdef __cplusplus
}  // extern "C"
#endif  // __cplusplus

#endif  /* PAIMON_C_H */
