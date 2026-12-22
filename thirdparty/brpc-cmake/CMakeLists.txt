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

# Apache brpc 1.4.0 (with Doris brpc-*.patch + source-build 01-sanitizer-bthread.patch).
# Hand-written instead of add_subdirectory because upstream CMakeLists.txt
# writes generated config.h directly into src/butil/, overrides CMAKE_C_FLAGS
# and CMAKE_CXX_FLAGS (-O2, -DNDEBUG, -std=c++11), and builds host tools/shared
# libraries unconditionally.
#
# Target: brpc (libbrpc.a; alias: brpc-static).
# Headers: <brpc/...> <bthread/...> <butil/...> <bvar/...> <json2pb/...>
#          <mcpack2pb/...> <idl_options.pb.h>

tp_require_source(BRPC)
find_package(Threads REQUIRED)

set(_brpc_dir "${TP_BRPC_DIR}")
set(_brpc_gen_dir "${CMAKE_CURRENT_BINARY_DIR}/brpc/proto")
file(MAKE_DIRECTORY "${_brpc_gen_dir}")

# Copy public header trees (not symlinked, because generated butil/config.h and
# brpc/*.pb.h live alongside them in TP_INCLUDE_DIR and thirdparty/src must
# remain read-only).
foreach (_brpc_hdr_tree IN ITEMS brpc bthread butil bvar json2pb mcpack2pb)
    tp_stage_tree("${_brpc_dir}/src/${_brpc_hdr_tree}" "${_brpc_hdr_tree}"
        PATTERNS "*.h" "*.hpp")
endforeach()

# config.h.in undefs BRPC_WITH_GLOG and then runs `#cmakedefine BRPC_WITH_GLOG @WITH_GLOG_VAL@`,
# so both BRPC_WITH_GLOG (truthy indicator) and WITH_GLOG_VAL ("1") must be set.
function(_brpc_configure_config_h src_dir dst_file)
    set(BRPC_WITH_GLOG 1)
    set(WITH_GLOG_VAL "1")
    configure_file("${src_dir}/config.h.in" "${dst_file}" @ONLY)
endfunction()
_brpc_configure_config_h("${_brpc_dir}" "${TP_INCLUDE_DIR}/butil/config.h")

set(_brpc_protos
    "idl_options.proto"
    "brpc/rtmp.proto"
    "brpc/rpc_dump.proto"
    "brpc/get_favicon.proto"
    "brpc/span.proto"
    "brpc/builtin_service.proto"
    "brpc/get_js.proto"
    "brpc/errno.proto"
    "brpc/nshead_meta.proto"
    "brpc/options.proto"
    "brpc/policy/baidu_rpc_meta.proto"
    "brpc/policy/hulu_pbrpc_meta.proto"
    "brpc/policy/public_pbrpc_meta.proto"
    "brpc/policy/sofa_pbrpc_meta.proto"
    "brpc/policy/mongo.proto"
    "brpc/trackme.proto"
    "brpc/streaming_rpc_meta.proto"
    "brpc/proto_base.proto")

# Pre-generate and stage brpc's public .pb.h headers at configure time when
# absent so every downstream consumer (including precompiled headers,
# standalone tools, and clang-tidy runs before a full build) finds
# <brpc/options.pb.h> et al. in TP_INCLUDE_DIR immediately; the Ninja
# custom_command rules below still keep incremental .proto rebuilds accurate.
if (TP_PROTOC_EXECUTABLE AND NOT EXISTS "${TP_INCLUDE_DIR}/brpc/options.pb.h")
    set(_brpc_abs_protos "")
    foreach (_brpc_p IN LISTS _brpc_protos)
        list(APPEND _brpc_abs_protos "${_brpc_dir}/src/${_brpc_p}")
    endforeach()
    set(_brpc_protoc_incs "-I${_brpc_dir}/src")
    if (DEFINED TP_PROTOBUF_DIR AND IS_DIRECTORY "${TP_PROTOBUF_DIR}/src")
        list(APPEND _brpc_protoc_incs "-I${TP_PROTOBUF_DIR}/src")
    else()
        list(APPEND _brpc_protoc_incs "-I${TP_INCLUDE_DIR}")
    endif()
    execute_process(
        COMMAND "${TP_PROTOC_EXECUTABLE}"
                ${_brpc_protoc_incs}
                "--cpp_out=${_brpc_gen_dir}"
                ${_brpc_abs_protos}
        RESULT_VARIABLE _brpc_protoc_rc)
    if (NOT _brpc_protoc_rc EQUAL 0)
        message(FATAL_ERROR "[brpc] configure-time protoc failed (rc=${_brpc_protoc_rc})")
    endif()
    foreach (_brpc_p IN LISTS _brpc_protos)
        string(REGEX REPLACE "\\.proto$" "" _brpc_s "${_brpc_p}")
        configure_file("${_brpc_gen_dir}/${_brpc_s}.pb.h" "${TP_INCLUDE_DIR}/${_brpc_s}.pb.h" COPYONLY)
    endforeach()
    unset(_brpc_abs_protos)
    unset(_brpc_protoc_incs)
    unset(_brpc_protoc_rc)
    unset(_brpc_p)
    unset(_brpc_s)
endif()

tp_protobuf_generate(_brpc_proto_srcs _brpc_proto_hdrs
    PROTO_PATH "${_brpc_dir}/src"
    OUT_DIR    "${_brpc_gen_dir}"
    PROTOS     ${_brpc_protos})

# Stage generated .pb.h files into TP_INCLUDE_DIR without placing .pb.cc files
# into TP_INCLUDE_DIR, matching the golden installed/include tree 1:1.
set(_brpc_staged_proto_hdrs "")
foreach (_brpc_proto_rel IN LISTS _brpc_protos)
    string(REGEX REPLACE "\\.proto$" "" _brpc_proto_stem "${_brpc_proto_rel}")
    set(_brpc_gen_pb_h "${_brpc_gen_dir}/${_brpc_proto_stem}.pb.h")
    set(_brpc_dst_pb_h "${TP_INCLUDE_DIR}/${_brpc_proto_stem}.pb.h")
    get_filename_component(_brpc_dst_pb_dir "${_brpc_dst_pb_h}" DIRECTORY)
    file(MAKE_DIRECTORY "${_brpc_dst_pb_dir}")
    add_custom_command(
        OUTPUT  "${_brpc_dst_pb_h}"
        COMMAND "${CMAKE_COMMAND}" -E copy_if_different
                "${_brpc_gen_pb_h}" "${_brpc_dst_pb_h}"
        DEPENDS "${_brpc_gen_pb_h}"
        COMMENT "[stage] ${_brpc_proto_stem}.pb.h"
        VERBATIM)
    list(APPEND _brpc_staged_proto_hdrs "${_brpc_dst_pb_h}")
endforeach()

add_custom_target(brpc_proto_headers DEPENDS ${_brpc_staged_proto_hdrs})

set(_brpc_butil_srcs
    "${_brpc_dir}/src/butil/third_party/dmg_fp/g_fmt.cc"
    "${_brpc_dir}/src/butil/third_party/dmg_fp/dtoa_wrapper.cc"
    "${_brpc_dir}/src/butil/third_party/dynamic_annotations/dynamic_annotations.c"
    "${_brpc_dir}/src/butil/third_party/icu/icu_utf.cc"
    "${_brpc_dir}/src/butil/third_party/superfasthash/superfasthash.c"
    "${_brpc_dir}/src/butil/third_party/modp_b64/modp_b64.cc"
    "${_brpc_dir}/src/butil/third_party/symbolize/demangle.cc"
    "${_brpc_dir}/src/butil/third_party/symbolize/symbolize.cc"
    "${_brpc_dir}/src/butil/third_party/snappy/snappy-sinksource.cc"
    "${_brpc_dir}/src/butil/third_party/snappy/snappy-stubs-internal.cc"
    "${_brpc_dir}/src/butil/third_party/snappy/snappy.cc"
    "${_brpc_dir}/src/butil/third_party/murmurhash3/murmurhash3.cpp"
    "${_brpc_dir}/src/butil/arena.cpp"
    "${_brpc_dir}/src/butil/at_exit.cc"
    "${_brpc_dir}/src/butil/atomicops_internals_x86_gcc.cc"
    "${_brpc_dir}/src/butil/base64.cc"
    "${_brpc_dir}/src/butil/big_endian.cc"
    "${_brpc_dir}/src/butil/cpu.cc"
    "${_brpc_dir}/src/butil/debug/alias.cc"
    "${_brpc_dir}/src/butil/debug/asan_invalid_access.cc"
    "${_brpc_dir}/src/butil/debug/crash_logging.cc"
    "${_brpc_dir}/src/butil/debug/debugger.cc"
    "${_brpc_dir}/src/butil/debug/debugger_posix.cc"
    "${_brpc_dir}/src/butil/debug/dump_without_crashing.cc"
    "${_brpc_dir}/src/butil/debug/proc_maps_linux.cc"
    "${_brpc_dir}/src/butil/debug/stack_trace.cc"
    "${_brpc_dir}/src/butil/debug/stack_trace_posix.cc"
    "${_brpc_dir}/src/butil/environment.cc"
    "${_brpc_dir}/src/butil/files/file.cc"
    "${_brpc_dir}/src/butil/files/file_posix.cc"
    "${_brpc_dir}/src/butil/files/file_enumerator.cc"
    "${_brpc_dir}/src/butil/files/file_enumerator_posix.cc"
    "${_brpc_dir}/src/butil/files/file_path.cc"
    "${_brpc_dir}/src/butil/files/file_path_constants.cc"
    "${_brpc_dir}/src/butil/files/memory_mapped_file.cc"
    "${_brpc_dir}/src/butil/files/memory_mapped_file_posix.cc"
    "${_brpc_dir}/src/butil/files/scoped_file.cc"
    "${_brpc_dir}/src/butil/files/scoped_temp_dir.cc"
    "${_brpc_dir}/src/butil/file_util.cc"
    "${_brpc_dir}/src/butil/file_util_posix.cc"
    "${_brpc_dir}/src/butil/guid.cc"
    "${_brpc_dir}/src/butil/guid_posix.cc"
    "${_brpc_dir}/src/butil/hash.cc"
    "${_brpc_dir}/src/butil/lazy_instance.cc"
    "${_brpc_dir}/src/butil/location.cc"
    "${_brpc_dir}/src/butil/memory/aligned_memory.cc"
    "${_brpc_dir}/src/butil/memory/ref_counted.cc"
    "${_brpc_dir}/src/butil/memory/ref_counted_memory.cc"
    "${_brpc_dir}/src/butil/memory/singleton.cc"
    "${_brpc_dir}/src/butil/memory/weak_ptr.cc"
    "${_brpc_dir}/src/butil/posix/file_descriptor_shuffle.cc"
    "${_brpc_dir}/src/butil/posix/global_descriptors.cc"
    "${_brpc_dir}/src/butil/process_util.cc"
    "${_brpc_dir}/src/butil/rand_util.cc"
    "${_brpc_dir}/src/butil/rand_util_posix.cc"
    "${_brpc_dir}/src/butil/fast_rand.cpp"
    "${_brpc_dir}/src/butil/safe_strerror_posix.cc"
    "${_brpc_dir}/src/butil/sha1_portable.cc"
    "${_brpc_dir}/src/butil/strings/latin1_string_conversions.cc"
    "${_brpc_dir}/src/butil/strings/nullable_string16.cc"
    "${_brpc_dir}/src/butil/strings/safe_sprintf.cc"
    "${_brpc_dir}/src/butil/strings/string16.cc"
    "${_brpc_dir}/src/butil/strings/string_number_conversions.cc"
    "${_brpc_dir}/src/butil/strings/string_split.cc"
    "${_brpc_dir}/src/butil/strings/string_piece.cc"
    "${_brpc_dir}/src/butil/strings/string_util.cc"
    "${_brpc_dir}/src/butil/strings/string_util_constants.cc"
    "${_brpc_dir}/src/butil/strings/stringprintf.cc"
    "${_brpc_dir}/src/butil/strings/utf_offset_string_conversions.cc"
    "${_brpc_dir}/src/butil/strings/utf_string_conversion_utils.cc"
    "${_brpc_dir}/src/butil/strings/utf_string_conversions.cc"
    "${_brpc_dir}/src/butil/synchronization/cancellation_flag.cc"
    "${_brpc_dir}/src/butil/synchronization/condition_variable_posix.cc"
    "${_brpc_dir}/src/butil/synchronization/waitable_event_posix.cc"
    "${_brpc_dir}/src/butil/threading/non_thread_safe_impl.cc"
    "${_brpc_dir}/src/butil/threading/platform_thread_posix.cc"
    "${_brpc_dir}/src/butil/threading/simple_thread.cc"
    "${_brpc_dir}/src/butil/threading/thread_checker_impl.cc"
    "${_brpc_dir}/src/butil/threading/thread_collision_warner.cc"
    "${_brpc_dir}/src/butil/threading/thread_id_name_manager.cc"
    "${_brpc_dir}/src/butil/threading/thread_local_posix.cc"
    "${_brpc_dir}/src/butil/threading/thread_local_storage.cc"
    "${_brpc_dir}/src/butil/threading/thread_local_storage_posix.cc"
    "${_brpc_dir}/src/butil/threading/thread_restrictions.cc"
    "${_brpc_dir}/src/butil/threading/watchdog.cc"
    "${_brpc_dir}/src/butil/time/clock.cc"
    "${_brpc_dir}/src/butil/time/default_clock.cc"
    "${_brpc_dir}/src/butil/time/default_tick_clock.cc"
    "${_brpc_dir}/src/butil/time/tick_clock.cc"
    "${_brpc_dir}/src/butil/time/time.cc"
    "${_brpc_dir}/src/butil/time/time_posix.cc"
    "${_brpc_dir}/src/butil/version.cc"
    "${_brpc_dir}/src/butil/logging.cc"
    "${_brpc_dir}/src/butil/class_name.cpp"
    "${_brpc_dir}/src/butil/errno.cpp"
    "${_brpc_dir}/src/butil/find_cstr.cpp"
    "${_brpc_dir}/src/butil/status.cpp"
    "${_brpc_dir}/src/butil/string_printf.cpp"
    "${_brpc_dir}/src/butil/thread_local.cpp"
    "${_brpc_dir}/src/butil/unix_socket.cpp"
    "${_brpc_dir}/src/butil/endpoint.cpp"
    "${_brpc_dir}/src/butil/fd_utility.cpp"
    "${_brpc_dir}/src/butil/files/temp_file.cpp"
    "${_brpc_dir}/src/butil/files/file_watcher.cpp"
    "${_brpc_dir}/src/butil/time.cpp"
    "${_brpc_dir}/src/butil/zero_copy_stream_as_streambuf.cpp"
    "${_brpc_dir}/src/butil/crc32c.cc"
    "${_brpc_dir}/src/butil/containers/case_ignored_flat_map.cpp"
    "${_brpc_dir}/src/butil/iobuf.cpp"
    "${_brpc_dir}/src/butil/binary_printer.cpp"
    "${_brpc_dir}/src/butil/recordio.cc"
    "${_brpc_dir}/src/butil/popen.cpp")

if (OS_LINUX)
    list(APPEND _brpc_butil_srcs
        "${_brpc_dir}/src/butil/file_util_linux.cc"
        "${_brpc_dir}/src/butil/threading/platform_thread_linux.cc"
        "${_brpc_dir}/src/butil/strings/sys_string_conversions_posix.cc")
elseif (OS_MACOSX)
    set(_brpc_mac_mm_srcs
        "${_brpc_dir}/src/butil/mac/bundle_locations.mm"
        "${_brpc_dir}/src/butil/mac/foundation_util.mm"
        "${_brpc_dir}/src/butil/file_util_mac.mm"
        "${_brpc_dir}/src/butil/threading/platform_thread_mac.mm"
        "${_brpc_dir}/src/butil/strings/sys_string_conversions_mac.mm")
    # Compile Objective-C++ files through the CXX toolchain flags without
    # requiring enable_language(OBJCXX) at project root.
    set_source_files_properties(${_brpc_mac_mm_srcs}
        PROPERTIES LANGUAGE CXX COMPILE_OPTIONS "-x;objective-c++")
    list(APPEND _brpc_butil_srcs
        ${_brpc_mac_mm_srcs}
        "${_brpc_dir}/src/butil/time/time_mac.cc"
        "${_brpc_dir}/src/butil/mac/scoped_mach_port.cc")
endif()

set(_brpc_bvar_srcs
    "${_brpc_dir}/src/bvar/collector.cpp"
    "${_brpc_dir}/src/bvar/default_variables.cpp"
    "${_brpc_dir}/src/bvar/detail/percentile.cpp"
    "${_brpc_dir}/src/bvar/detail/sampler.cpp"
    "${_brpc_dir}/src/bvar/gflag.cpp"
    "${_brpc_dir}/src/bvar/latency_recorder.cpp"
    "${_brpc_dir}/src/bvar/mvariable.cpp"
    "${_brpc_dir}/src/bvar/variable.cpp")

set(_brpc_bthread_srcs
    "${_brpc_dir}/src/bthread/bthread.cpp"
    "${_brpc_dir}/src/bthread/butex.cpp"
    "${_brpc_dir}/src/bthread/condition_variable.cpp"
    "${_brpc_dir}/src/bthread/context.cpp"
    "${_brpc_dir}/src/bthread/countdown_event.cpp"
    "${_brpc_dir}/src/bthread/errno.cpp"
    "${_brpc_dir}/src/bthread/execution_queue.cpp"
    "${_brpc_dir}/src/bthread/fd.cpp"
    "${_brpc_dir}/src/bthread/id.cpp"
    "${_brpc_dir}/src/bthread/interrupt_pthread.cpp"
    "${_brpc_dir}/src/bthread/key.cpp"
    "${_brpc_dir}/src/bthread/mutex.cpp"
    "${_brpc_dir}/src/bthread/stack.cpp"
    "${_brpc_dir}/src/bthread/sys_futex.cpp"
    "${_brpc_dir}/src/bthread/task_control.cpp"
    "${_brpc_dir}/src/bthread/task_group.cpp"
    "${_brpc_dir}/src/bthread/timer_thread.cpp")

set(_brpc_json2pb_srcs
    "${_brpc_dir}/src/json2pb/encode_decode.cpp"
    "${_brpc_dir}/src/json2pb/json_to_pb.cpp"
    "${_brpc_dir}/src/json2pb/pb_to_json.cpp"
    "${_brpc_dir}/src/json2pb/protobuf_map.cpp")

set(_brpc_mcpack2pb_srcs
    "${_brpc_dir}/src/mcpack2pb/field_type.cpp"
    "${_brpc_dir}/src/mcpack2pb/mcpack2pb.cpp"
    "${_brpc_dir}/src/mcpack2pb/parser.cpp"
    "${_brpc_dir}/src/mcpack2pb/serializer.cpp")

# Excludes event_dispatcher_{epoll,kqueue}.cpp (included by event_dispatcher.cpp)
# and thrift*.cpp (WITH_THRIFT=OFF).
set(_brpc_core_srcs
    "${_brpc_dir}/src/brpc/acceptor.cpp"
    "${_brpc_dir}/src/brpc/adaptive_connection_type.cpp"
    "${_brpc_dir}/src/brpc/adaptive_max_concurrency.cpp"
    "${_brpc_dir}/src/brpc/amf.cpp"
    "${_brpc_dir}/src/brpc/builtin/bad_method_service.cpp"
    "${_brpc_dir}/src/brpc/builtin/bthreads_service.cpp"
    "${_brpc_dir}/src/brpc/builtin/common.cpp"
    "${_brpc_dir}/src/brpc/builtin/connections_service.cpp"
    "${_brpc_dir}/src/brpc/builtin/dir_service.cpp"
    "${_brpc_dir}/src/brpc/builtin/flags_service.cpp"
    "${_brpc_dir}/src/brpc/builtin/flot_min_js.cpp"
    "${_brpc_dir}/src/brpc/builtin/get_favicon_service.cpp"
    "${_brpc_dir}/src/brpc/builtin/get_js_service.cpp"
    "${_brpc_dir}/src/brpc/builtin/health_service.cpp"
    "${_brpc_dir}/src/brpc/builtin/hotspots_service.cpp"
    "${_brpc_dir}/src/brpc/builtin/ids_service.cpp"
    "${_brpc_dir}/src/brpc/builtin/index_service.cpp"
    "${_brpc_dir}/src/brpc/builtin/jquery_min_js.cpp"
    "${_brpc_dir}/src/brpc/builtin/list_service.cpp"
    "${_brpc_dir}/src/brpc/builtin/pprof_perl.cpp"
    "${_brpc_dir}/src/brpc/builtin/pprof_service.cpp"
    "${_brpc_dir}/src/brpc/builtin/prometheus_metrics_service.cpp"
    "${_brpc_dir}/src/brpc/builtin/protobufs_service.cpp"
    "${_brpc_dir}/src/brpc/builtin/rpcz_service.cpp"
    "${_brpc_dir}/src/brpc/builtin/sockets_service.cpp"
    "${_brpc_dir}/src/brpc/builtin/sorttable_js.cpp"
    "${_brpc_dir}/src/brpc/builtin/status_service.cpp"
    "${_brpc_dir}/src/brpc/builtin/threads_service.cpp"
    "${_brpc_dir}/src/brpc/builtin/vars_service.cpp"
    "${_brpc_dir}/src/brpc/builtin/version_service.cpp"
    "${_brpc_dir}/src/brpc/builtin/viz_min_js.cpp"
    "${_brpc_dir}/src/brpc/builtin/vlog_service.cpp"
    "${_brpc_dir}/src/brpc/channel.cpp"
    "${_brpc_dir}/src/brpc/circuit_breaker.cpp"
    "${_brpc_dir}/src/brpc/cluster_recover_policy.cpp"
    "${_brpc_dir}/src/brpc/compress.cpp"
    "${_brpc_dir}/src/brpc/controller.cpp"
    "${_brpc_dir}/src/brpc/details/has_epollrdhup.cpp"
    "${_brpc_dir}/src/brpc/details/health_check.cpp"
    "${_brpc_dir}/src/brpc/details/hpack.cpp"
    "${_brpc_dir}/src/brpc/details/http_message.cpp"
    "${_brpc_dir}/src/brpc/details/http_parser.cpp"
    "${_brpc_dir}/src/brpc/details/load_balancer_with_naming.cpp"
    "${_brpc_dir}/src/brpc/details/mesalink_ssl_helper.cpp"
    "${_brpc_dir}/src/brpc/details/method_status.cpp"
    "${_brpc_dir}/src/brpc/details/naming_service_thread.cpp"
    "${_brpc_dir}/src/brpc/details/rtmp_utils.cpp"
    "${_brpc_dir}/src/brpc/details/ssl_helper.cpp"
    "${_brpc_dir}/src/brpc/details/tcmalloc_extension.cpp"
    "${_brpc_dir}/src/brpc/details/usercode_backup_pool.cpp"
    "${_brpc_dir}/src/brpc/esp_message.cpp"
    "${_brpc_dir}/src/brpc/event_dispatcher.cpp"
    "${_brpc_dir}/src/brpc/global.cpp"
    "${_brpc_dir}/src/brpc/grpc.cpp"
    "${_brpc_dir}/src/brpc/http2.cpp"
    "${_brpc_dir}/src/brpc/http_header.cpp"
    "${_brpc_dir}/src/brpc/http_method.cpp"
    "${_brpc_dir}/src/brpc/http_status_code.cpp"
    "${_brpc_dir}/src/brpc/input_messenger.cpp"
    "${_brpc_dir}/src/brpc/load_balancer.cpp"
    "${_brpc_dir}/src/brpc/memcache.cpp"
    "${_brpc_dir}/src/brpc/nshead_message.cpp"
    "${_brpc_dir}/src/brpc/nshead_pb_service_adaptor.cpp"
    "${_brpc_dir}/src/brpc/nshead_service.cpp"
    "${_brpc_dir}/src/brpc/parallel_channel.cpp"
    "${_brpc_dir}/src/brpc/partition_channel.cpp"
    "${_brpc_dir}/src/brpc/periodic_naming_service.cpp"
    "${_brpc_dir}/src/brpc/periodic_task.cpp"
    "${_brpc_dir}/src/brpc/policy/auto_concurrency_limiter.cpp"
    "${_brpc_dir}/src/brpc/policy/baidu_naming_service.cpp"
    "${_brpc_dir}/src/brpc/policy/baidu_rpc_protocol.cpp"
    "${_brpc_dir}/src/brpc/policy/consistent_hashing_load_balancer.cpp"
    "${_brpc_dir}/src/brpc/policy/constant_concurrency_limiter.cpp"
    "${_brpc_dir}/src/brpc/policy/consul_naming_service.cpp"
    "${_brpc_dir}/src/brpc/policy/couchbase_authenticator.cpp"
    "${_brpc_dir}/src/brpc/policy/dh.cpp"
    "${_brpc_dir}/src/brpc/policy/discovery_naming_service.cpp"
    "${_brpc_dir}/src/brpc/policy/domain_naming_service.cpp"
    "${_brpc_dir}/src/brpc/policy/dynpart_load_balancer.cpp"
    "${_brpc_dir}/src/brpc/policy/esp_authenticator.cpp"
    "${_brpc_dir}/src/brpc/policy/esp_protocol.cpp"
    "${_brpc_dir}/src/brpc/policy/file_naming_service.cpp"
    "${_brpc_dir}/src/brpc/policy/giano_authenticator.cpp"
    "${_brpc_dir}/src/brpc/policy/gzip_compress.cpp"
    "${_brpc_dir}/src/brpc/policy/hasher.cpp"
    "${_brpc_dir}/src/brpc/policy/http2_rpc_protocol.cpp"
    "${_brpc_dir}/src/brpc/policy/http_rpc_protocol.cpp"
    "${_brpc_dir}/src/brpc/policy/hulu_pbrpc_protocol.cpp"
    "${_brpc_dir}/src/brpc/policy/list_naming_service.cpp"
    "${_brpc_dir}/src/brpc/policy/locality_aware_load_balancer.cpp"
    "${_brpc_dir}/src/brpc/policy/memcache_binary_protocol.cpp"
    "${_brpc_dir}/src/brpc/policy/mongo_protocol.cpp"
    "${_brpc_dir}/src/brpc/policy/nacos_naming_service.cpp"
    "${_brpc_dir}/src/brpc/policy/nova_pbrpc_protocol.cpp"
    "${_brpc_dir}/src/brpc/policy/nshead_mcpack_protocol.cpp"
    "${_brpc_dir}/src/brpc/policy/nshead_protocol.cpp"
    "${_brpc_dir}/src/brpc/policy/public_pbrpc_protocol.cpp"
    "${_brpc_dir}/src/brpc/policy/randomized_load_balancer.cpp"
    "${_brpc_dir}/src/brpc/policy/redis_authenticator.cpp"
    "${_brpc_dir}/src/brpc/policy/redis_protocol.cpp"
    "${_brpc_dir}/src/brpc/policy/remote_file_naming_service.cpp"
    "${_brpc_dir}/src/brpc/policy/round_robin_load_balancer.cpp"
    "${_brpc_dir}/src/brpc/policy/rtmp_protocol.cpp"
    "${_brpc_dir}/src/brpc/policy/snappy_compress.cpp"
    "${_brpc_dir}/src/brpc/policy/sofa_pbrpc_protocol.cpp"
    "${_brpc_dir}/src/brpc/policy/streaming_rpc_protocol.cpp"
    "${_brpc_dir}/src/brpc/policy/timeout_concurrency_limiter.cpp"
    "${_brpc_dir}/src/brpc/policy/ubrpc2pb_protocol.cpp"
    "${_brpc_dir}/src/brpc/policy/weighted_randomized_load_balancer.cpp"
    "${_brpc_dir}/src/brpc/policy/weighted_round_robin_load_balancer.cpp"
    "${_brpc_dir}/src/brpc/progressive_attachment.cpp"
    "${_brpc_dir}/src/brpc/protocol.cpp"
    "${_brpc_dir}/src/brpc/rdma/block_pool.cpp"
    "${_brpc_dir}/src/brpc/rdma/rdma_endpoint.cpp"
    "${_brpc_dir}/src/brpc/rdma/rdma_helper.cpp"
    "${_brpc_dir}/src/brpc/redis_command.cpp"
    "${_brpc_dir}/src/brpc/redis.cpp"
    "${_brpc_dir}/src/brpc/redis_reply.cpp"
    "${_brpc_dir}/src/brpc/reloadable_flags.cpp"
    "${_brpc_dir}/src/brpc/restful.cpp"
    "${_brpc_dir}/src/brpc/retry_policy.cpp"
    "${_brpc_dir}/src/brpc/rpc_dump.cpp"
    "${_brpc_dir}/src/brpc/rtmp.cpp"
    "${_brpc_dir}/src/brpc/selective_channel.cpp"
    "${_brpc_dir}/src/brpc/serialized_request.cpp"
    "${_brpc_dir}/src/brpc/server.cpp"
    "${_brpc_dir}/src/brpc/server_id.cpp"
    "${_brpc_dir}/src/brpc/simple_data_pool.cpp"
    "${_brpc_dir}/src/brpc/socket.cpp"
    "${_brpc_dir}/src/brpc/socket_map.cpp"
    "${_brpc_dir}/src/brpc/span.cpp"
    "${_brpc_dir}/src/brpc/ssl_options.cpp"
    "${_brpc_dir}/src/brpc/stream.cpp"
    "${_brpc_dir}/src/brpc/trackme.cpp"
    "${_brpc_dir}/src/brpc/ts.cpp"
    "${_brpc_dir}/src/brpc/uri.cpp")

add_library(brpc STATIC
    ${_brpc_butil_srcs}
    ${_brpc_bvar_srcs}
    ${_brpc_bthread_srcs}
    ${_brpc_json2pb_srcs}
    ${_brpc_mcpack2pb_srcs}
    ${_brpc_core_srcs}
    ${_brpc_proto_srcs}
    ${_brpc_staged_proto_hdrs})
set_target_properties(brpc PROPERTIES OUTPUT_NAME brpc)
add_dependencies(brpc brpc_proto_headers)

# Put TP_INCLUDE_DIR (with staged butil/config.h and .pb.h) and _brpc_gen_dir
# ahead of raw src/ so `#include "butil/config.h"` resolves without touching src/.
target_include_directories(brpc BEFORE PRIVATE
    "${TP_INCLUDE_DIR}"
    "${_brpc_gen_dir}"
    "${_brpc_dir}/src")
target_include_directories(brpc SYSTEM PUBLIC
    "${TP_INCLUDE_DIR}"
    "${_brpc_gen_dir}")

target_compile_options(brpc PRIVATE
    -fstrict-aliasing
    "$<$<COMPILE_LANGUAGE:CXX>:-Wno-invalid-offsetof>")
if (OS_LINUX AND ARCH_AARCH64 AND COMPILER_GCC)
    # Upstream CMakeLists.txt workaround for GCC GCSE crash in libcontext on arm64.
    target_compile_options(brpc PRIVATE "$<$<COMPILE_LANGUAGE:CXX>:-fno-gcse>")
endif()

set(_brpc_priv_defs
    BRPC_WITH_RDMA=0
    GFLAGS_NS=google
    __const__=__unused__
    _GNU_SOURCE
    USE_SYMBOLIZE
    NO_TCMALLOC
    __STDC_FORMAT_MACROS
    __STDC_LIMIT_MACROS
    __STDC_CONSTANT_MACROS
    "BRPC_REVISION=\"1.4.0\""
    __STRICT_ANSI__)

# FastPthreadMutex uses raw futexes without TSan annotations; omitting this
# macro under TSAN falls back to butil::Mutex (pthread_mutex_t) in mutex.h.
if (NOT CMAKE_BUILD_TYPE STREQUAL "TSAN")
    list(APPEND _brpc_priv_defs BTHREAD_USE_FAST_PTHREAD_MUTEX)
endif()

if (OS_MACOSX)
    list(APPEND _brpc_priv_defs _DARWIN_C_SOURCE USE_DARWIN_UUID_FIX)
    # Stage uuid_string_t typedef before Foundation/CarbonCore headers include
    # <uuid/uuid.h>, which resolves to Doris's bundled libuuid header in
    # TP_INCLUDE_DIR rather than MacOSX.sdk's /usr/include/uuid/uuid.h.
    set(_brpc_macos_uuid_hdr "${_brpc_gen_dir}/brpc_macos_uuid_fix.h")
    file(WRITE "${_brpc_macos_uuid_hdr}"
"#ifndef DORIS_BRPC_MACOS_UUID_FIX_H
#define DORIS_BRPC_MACOS_UUID_FIX_H
#ifdef __APPLE__
#include <uuid/uuid.h>
#ifndef _UUID_STRING_T
#define _UUID_STRING_T
typedef char uuid_string_t[37];
#endif
#endif
#endif
")
    target_compile_options(brpc PRIVATE -include "${_brpc_macos_uuid_hdr}")
endif()

# Match Chromium/butil sanitizer macros with Doris's DORIS_MODE_DEFINES so
# butil/atomicops.h, compiler_specific.h, and platform_thread_linux.cc select
# the sanitizer-aware code paths consistently across the link boundary.
if (CMAKE_BUILD_TYPE STREQUAL "ASAN" OR CMAKE_BUILD_TYPE STREQUAL "ASAN_UT")
    list(APPEND _brpc_priv_defs ADDRESS_SANITIZER)
elseif (CMAKE_BUILD_TYPE STREQUAL "LSAN")
    list(APPEND _brpc_priv_defs LEAK_SANITIZER)
elseif (CMAKE_BUILD_TYPE STREQUAL "TSAN")
    list(APPEND _brpc_priv_defs THREAD_SANITIZER)
elseif (CMAKE_BUILD_TYPE STREQUAL "MSAN")
    list(APPEND _brpc_priv_defs MEMORY_SANITIZER)
endif()

target_compile_definitions(brpc
    PUBLIC  BRPC_WITH_GLOG=1
    PRIVATE ${_brpc_priv_defs})

target_link_libraries(brpc PUBLIC
    gflags
    glog
    protobuf
    protoc_lib
    leveldb
    openssl
    crypto
    libz
    Threads::Threads
    ${CMAKE_DL_LIBS}
    $<$<TARGET_EXISTS:tsan_header>:tsan_header>)

if (OS_LINUX)
    target_link_libraries(brpc PUBLIC rt)
elseif (OS_MACOSX)
    target_link_libraries(brpc PUBLIC
        "-framework CoreFoundation"
        "-framework CoreGraphics"
        "-framework CoreData"
        "-framework CoreText"
        "-framework Foundation"
        "-framework Security")
endif()

tp_alias(brpc-static brpc)
