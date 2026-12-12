// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#pragma once

#include <bthread/countdown_event.h>

#include <chrono>
#include <cstddef>
#include <memory>
#include <optional>
#include <string>

#include "common/status.h"
#include "cpp/obj-storage/client/obj_storage_client.h"
#include "io/fs/file_system.h"
#include "io/fs/file_writer.h"
#include "io/fs/obj_storage_file_buffer.h"
#include "io/fs/path.h"

namespace doris {

namespace io {
struct AsyncCloseStatusPack;
class ObjStorageClientHolder;

class ObjStorageFileWriter final : public FileWriter {
public:
    ObjStorageFileWriter(std::shared_ptr<ObjStorageClientHolder> client, std::string bucket,
                         std::string key, const FileWriterOptions* opts, bool sse_enabled = false);
    ~ObjStorageFileWriter() override;

    Status appendv(const Slice* data, size_t data_cnt) override;

    const Path& path() const override { return _obj_storage_path_opts.path; }
    size_t bytes_appended() const override { return _bytes_appended; }
    State state() const override { return _state; }

    const std::vector<ObjStorageCompletedPart>& completed_parts() const { return _completed_parts; }

    const std::string& key() const { return _obj_storage_path_opts.key; }
    const std::string& bucket() const { return _obj_storage_path_opts.bucket; }
    std::string upload_id() const { return _upload_id; }

    Status close(bool non_block = false) override;
    Status try_finish_close() override;

    // Whether the parts and the async close of this file run on the compaction pools and its
    // submitted parts are bounded by UploadBufferInflightLimiter::compaction().
    bool is_background_write() const { return _background_write; }

private:
    ThreadPool* _upload_thread_pool() const;
    ThreadPool* _close_thread_pool() const;
    Status _close_impl();
    [[nodiscard]] std::string _dump_completed_part() const;
    void _wait_until_finish(std::string_view task_name);
    Status _complete();
    Status _create_multi_upload_request();
    Status _set_upload_to_remote_less_than_buffer_size();
    void _put_object(UploadFileBuffer& buf);
    void _upload_one_part(int part_num, UploadFileBuffer& buf);
    bool _complete_part_task_callback(Status s);
    Status _build_upload_buffer();
    Status _submit_upload_buffer(const std::shared_ptr<FileBuffer>& buf);
    void _record_close_latency();

    ObjStoragePath _obj_storage_path_opts;
    std::string _upload_id;

    // Current Part Num for CompletedPart
    int _cur_part_num = 1;
    std::mutex _completed_lock;
    std::vector<ObjStorageCompletedPart> _completed_parts;

    // **Attention** call add_count() before submitting buf to async thread pool
    bthread::CountdownEvent _countdown_event {0};

    std::atomic_bool _failed = false;

    // Upload workers publish a terminal error; close has its own result after draining them.
    AtomicStatus _upload_status;
    Status _st;
    size_t _bytes_appended = 0;

    std::shared_ptr<FileBuffer> _pending_buf;

    // S3 committer will start multipart uploading all files on BE side,
    // and then complete multipart upload these files on FE side.
    // If you do not complete multi parts of a file, the file will not be visible.
    // So in this way, the atomicity of a single file can be guaranteed. But it still cannot
    // guarantee the atomicity of multiple files.
    // Because hive committers have best-effort semantics,
    // this shortens the inconsistent time window.
    bool _used_by_s3_committer;
    // FileWriterOptions::background_write && config::enable_separate_compaction_s3_upload_pool
    // at construction.
    bool _background_write;
    std::unique_ptr<AsyncCloseStatusPack> _async_close_pack;
    State _state {State::OPENED};
    std::shared_ptr<ObjStorageClientHolder> _obj_client;
    std::optional<std::chrono::steady_clock::time_point> _first_append_timestamp;
    bool _close_latency_recorded = false;
};

} // namespace io
} // namespace doris
