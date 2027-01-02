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

#include <curl/curl.h>
#include <curl/system.h>
#include <stdint.h>

#include <cstdio>
#include <functional>
#include <string>
#include <unordered_set>

#include "common/status.h"
#include "service/http/http_headers.h"
#include "service/http/http_method.h"

namespace doris {

struct HttpTransferMetrics {
    int64_t new_connections = 0;
    int64_t dns_time_ns = 0;
    int64_t connect_time_ns = 0;
    int64_t tls_time_ns = 0;
    int64_t first_byte_time_ns = 0;
    int64_t total_time_ns = 0;
};

// Helper class to access HTTP resource
class HttpClient {
public:
    enum class AuthTokenMode { CLUSTER, NONE };

    HttpClient();
    ~HttpClient();

    // you can call this function to execute HTTP request with retry,
    // if callback return OK, this function will end and return OK.
    // This function will return FAIL if three are more than retry_times
    // that callback return FAIL.
    static Status execute_with_retry(int retry_times, int sleep_time,
                                     const std::function<Status(HttpClient*)>& callback);

    // this function must call before other function,
    // you can call this multiple times to reuse this object
    Status init(const std::string& url, bool set_fail_on_error = true,
                AuthTokenMode auth_token_mode = AuthTokenMode::CLUSTER);

    // Initialize a request to a trusted Doris-internal endpoint. TLS modules may apply
    // internal-only client policy, such as hostname-verification exceptions, on this path.
    Status init_internal(const std::string& url, bool set_fail_on_error = true);
    // Release request-owned options and callbacks while retaining reusable connections.
    void reset();

    void set_method(HttpMethod method);

    void set_basic_auth(const std::string& user, const std::string& passwd) {
        curl_easy_setopt(_curl, CURLOPT_HTTPAUTH, CURLAUTH_BASIC);
        curl_easy_setopt(_curl, CURLOPT_USERNAME, user.c_str());
        curl_easy_setopt(_curl, CURLOPT_PASSWORD, passwd.c_str());
    }

    // Auth-Token: xxxx
    void set_auth_token(const std::string& token) {
        std::string scratch_str = HttpHeaders::AUTH_TOKEN + ": " + token;
        _header_list = curl_slist_append(_header_list, scratch_str.c_str());
        curl_easy_setopt(_curl, CURLOPT_HTTPHEADER, _header_list);
    }

    // Authorization: xxxx
    void set_authorization(const std::string& auth) {
        std::string scratch_str = std::string(HttpHeaders::AUTHORIZATION) + ": " + auth;
        _header_list = curl_slist_append(_header_list, scratch_str.c_str());
        curl_easy_setopt(_curl, CURLOPT_HTTPHEADER, _header_list);
    }

    // content_type such as "application/json"
    void set_content_type(const std::string content_type) {
        std::string scratch_str = "Content-Type: " + content_type;
        _header_list = curl_slist_append(_header_list, scratch_str.c_str());
        curl_easy_setopt(_curl, CURLOPT_HTTPHEADER, _header_list);
    }

    void set_payload(const std::string& post_body) {
        curl_easy_setopt(_curl, CURLOPT_POSTFIELDSIZE, (long)post_body.length());
        curl_easy_setopt(_curl, CURLOPT_COPYPOSTFIELDS, post_body.c_str());
    }

    // Override the trusted CA bundle after init(), which resets curl options.
    Status set_ca_cert_file(const std::string& path);

    void use_untrusted_ssl() {
        curl_easy_setopt(_curl, CURLOPT_SSL_VERIFYPEER, 0L);
        curl_easy_setopt(_curl, CURLOPT_SSL_VERIFYHOST, 0L);
    }

    void set_speed_limit();

    // key: value
    void set_header(const std::string& key, const std::string& value) {
        std::string header = key + ": " + value;
        _header_list = curl_slist_append(_header_list, header.c_str());
        curl_easy_setopt(_curl, CURLOPT_HTTPHEADER, _header_list);
    }

    std::string get_response_content_type() {
        char* ct = nullptr;
        auto code = curl_easy_getinfo(_curl, CURLINFO_CONTENT_TYPE, &ct);
        if (code == CURLE_OK && ct != nullptr) {
            return ct;
        }
        return std::string();
    }

    // Set the long gohead parameter to 1L to continue send authentication (user+password)
    // credentials when following locations, even when hostname changed.
    void set_unrestricted_auth(int gohead) {
        curl_easy_setopt(_curl, CURLOPT_UNRESTRICTED_AUTH, gohead);
    }

    void set_timeout_ms(int64_t timeout_ms) {
        curl_easy_setopt(_curl, CURLOPT_TIMEOUT_MS, timeout_ms);
    }

    // Register a callback that libcurl polls while the request is in flight: often while
    // data is flowing, and about once per second when the connection is idle. Returning
    // true aborts the transfer right away, so `execute()` fails instead of blocking until
    // CURLOPT_TIMEOUT_MS expires.
    //
    // This is for callers that must be able to give up on a request which may never be
    // answered, e.g. a background worker that is being stopped while the http service
    // serving its request is going away. Must be called after init(), which resets all
    // curl options. Passing an empty callback clears a previously registered one.
    void set_abort_callback(std::function<bool()> callback);

    // used to get content length
    // return -1 as error
    Status get_content_length(uint64_t* length) const {
        curl_off_t cl;
        auto code = curl_easy_getinfo(_curl, CURLINFO_CONTENT_LENGTH_DOWNLOAD_T, &cl);
        if (!code) {
            if (cl < 0) {
                return Status::InternalError(
                        fmt::format("failed to get content length, it should be a positive value, "
                                    "actual is : {}",
                                    cl));
            }
            *length = (uint64_t)cl;
            return Status::OK();
        }
        return Status::InternalError("failed to get content length. err code: {}", code);
    }

    // Get the value of the header CONTENT-MD5. The output is empty if no such header exists.
    Status get_content_md5(std::string* md5) const;

    // Parse the total resource size from Content-Range. A satisfiable response uses
    // "bytes <start>-<end>/<total>"; an unsatisfied response uses "bytes */<total>".
    // The expected form is selected by expect_unsatisfied. Unknown or malformed totals fail.
    Status get_content_range_total(uint64_t* total, bool expect_unsatisfied) const;

    CURLcode get_last_curl_code() const { return _last_curl_code; }

    // Metrics for the latest transfer, including failed requests. Read before reset/init.
    // DNS/first-byte/total are cumulative curl timings; connect/TLS are phase durations.
    HttpTransferMetrics get_transfer_metrics() const;

    // Read the final response header; clear value when the header is absent.
    Status get_response_header(const char* name, std::string* value) const;

    long get_http_status() const {
        long code;
        curl_easy_getinfo(_curl, CURLINFO_RESPONSE_CODE, &code);
        return code;
    }

    // execute a head method
    Status head() {
        set_method(HEAD);
        return execute();
    }

    // helper function to download a file, you can call this function to download
    // a file to local_path
    Status download(const std::string& local_path);
    Status download_multi_files(const std::string& local_dir,
                                const std::unordered_set<std::string>& expected_files);

    Status execute_post_request(const std::string& payload, std::string* response);

    Status execute_put_request(const std::string& payload, std::string* response);

    Status execute_delete_request(const std::string& payload, std::string* response);

    // execute a simple method, and its response is saved in response argument
    Status execute(std::string* response);

    // execute remote call action
    Status execute(const std::function<bool(const void* data, size_t length)>& callback = {});

    // execute remote call action with retry, like execute_with_retry but keep the http client instance
    Status execute(int retry_times, int sleep_time,
                   const std::function<Status(HttpClient*)>& callback);

    size_t on_response_data(const void* data, size_t length);

    // The file name of the variant column with the inverted index contains %
    // such as: 020000000000003f624c4c322c568271060f9b5b274a4a95_0_10133@properties%2Emessage.idx
    //  {rowset_id}_{seg_num}_{index_id}_{variant_column_name}{%2E}{extracted_column_name}.idx
    // We need to handle %, otherwise it will cause an HTTP 404 error.
    // Because the percent ("%") character serves as the indicator for percent-encoded octets,
    // it must be percent-encoded as "%25" for that octet to be used as data within a URI.
    // https://datatracker.ietf.org/doc/html/rfc3986
    Status _escape_url(const std::string& url, std::string* escaped_url);

    void set_range(size_t offset, size_t length) {
        std::string range_header = "Range: bytes=" + std::to_string(offset) + "-" +
                                   std::to_string(offset + length - 1);
        _header_list = curl_slist_append(_header_list, range_header.c_str());
        curl_easy_setopt(_curl, CURLOPT_HTTPHEADER, _header_list);
    }

private:
    Status _init(const std::string& url, bool set_fail_on_error, bool internal,
                 AuthTokenMode auth_token_mode);
    static std::string _get_ca_certificate_path(const std::string& configured_paths);
    Status _set_ca_certificate_from_config();
    const char* _to_errmsg(CURLcode code) const;
    const char* _get_url() const;

private:
    CURL* _curl = nullptr;
    CURLcode _last_curl_code = CURLE_OK;
    using HttpCallback = std::function<bool(const void* data, size_t length)>;
    const HttpCallback* _callback = nullptr;
    std::function<bool()> _abort_callback;
    char _error_buf[CURL_ERROR_SIZE];
    curl_slist* _header_list = nullptr;
    HttpMethod _method = GET;
};

} // namespace doris
