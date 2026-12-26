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

require "minitest/autorun"
require "base64"
require "ostruct"

# Minimal stubs so doris.rb can be loaded and unit-tested under standard MRI Ruby
# as well as JRuby without requiring a full Logstash/JVM runtime.
unless defined?(LogStash::Outputs::Base)
  module LogStash
    module Json
      def self.dump(obj)
        JSON.generate(obj)
      end
    end

    module Util
      class Password
        def initialize(value)
          @value = value
        end

        def value
          @value
        end

        def to_s
          "<password>"
        end
      end
    end

    module Outputs
      class Base
        def self.java_import(_class_name); end
        def self.concurrency(_mode); end
        def self.config_name(_name); end
        def self.config(_name, _opts = {}); end
      end
    end
  end
end

unless defined?(Java)
  module Java
    module Org
      module Apache
        module Http
          module Impl
            module Client
              class DefaultRedirectStrategy
              end
            end
          end
        end
      end
    end

    def self.org
      @org ||= OpenStruct.new(
        apache: OpenStruct.new(
          http: OpenStruct.new(
            impl: OpenStruct.new(
              client: OpenStruct.new(
                DefaultRedirectStrategy: Java::Org::Apache::Http::Impl::Client::DefaultRedirectStrategy
              )
            )
          )
        )
      )
    end
  end

  module Kernel
    def java
      @doris_test_java_stub ||= begin
        atomic_long_class = Class.new do
          def initialize(val = 0)
            @val = val
          end

          def get
            @val
          end

          def addAndGet(delta)
            @val += delta
          end
        end

        delay_queue_class = Class.new do
          def add(_item); end
          def take
            nil
          end
        end

        delayed_mod = Module.new
        runtime = OpenStruct.new(max_memory: 512 * 1024 * 1024)
        lang = OpenStruct.new(Runtime: OpenStruct.new(get_runtime: runtime))
        concurrent = OpenStruct.new(
          atomic: OpenStruct.new(AtomicLong: atomic_long_class),
          DelayQueue: delay_queue_class,
          Delayed: delayed_mod
        )
        OpenStruct.new(lang: lang, util: OpenStruct.new(concurrent: concurrent))
      end
    end
  end

  class String
    def to_java_bytes
      bytes
    end
  end
end

unless defined?(LogStash::Outputs::Doris)
  lib_dir = File.expand_path("../../../lib", __FILE__)
  $LOAD_PATH.unshift(lib_dir) unless $LOAD_PATH.include?(lib_dir)

  stubbed_requires = %w[
    logstash/outputs/base
    logstash/namespace
    logstash/json
    java
  ]

  original_require = Kernel.instance_method(:require)
  Kernel.module_eval do
    define_method(:require) do |path|
      return true if stubbed_requires.include?(path) || path.end_with?("logstash-output-doris_jars.rb")
      original_require.bind(self).call(path)
    end
  end

  begin
    require "logstash/outputs/doris"
  ensure
    Kernel.module_eval do
      define_method(:require, original_require)
    end
  end
end

class DorisHeaderRedactionTest < Minitest::Test
  class RecordingLogger
    attr_accessor :debug_enabled

    def initialize(debug_enabled: false)
      @entries = []
      @mutex = Mutex.new
      @debug_enabled = debug_enabled
    end

    def entries
      @mutex.synchronize { @entries.dup }
    end

    def debug?
      @debug_enabled
    end

    def info(*args)
      @mutex.synchronize { @entries << [:info, args] }
    end

    def debug(*args)
      @mutex.synchronize { @entries << [:debug, args] }
    end

    def warn(*args)
      @mutex.synchronize { @entries << [:warn, args] }
    end

    def rendered_text
      entries.map { |level, args| "#{level}: #{args.map(&:inspect).join(' ')}" }.join("\n")
    end
  end

  class FakeHttpPut
    attr_reader :url, :headers, :entity

    def initialize(url)
      @url = url
      @headers = {}
    end

    def setEntity(entity)
      @entity = entity
    end

    def addHeader(k, v)
      @headers[k] = v
    end
  end

  class FakeByteArrayEntity
    attr_reader :bytes

    def initialize(bytes)
      @bytes = bytes
    end
  end

  class FakeEntityUtils
    def self.toString(entity)
      entity.to_s
    end
  end

  class FakeHttpResponse
    def initialize(status_code: 200, body: '{"Status":"Success"}')
      @status_code = status_code
      @body = body
    end

    def getStatusLine
      OpenStruct.new(getStatusCode: @status_code)
    end

    def getEntity
      @body
    end

    def close; end
  end

  class FakeHttpClient
    attr_reader :executed_requests

    def initialize
      @executed_requests = []
    end

    def execute(request)
      @executed_requests << request
      FakeHttpResponse.new
    end
  end

  class FakeHttpClientBuilder
    def initialize(client)
      @client = client
    end

    def setRequestExecutor(_exec); self; end
    def setRedirectStrategy(_strategy); self; end
    def setRetryHandler(_handler); self; end
    def setConnectionReuseStrategy(_strategy); self; end
    def setDefaultRequestConfig(_config); self; end

    def build
      @client
    end
  end

  def setup
    @user = "doris_user"
    @raw_password = "s3cr3t_p@ss!"
    @expected_basic = "Basic " + Base64.strict_encode64("#{@user}:#{@raw_password}")
    @logger = RecordingLogger.new
    @fake_client = FakeHttpClient.new

    doris_cls = LogStash::Outputs::Doris
    set_const_if_needed(doris_cls, :HttpPut, FakeHttpPut)
    set_const_if_needed(doris_cls, :ByteArrayEntity, FakeByteArrayEntity)
    set_const_if_needed(doris_cls, :EntityUtils, FakeEntityUtils)
    set_const_if_needed(doris_cls, :HttpRequestExecutor, Class.new { def initialize(_t); end })
    set_const_if_needed(doris_cls, :DefaultHttpRequestRetryHandler, Class.new { def initialize(_c, _r); end })
    set_const_if_needed(doris_cls, :NoConnectionReuseStrategy, Module.new { const_set(:INSTANCE, Object.new) })
    set_const_if_needed(doris_cls, :RequestConfig, Class.new do
      def self.custom
        Class.new do
          def setExpectContinueEnabled(_v); self; end
          def build; Object.new; end
        end.new
      end
    end)

    fake_client = @fake_client
    doris_cls.send(:remove_const, :HttpClients) if doris_cls.const_defined?(:HttpClients, false)
    doris_cls.const_set(:HttpClients, Class.new do
      define_singleton_method(:custom) { FakeHttpClientBuilder.new(fake_client) }
    end)
  end

  def set_const_if_needed(mod, name, value)
    mod.const_set(name, value) unless mod.const_defined?(name, false)
  end

  def build_plugin(headers: nil, log_request: true, debug_enabled: false)
    @logger.debug_enabled = debug_enabled
    plugin = LogStash::Outputs::Doris.allocate
    plugin.instance_variable_set(:@logger, @logger)
    plugin.instance_variable_set(:@http_hosts, ["http://127.0.0.1:8030"])
    plugin.instance_variable_set(:@db, "test_db")
    plugin.instance_variable_set(:@table, "test_tbl")
    plugin.instance_variable_set(:@default_table, "")
    plugin.instance_variable_set(:@label_prefix, "logstash")
    plugin.instance_variable_set(:@user, @user)
    plugin.instance_variable_set(:@password, LogStash::Util::Password.new(@raw_password))
    plugin.instance_variable_set(:@headers, headers)
    plugin.instance_variable_set(:@log_request, log_request)
    plugin.instance_variable_set(:@log_progress_interval, 0)
    plugin.instance_variable_set(:@max_retry_queue_mb, 64)
    plugin.instance_variable_set(:@group_commit, false)
    plugin.instance_variable_set(:@client, @fake_client)
    plugin
  end

  def test_sanitize_headers_masks_sensitive_headers_case_insensitively
    plugin = build_plugin
    headers = {
      "format" => "json",
      "read_json_by_line" => "true",
      "max_filter_ratio" => 1.0,
      "Authorization" => @expected_basic,
      "authorization" => "Basic b3RoZXI=",
      "Proxy-Authorization" => "Basic cHJveHk=",
      "Cookie" => "session=secret",
      "Set-Cookie" => "session=secret",
      "token" => "cluster-token-123",
      "Auth-Token" => "auth-token-456",
      :AUTHORIZATION => "Basic c3lt"
    }

    sanitized = plugin.send(:sanitize_headers, headers)

    assert_equal "json", sanitized["format"]
    assert_equal "true", sanitized["read_json_by_line"]
    assert_equal 1.0, sanitized["max_filter_ratio"]
    assert_equal "***MASKED***", sanitized["Authorization"]
    assert_equal "***MASKED***", sanitized["authorization"]
    assert_equal "***MASKED***", sanitized["Proxy-Authorization"]
    assert_equal "***MASKED***", sanitized["Cookie"]
    assert_equal "***MASKED***", sanitized["Set-Cookie"]
    assert_equal "***MASKED***", sanitized["token"]
    assert_equal "***MASKED***", sanitized["Auth-Token"]
    assert_equal "***MASKED***", sanitized[:AUTHORIZATION]

    # Original hash must not be mutated
    assert_equal @expected_basic, headers["Authorization"]
    assert_equal "cluster-token-123", headers["token"]
  end

  def test_make_request_headers_does_not_mutate_config_headers
    user_headers = { "format" => "json", "read_json_by_line" => "true" }
    plugin = build_plugin(headers: user_headers)

    built = plugin.send(:make_request_headers)

    assert_equal @expected_basic, built["Authorization"]
    assert_equal "100-continue", built["Expect"]
    assert_equal "text/plain;charset=utf-8", built["Content-Type"]
    assert_equal({ "format" => "json", "read_json_by_line" => "true" }, user_headers)
    refute user_headers.key?("Authorization")
  end

  def test_register_logs_masked_authorization_header
    user_headers = { "format" => "json", "read_json_by_line" => "true" }
    plugin = build_plugin(headers: user_headers)
    plugin.define_singleton_method(:print_plugin_info) {}

    plugin.register

    header_log = @logger.entries.find { |level, args| level == :info && args[0] == "request headers: " }
    refute_nil header_log, "Expected register to log request headers"
    logged_headers = header_log[1][1]

    assert_equal "***MASKED***", logged_headers["Authorization"]
    assert_equal "json", logged_headers["format"]
    assert_equal "true", logged_headers["read_json_by_line"]
    assert_equal "100-continue", logged_headers["Expect"]
    assert_equal "text/plain;charset=utf-8", logged_headers["Content-Type"]

    all_logs = @logger.rendered_text
    refute_includes all_logs, @raw_password
    refute_includes all_logs, Base64.strict_encode64("#{@user}:#{@raw_password}")

    # Internal request headers must retain real Authorization for Stream Load
    assert_equal @expected_basic, plugin.instance_variable_get(:@request_headers)["Authorization"]
  end

  def test_make_request_logs_masked_headers_but_sends_real_authorization
    user_headers = { "format" => "json", "token" => "secret-cluster-token" }
    plugin = build_plugin(headers: user_headers, log_request: true)
    plugin.instance_variable_set(:@request_headers, plugin.send(:make_request_headers))

    http_headers = plugin.send(:create_http_headers, "test_tbl")
    table_events = LogStash::Outputs::Doris::TableEvents.new("test_tbl", http_headers)
    table_events.documents = '{"k":1}'

    plugin.send(:make_request, { "test_tbl" => table_events })

    request_log = @logger.entries.find do |level, args|
      level == :info && args[0].is_a?(String) && args[0].start_with?("doris stream load request url:")
    end
    refute_nil request_log, "Expected make_request to log request info when log_request is true"
    log_msg = request_log[1][0]

    assert_match(/"Authorization"\s*=>\s*"\*\*\*MASKED\*\*\*"/, log_msg)
    assert_match(/"token"\s*=>\s*"\*\*\*MASKED\*\*\*"/, log_msg)
    assert_match(/"format"\s*=>\s*"json"/, log_msg)
    assert_match(/"label"\s*=>\s*"logstash_test_db_test_tbl_/, log_msg)
    refute_includes log_msg, @raw_password
    refute_includes log_msg, Base64.strict_encode64("#{@user}:#{@raw_password}")
    refute_includes log_msg, "secret-cluster-token"

    assert_equal 1, @fake_client.executed_requests.size
    sent_headers = @fake_client.executed_requests[0].headers
    assert_equal @expected_basic, sent_headers["Authorization"]
    assert_equal "secret-cluster-token", sent_headers["token"]
    assert_match(/\Alogstash_test_db_test_tbl_/, sent_headers["label"])
  end

  def test_make_request_with_debug_enabled_also_masks_headers
    plugin = build_plugin(headers: { "format" => "json" }, log_request: false, debug_enabled: true)
    plugin.instance_variable_set(:@request_headers, plugin.send(:make_request_headers))

    http_headers = plugin.send(:create_http_headers, "test_tbl")
    table_events = LogStash::Outputs::Doris::TableEvents.new("test_tbl", http_headers)
    table_events.documents = '{"k":2}'

    plugin.send(:make_request, { "test_tbl" => table_events })

    all_logs = @logger.rendered_text
    assert_includes all_logs, "***MASKED***"
    refute_includes all_logs, @raw_password
    refute_includes all_logs, Base64.strict_encode64("#{@user}:#{@raw_password}")
  end
end
