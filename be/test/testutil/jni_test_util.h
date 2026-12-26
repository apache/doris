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

#include <gtest/gtest.h>

#include <cstdlib>
#include <exception>
#include <string>
#include <thread>

#include "common/config.h"
#include "runtime/thread_context.h"
#include "testutil/test_config.h"
#include "util/jni-util.h"

namespace doris {

// Start a real JVM in an ASSERT_EXIT child: the parent retains its lazy-JVM state,
// and the child exits without running LeakSanitizer against the JVM's allocations.
class JniJvmTest : public testing::Test {
protected:
    void SetUp() override {
#if defined(MEMORY_SANITIZER) || defined(THREAD_SANITIZER)
        GTEST_SKIP() << "Uninstrumented HotSpot libjvm.so is isolated under MSan/TSan";
#elif defined(__has_feature)
#if __has_feature(memory_sanitizer) || __has_feature(thread_sanitizer)
        GTEST_SKIP() << "Uninstrumented HotSpot libjvm.so is isolated under MSan/TSan";
#endif
#endif
        GTEST_FLAG_SET(death_test_style, "threadsafe");
    }

    static void run(void (*check)(JNIEnv*)) {
        JNIEnv* env = nullptr;
        init_jvm(&env);
        if (!HasFatalFailure()) {
            check(env);
        }
        std::_Exit(HasFailure() ? 1 : 0);
    }

    template <typename Check>
    static void on_jni_thread(JNIEnv* owner_env, Check&& check) {
        JavaVM* vm = nullptr;
        ASSERT_EQ(JNI_OK, owner_env->GetJavaVM(&vm));
        // BE_TEST skips several allocator checks on context-free threads. Address tracking
        // still requires ThreadContext, so enable it to catch a tracking scratch allocator.
        const bool old_tracking = config::crash_in_memory_tracker_inaccurate;
        test::set_config(config::crash_in_memory_tracker_inaccurate, true);
        DEFER(test::set_config(config::crash_in_memory_tracker_inaccurate, old_tracking));
        std::thread callback([&]() {
            ASSERT_FALSE(pthread_context_ptr_init);
            ASSERT_EQ(nullptr, thread_context_ptr);
            JNIEnv* env = nullptr;
            ASSERT_EQ(JNI_OK, vm->AttachCurrentThread(reinterpret_cast<void**>(&env), nullptr));
            // Model a foreign JNI callback without bootstrapping Doris's Java plugin SPI.
            Jni::Env::tls_env_ = env;
            DEFER({
                Jni::Env::tls_env_ = nullptr;
                EXPECT_EQ(JNI_OK, vm->DetachCurrentThread());
            });
            try {
                check(env);
            } catch (const std::exception& e) {
                ADD_FAILURE() << "JNI callback threw a native exception: " << e.what();
            }
            EXPECT_FALSE(pthread_context_ptr_init);
            EXPECT_EQ(nullptr, thread_context_ptr);
        });
        callback.join();
    }

    static void expect_io_exception(JNIEnv* env, const std::string& expected_message) {
        ASSERT_TRUE(env->ExceptionCheck());
        jthrowable exception = env->ExceptionOccurred();
        env->ExceptionClear();
        DEFER(env->DeleteLocalRef(exception));
        Jni::LocalClass exception_class;
        auto status = Jni::Util::find_class(env, "java/io/IOException", &exception_class);
        ASSERT_TRUE(status.ok()) << status;
        EXPECT_TRUE(env->IsInstanceOf(exception, static_cast<jclass>(exception_class.get())));
        Jni::MethodId get_message;
        status =
                exception_class.get_method(env, "getMessage", "()Ljava/lang/String;", &get_message);
        ASSERT_TRUE(status.ok()) << status;
        Jni::LocalString message;
        message._obj = env->CallObjectMethod(exception, get_message._id);
        ASSERT_FALSE(env->ExceptionCheck());
        ASSERT_FALSE(message.uninitialized());
        std::string actual;
        status = message.get_string_utf8(env, &actual);
        ASSERT_TRUE(status.ok()) << status;
        EXPECT_EQ(expected_message, actual);
    }

    static void expect_string(JNIEnv* env, jobject value, const std::u16string& expected) {
        ASSERT_NE(nullptr, value);
        auto* string = static_cast<jstring>(value);
        ASSERT_EQ(expected.size(), env->GetStringLength(string));
        ASSERT_FALSE(env->ExceptionCheck());
        std::u16string actual(expected.size(), u'\0');
        env->GetStringRegion(string, 0, static_cast<jsize>(actual.size()),
                             reinterpret_cast<jchar*>(actual.data()));
        ASSERT_FALSE(env->ExceptionCheck());
        EXPECT_EQ(expected, actual);
    }

    static void init_jvm(JNIEnv** env) {
        JavaVMOption options[] = {{const_cast<char*>("-Xms16m"), nullptr},
                                  {const_cast<char*>("-Xmx64m"), nullptr},
                                  {const_cast<char*>("-Xcheck:jni"), nullptr}};
        JavaVMInitArgs args {};
        args.version = JNI_VERSION_1_8;
        args.nOptions = sizeof(options) / sizeof(options[0]);
        args.options = options;
        JavaVM* vm = nullptr;
        ASSERT_EQ(JNI_OK, JNI_CreateJavaVM(&vm, reinterpret_cast<void**>(env), &args));
        // Only java.lang/java.util are needed. Prime the RAII wrappers without requiring
        // a deployed Doris plugin SPI, and initialize the real HashMap method IDs.
        Jni::Env::tls_env_ = *env;
        auto status = Jni::Util::_init_collect_class();
        ASSERT_TRUE(status.ok()) << status;
    }
};

} // namespace doris
