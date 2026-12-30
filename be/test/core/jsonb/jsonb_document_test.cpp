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

#include "util/jsonb_document.h"

#include <gtest/gtest.h>

#include <cmath>
#include <cstdint>
#include <limits>
#include <string>
#include <string_view>
#include <vector>

#include "core/types.h"
#include "util/jsonb_utils.h"
#include "util/jsonb_writer.h"

namespace doris {

class JsonbDocumentTest : public testing::Test {
protected:
    void SetUp() override {}

    void TearDown() override {}
};

static const JsonbValue* jsonb_value(JsonbWriter& writer) {
    return writer.getDocument()->getValue();
}

static std::string remove_path_member_escapes(std::string escaped) {
    Stream stream(escaped.data(), escaped.size());
    stream.set_leg_ptr(escaped.data());
    stream.clear_leg_len();
    for (size_t i = 0; i < escaped.size(); ++i) {
        stream.add_leg_len();
    }
    stream.remove_escapes();
    return {escaped.data(), stream.get_leg_len()};
}

TEST_F(JsonbDocumentTest, writer) {
    JsonbWriter writer;
    writer.writeStartObject();

    writer.writeKey("key_null", static_cast<uint8_t>(sizeof("key_null") - 1));
    writer.writeNull();

    writer.writeKey("key_true", static_cast<uint8_t>(sizeof("key_true") - 1));
    writer.writeBool(true);

    writer.writeKey("key_false", static_cast<uint8_t>(sizeof("key_false") - 1));
    writer.writeBool(false);

    writer.writeKey("key_int", static_cast<uint8_t>(sizeof("key_int") - 1));
    writer.writeInt(12345);

    writer.writeKey("key_float", static_cast<uint8_t>(sizeof("key_float") - 1));
    writer.writeFloat(123.456);

    writer.writeKey("key_string", static_cast<uint8_t>(sizeof("key_string") - 1));
    writer.writeStartString();
    writer.writeString("hello world");
    writer.writeEndString();

    writer.writeKey("key_array", static_cast<uint8_t>(sizeof("key_array") - 1));

    writer.writeStartArray();
    writer.writeInt(1);
    writer.writeStartString();
    writer.writeString("array string");
    writer.writeEndString();
    writer.writeEndArray();

    writer.writeKey("key_int128", static_cast<uint8_t>(sizeof("key_int128") - 1));

    __int128_t int128_value = __int128_t(std::numeric_limits<uint64_t>::max()) + 1;
    writer.writeInt128(int128_value);

    writer.writeKey("key_decimal32", static_cast<uint8_t>(sizeof("key_decimal32") - 1));
    Decimal32 decimal_value32(int32_t(99999999));
    writer.writeDecimal(decimal_value32, 9, 4);

    writer.writeKey("key_decimal64", static_cast<uint8_t>(sizeof("key_decimal64") - 1));
    Decimal64 decimal_value64(int64_t(999999999999999999ULL));
    writer.writeDecimal(decimal_value64, 18, 4);

    writer.writeKey("key_decimal128", static_cast<uint8_t>(sizeof("key_decimal128") - 1));
    Decimal128V3 decimal_value((__int128_t(std::numeric_limits<uint64_t>::max())));
    writer.writeDecimal(decimal_value, 30, 8);

    writer.writeKey("key_decimal256", static_cast<uint8_t>(sizeof("key_decimal256") - 1));
    wide::Int256 int256_value(wide::Int256(std::numeric_limits<__int128_t>::max()) * 2);
    Decimal256 decimal256_value(int256_value);
    writer.writeDecimal(decimal256_value, 40, 8);

    writer.writeEndObject();

    const JsonbDocument* doc = writer.getDocument();
    const auto* root = doc->getValue();
    ASSERT_TRUE(root->type == JsonbType::T_Object)
            << "invalid root type:" << static_cast<JsonbTypeUnder>(root->type);

    const auto* root_obj = root->unpack<ObjectVal>();
    ASSERT_EQ(root_obj->numElem(), 12);
    auto it = root_obj->begin();
    ASSERT_EQ(std::string_view(it->getKeyStr(), it->klen()), "key_null");
    ASSERT_TRUE(it->value()->isNull());
    ASSERT_TRUE(it->value()->get_primitive_type() == TYPE_NULL);

    ++it;
    ASSERT_EQ(std::string_view(it->getKeyStr(), it->klen()), "key_true");
    ASSERT_TRUE(it->value()->isTrue());
    ASSERT_TRUE(it->value()->get_primitive_type() == TYPE_BOOLEAN);
    ++it;
    ASSERT_EQ(std::string_view(it->getKeyStr(), it->klen()), "key_false");
    ASSERT_TRUE(it->value()->isFalse());
    ASSERT_TRUE(it->value()->get_primitive_type() == TYPE_BOOLEAN);

    ++it;
    ASSERT_EQ(std::string_view(it->getKeyStr(), it->klen()), "key_int");
    ASSERT_TRUE(it->value()->isInt());

    ASSERT_TRUE(it->value()->isInt())
            << "value type is not int, actual type: " << static_cast<int>(it->value()->type);
    ASSERT_EQ(it->value()->int_val(), 12345);

    ++it;
    ASSERT_EQ(std::string_view(it->getKeyStr(), it->klen()), "key_float");
    ASSERT_TRUE(it->value()->isFloat());
    ASSERT_TRUE(it->value()->get_primitive_type() == TYPE_FLOAT);
    const auto* jsonb_float_value = it->value()->unpack<JsonbFloatVal>();
    ASSERT_EQ(jsonb_float_value->val(), 123.456F);

    ++it;
    ASSERT_EQ(std::string_view(it->getKeyStr(), it->klen()), "key_string");
    ASSERT_TRUE(it->value()->isString());
    ASSERT_TRUE(it->value()->get_primitive_type() == TYPE_STRING);
    const auto* jsonb_string_value = it->value()->unpack<JsonbStringVal>();
    ASSERT_EQ(jsonb_string_value->length(), 11);
    ASSERT_EQ(std::string(jsonb_string_value->getBlob(), jsonb_string_value->length()),
              "hello world");

    ++it;
    ASSERT_EQ(std::string_view(it->getKeyStr(), it->klen()), "key_array");
    ASSERT_TRUE(it->value()->isArray());
    ASSERT_TRUE(it->value()->get_primitive_type() == TYPE_ARRAY);
    const auto* jsonb_array_value = it->value()->unpack<ArrayVal>();
    ASSERT_EQ(jsonb_array_value->numElem(), 2);
    auto array_it = jsonb_array_value->begin();
    ASSERT_TRUE(array_it->isInt());
    ASSERT_EQ((static_cast<const JsonbValue*>(array_it))->int_val(), 1);

    ++array_it;
    ASSERT_TRUE(array_it->isString());
    const auto* array_string_value = array_it->unpack<JsonbStringVal>();
    ASSERT_EQ(array_string_value->length(), 12);
    ASSERT_EQ(std::string(array_string_value->getBlob(), array_string_value->length()),
              "array string");

    ++it;
    ASSERT_EQ(std::string_view(it->getKeyStr(), it->klen()), "key_int128");
    ASSERT_TRUE(it->value()->isInt128());
    ASSERT_TRUE(it->value()->get_primitive_type() == TYPE_LARGEINT);
    const auto* jsonb_int128_value = it->value()->unpack<JsonbInt128Val>();
    ASSERT_EQ(jsonb_int128_value->val(), int128_value);

    ++it;
    ASSERT_EQ(std::string_view(it->getKeyStr(), it->klen()), "key_decimal32");
    ASSERT_TRUE(it->value()->isDecimal32());
    ASSERT_TRUE(it->value()->get_primitive_type() == TYPE_DECIMAL32);
    ASSERT_TRUE(it->value()->isDecimal());
    const auto* jsonb_decimal_value = it->value()->unpack<JsonbDecimal32>();
    ASSERT_EQ(int32_t(jsonb_decimal_value->val()), int32_t(99999999));
    ASSERT_EQ(jsonb_decimal_value->scale, 4);
    ASSERT_EQ(jsonb_decimal_value->precision, 9);

    ++it;
    ASSERT_EQ(std::string_view(it->getKeyStr(), it->klen()), "key_decimal64");
    ASSERT_TRUE(it->value()->isDecimal64());
    ASSERT_TRUE(it->value()->get_primitive_type() == TYPE_DECIMAL64);
    ASSERT_TRUE(it->value()->isDecimal());
    const auto* jsonb_decimal64_value = it->value()->unpack<JsonbDecimal64>();
    ASSERT_EQ(int64_t(jsonb_decimal64_value->val()), int64_t(999999999999999999ULL));
    ASSERT_EQ(jsonb_decimal64_value->scale, 4);
    ASSERT_EQ(jsonb_decimal64_value->precision, 18);

    ++it;
    ASSERT_EQ(std::string_view(it->getKeyStr(), it->klen()), "key_decimal128");
    ASSERT_TRUE(it->value()->isDecimal128());
    ASSERT_TRUE(it->value()->get_primitive_type() == TYPE_DECIMAL128I);
    ASSERT_TRUE(it->value()->isDecimal());
    const auto* jsonb_decimal128_value = it->value()->unpack<JsonbDecimal128>();
    ASSERT_EQ(__int128_t(jsonb_decimal128_value->val()),
              __int128_t(__int128_t(std::numeric_limits<uint64_t>::max())));
    ASSERT_EQ(jsonb_decimal128_value->scale, 8);
    ASSERT_EQ(jsonb_decimal128_value->precision, 30);

    ++it;
    ASSERT_EQ(std::string_view(it->getKeyStr(), it->klen()), "key_decimal256");
    ASSERT_TRUE(it->value()->isDecimal256());
    ASSERT_TRUE(it->value()->get_primitive_type() == TYPE_DECIMAL256);
    ASSERT_TRUE(it->value()->isDecimal());
    const auto* jsonb_decimal256_value = it->value()->unpack<JsonbDecimal256>();
    ASSERT_EQ(jsonb_decimal256_value->val(), int256_value);
    ASSERT_EQ(jsonb_decimal256_value->scale, 8);
    ASSERT_EQ(jsonb_decimal256_value->precision, 40);

    auto json_string = JsonbToJson::jsonb_to_json_string(writer.getOutput()->getBuffer(),
                                                         writer.getOutput()->getSize());

    std::string expected_string(
            R"({"key_null":null,"key_true":true,"key_false":false,"key_int":12345,"key_float":123.456,)"
            R"("key_string":"hello world","key_array":[1,"array string"],"key_int128":18446744073709551616,)"
            R"("key_decimal32":9999.9999,"key_decimal64":99999999999999.9999,"key_decimal128":184467440737.09551615,)"
            R"("key_decimal256":3402823669209384634633746074317.68211454})");
    ASSERT_EQ(json_string, expected_string);
}

TEST_F(JsonbDocumentTest, forobject) {
    JsonbWriter writer;
    writer.writeStartObject();

    writer.writeKey("key_null", static_cast<uint8_t>(sizeof("key_null") - 1));
    writer.writeNull();

    writer.writeKey("key_true", static_cast<uint8_t>(sizeof("key_true") - 1));
    writer.writeBool(true);

    writer.writeKey("key_false", static_cast<uint8_t>(sizeof("key_false") - 1));
    writer.writeBool(false);

    writer.writeKey("key_int", static_cast<uint8_t>(sizeof("key_int") - 1));
    writer.writeInt(12345);

    // writer array

    writer.writeKey("key_array", static_cast<uint8_t>(sizeof("key_array") - 1));
    writer.writeStartArray();
    writer.writeInt(1);
    writer.writeStartString();
    writer.writeString("array string");
    writer.writeEndString();
    writer.writeEndArray();

    writer.writeEndObject();

    const JsonbDocument* doc = writer.getDocument();
    const auto* root = doc->getValue();
    std::cout << JsonbToJson {}.to_json_string(root) << std::endl;
    EXPECT_EQ(
            JsonbToJson {}.to_json_string(root),
            R"({"key_null":null,"key_true":true,"key_false":false,"key_int":12345,"key_array":[1,"array string"]})");

    // object
    const auto* root_obj = root->unpack<ObjectVal>();
    EXPECT_EQ(root_obj->numElem(), 5);
    std::cout << "numElem: " << root_obj->numElem() << std::endl;
    for (auto it = root_obj->begin(); it != root_obj->end(); ++it) {
        std::cout << "key: " << std::string(it->getKeyStr(), it->klen()) << std::endl;
    }

    {
        std::string key = "key_null";
        {
            auto val = root_obj->search(key.data(), key.size());
            EXPECT_TRUE(val != root_obj->end());
        }
        {
            auto val = root_obj->search(key.c_str());
            EXPECT_TRUE(val != root_obj->end());
        }

        {
            auto* val = root_obj->find(key.data(), key.size());
            EXPECT_TRUE(val != nullptr);
        }
        {
            auto* val = root_obj->find(key.c_str());
            EXPECT_TRUE(val != nullptr);
        }
    }
}

TEST_F(JsonbDocumentTest, jsonb_path_member_to_string_escapes_control_characters) {
    std::string key = "a\nb\tc\rd\"e\\f";
    key.push_back('\x01');
    key.append("g");

    leg_info leg(key.data(), static_cast<unsigned int>(key.size()), 0, MEMBER_CODE);

    std::string out;
    ASSERT_TRUE(leg.to_string(&out));
    EXPECT_EQ(out, ".\"a\\nb\\tc\\rd\\\"e\\\\f\\u0001g\"");
    EXPECT_EQ(out.find('\n'), std::string::npos);
    EXPECT_EQ(out.find('\t'), std::string::npos);
    EXPECT_EQ(out.find('\r'), std::string::npos);

    const std::string expected_path = "$" + out;
    std::string parsed_path = expected_path;
    JsonbPath path;
    ASSERT_TRUE(path.seek(parsed_path.data(), parsed_path.size()));

    std::string round_trip;
    ASSERT_TRUE(path.to_string(&round_trip));
    EXPECT_EQ(round_trip, expected_path);
}

TEST_F(JsonbDocumentTest, jsonb_path_member_to_string_quotes_dotted_key) {
    std::string key = "a.b";

    leg_info leg(key.data(), static_cast<unsigned int>(key.size()), 0, MEMBER_CODE);

    std::string out;
    ASSERT_TRUE(leg.to_string(&out));
    // A literal '.' inside the key is a path separator in JsonbPath syntax, so the
    // leg must be double-quoted (".\"a.b\"") or a later JsonbPath::seek on this
    // same string will split it into two legs ("a" then "b") instead of one.
    EXPECT_EQ(out, ".\"a.b\"");

    const std::string expected_path = "$" + out;
    std::string parsed_path = expected_path;
    JsonbPath path;
    ASSERT_TRUE(path.seek(parsed_path.data(), parsed_path.size()));
    EXPECT_EQ(path.get_leg_vector_size(), 1);

    std::string round_trip;
    ASSERT_TRUE(path.to_string(&round_trip));
    EXPECT_EQ(round_trip, expected_path);
}

TEST_F(JsonbDocumentTest, jsonb_path_member_to_string_quotes_only_unparsable_keys) {
    struct Case {
        std::string key;
        std::string expected;
    };
    const std::vector<Case> cases = {
            {"a[0]", ".\"a[0]\""}, // '[' starts an array leg when unquoted
            {"*", ".\"*\""},       // a bare '*' is a wildcard when unquoted
            {"*a", ".\"*a\""},     // a leading '*' is parsed as a wildcard leg
            {"a*", ".a*"},         // '*' elsewhere is an ordinary character
            {"a-b", ".a-b"},       // no structural character, stays unquoted
            {"a]b", ".a]b"},       // ']' is not special for an unquoted member
            {"a\"b", ".a\\\"b"},   // escaped quote is readable without quoting
            {"", ".\"\""},         // an empty key is only valid when quoted
    };

    for (const auto& c : cases) {
        std::string key = c.key;
        leg_info leg(key.data(), static_cast<unsigned int>(key.size()), 0, MEMBER_CODE);

        std::string out;
        ASSERT_TRUE(leg.to_string(&out)) << c.key;
        EXPECT_EQ(out, c.expected) << c.key;

        const std::string expected_path = "$" + out;
        std::string parsed_path = expected_path;
        JsonbPath path;
        ASSERT_TRUE(path.seek(parsed_path.data(), parsed_path.size())) << c.key;
        ASSERT_EQ(path.get_leg_vector_size(), 1) << c.key;
        const auto* parsed = path.get_leg_from_leg_vector(0);
        EXPECT_EQ(std::string(parsed->leg_ptr, parsed->leg_len), c.key);

        std::string round_trip;
        ASSERT_TRUE(path.to_string(&round_trip)) << c.key;
        EXPECT_EQ(round_trip, expected_path) << c.key;
    }
}

TEST_F(JsonbDocumentTest, last_offset_must_be_nonnegative) {
    // Parsing alone reproduces the defect. No JSON document is needed.
    for (std::string text : {"$[last--1]", "$[last--2147483648]", "$[last-2147483648]"}) {
        JsonbPath path;
        EXPECT_FALSE(path.seek(text.data(), text.size())) << text;
    }
    // Preserve valid last offsets and the existing numeric-prefix path syntax.
    for (std::string text :
         {"$[last-0]", "$[last-1]", "$[-1]", "$[last-1.5]", "$[last-2147483647]"}) {
        JsonbPath path;
        EXPECT_TRUE(path.seek(text.data(), text.size())) << text;
    }
}

TEST_F(JsonbDocumentTest, jsonb_path_clean_resets_wildcards) {
    std::string wildcard = "$**.*";
    std::string member = "$.qty";
    JsonbPath path;
    ASSERT_TRUE(path.seek(wildcard.data(), wildcard.size()));
    EXPECT_EQ(path.get_leg_vector_size(), 1);
    EXPECT_TRUE(path.is_wildcard());
    EXPECT_TRUE(path.is_supper_wildcard());

    path.clean();
    EXPECT_EQ(path.get_leg_vector_size(), 0);
    EXPECT_FALSE(path.is_wildcard());
    EXPECT_FALSE(path.is_supper_wildcard());

    ASSERT_TRUE(path.seek(member.data(), member.size()));
    EXPECT_EQ(path.get_leg_vector_size(), 1);
    EXPECT_FALSE(path.is_wildcard());
    EXPECT_FALSE(path.is_supper_wildcard());
}

TEST_F(JsonbDocumentTest, jsonb_path_quoted_member_is_literal_key) {
    JsonbWriter writer;
    writer.writeStartObject();
    writer.writeKey("", 0);
    writer.writeInt(1);
    writer.writeKey("*", 1);
    writer.writeInt(2);
    writer.writeKey("other", static_cast<uint8_t>(sizeof("other") - 1));
    writer.writeInt(3);
    writer.writeEndObject();
    const auto* root = jsonb_value(writer);

    // A quoted member leg names exactly that key, including the empty key and "*".
    {
        std::string path_str = "$.\"\"";
        JsonbPath path;
        ASSERT_TRUE(path.seek(path_str.data(), path_str.size()));
        auto result = root->findValue(path);
        EXPECT_FALSE(result.is_wildcard);
        ASSERT_NE(result.value, nullptr);
        EXPECT_EQ(JsonbToJson {}.to_json_string(result.value), "1");
    }
    {
        std::string path_str = "$.\"*\"";
        JsonbPath path;
        ASSERT_TRUE(path.seek(path_str.data(), path_str.size()));
        EXPECT_FALSE(path.is_wildcard());
        auto result = root->findValue(path);
        EXPECT_FALSE(result.is_wildcard);
        ASSERT_NE(result.value, nullptr);
        EXPECT_EQ(JsonbToJson {}.to_json_string(result.value), "2");
    }
    // An unquoted '*' is still the member wildcard.
    {
        std::string path_str = "$.*";
        JsonbPath path;
        ASSERT_TRUE(path.seek(path_str.data(), path_str.size()));
        EXPECT_TRUE(path.is_wildcard());
        auto result = root->findValue(path);
        EXPECT_TRUE(result.is_wildcard);
        ASSERT_NE(result.value, nullptr);
        EXPECT_EQ(JsonbToJson {}.to_json_string(result.value), "[1,2,3]");
    }

    // An unquoted empty member leg is still invalid.
    for (std::string path_str : {"$.", "$.other.", "$..other"}) {
        JsonbPath path;
        EXPECT_FALSE(path.seek(path_str.data(), path_str.size())) << path_str;
    }
}

TEST_F(JsonbDocumentTest, jsonb_path_quote_must_start_member_leg) {
    // A double quote opens a quoted member only when it is the first character of the leg.
    // In $.aaaa"b" the quote used to move leg_ptr past itself while leg_len kept the
    // unquoted prefix's length, so the leg covered the closing quote and bytes past the end
    // of the path string; JSON_INSERT/JSON_SET then copied those bytes into the result key.
    for (std::string path_str : {"$.aaaa\"b\"", "$.aa\"b\"", "$.a\"b\""}) {
        JsonbPath path;
        EXPECT_FALSE(path.seek(path_str.data(), path_str.size())) << path_str;
    }

    // Quoted members that start the leg keep parsing, including escaped characters, and
    // every accepted leg stays inside the path string.
    struct Case {
        std::string path;
        std::string key;
    };
    const std::vector<Case> cases = {
            {R"($."a b")", "a b"},
            {R"($."a.b")", "a.b"},
            {R"($."a\nb")", std::string("a\nb")},
    };
    for (const auto& c : cases) {
        std::string path_str = c.path;
        JsonbPath path;
        ASSERT_TRUE(path.seek(path_str.data(), path_str.size())) << c.path;
        ASSERT_EQ(path.get_leg_vector_size(), 1) << c.path;
        const auto* leg = path.get_leg_from_leg_vector(0);
        EXPECT_GE(leg->leg_ptr, path_str.data()) << c.path;
        EXPECT_LE(leg->leg_ptr + leg->leg_len, path_str.data() + path_str.size()) << c.path;
        EXPECT_EQ(std::string(leg->leg_ptr, leg->leg_len), c.key) << c.path;
    }
}

TEST_F(JsonbDocumentTest, jsonb_empty_key_lookup_skips_key_ids) {
    // A key id entry is stored with klen() == 0 like an empty key, but only the
    // sMaxKeyId sentinel is the empty key name.
    JsonbWriter writer;
    writer.writeStartObject();
    writer.writeKey(static_cast<JsonbKeyValue::keyid_type>(42));
    writer.writeInt(1);
    writer.writeKey("", 0);
    writer.writeInt(2);
    writer.writeEndObject();
    const auto* root = jsonb_value(writer);
    const auto* obj = root->unpack<ObjectVal>();

    const auto* found = obj->find("", 0);
    ASSERT_NE(found, nullptr);
    EXPECT_EQ(JsonbToJson {}.to_json_string(found), "2");

    std::string path_str = "$.\"\"";
    JsonbPath path;
    ASSERT_TRUE(path.seek(path_str.data(), path_str.size()));
    auto result = root->findValue(path);
    ASSERT_NE(result.value, nullptr);
    EXPECT_EQ(JsonbToJson {}.to_json_string(result.value), "2");

    // Without an empty key, a key id entry is never returned for an empty name.
    JsonbWriter id_only_writer;
    id_only_writer.writeStartObject();
    id_only_writer.writeKey(static_cast<JsonbKeyValue::keyid_type>(42));
    id_only_writer.writeInt(1);
    id_only_writer.writeEndObject();
    EXPECT_EQ(jsonb_value(id_only_writer)->unpack<ObjectVal>()->find("", 0), nullptr);
}

TEST_F(JsonbDocumentTest, jsonb_path_wildcard_to_string_round_trip) {
    JsonbWriter writer;
    writer.writeStartObject();
    writer.writeKey("*", 1);
    writer.writeInt(1);
    writer.writeKey("other", static_cast<uint8_t>(sizeof("other") - 1));
    writer.writeInt(2);
    writer.writeEndObject();
    const auto* root = jsonb_value(writer);

    // A parsed wildcard formats back to the wildcard and a quoted "*" stays the literal key.
    struct Case {
        std::string path;
        bool is_wildcard;
        std::string value;
    };
    const std::vector<Case> cases = {
            {"$.*", true, "[1,2]"},
            {"$.\"*\"", false, "1"},
    };
    for (const auto& c : cases) {
        std::string path_str = c.path;
        JsonbPath path;
        ASSERT_TRUE(path.seek(path_str.data(), path_str.size())) << c.path;
        std::string formatted;
        ASSERT_TRUE(path.to_string(&formatted)) << c.path;
        EXPECT_EQ(formatted, c.path);

        JsonbPath reparsed;
        ASSERT_TRUE(reparsed.seek(formatted.data(), formatted.size())) << c.path;
        auto result = root->findValue(reparsed);
        EXPECT_EQ(result.is_wildcard, c.is_wildcard) << c.path;
        ASSERT_NE(result.value, nullptr) << c.path;
        EXPECT_EQ(JsonbToJson {}.to_json_string(result.value), c.value) << c.path;
    }

    for (std::string path_str : {"$[*]", "$[1]", "$.a[*].b"}) {
        JsonbPath path;
        ASSERT_TRUE(path.seek(path_str.data(), path_str.size())) << path_str;
        std::string formatted;
        ASSERT_TRUE(path.to_string(&formatted)) << path_str;
        EXPECT_EQ(formatted, path_str);
    }
}

TEST_F(JsonbDocumentTest, jsonb_object_contains_matches_key_ids_by_id) {
    JsonbWriter empty_key_writer;
    empty_key_writer.writeStartObject();
    empty_key_writer.writeKey("", 0);
    empty_key_writer.writeInt(1);
    empty_key_writer.writeEndObject();
    const auto* empty_key = jsonb_value(empty_key_writer);

    JsonbWriter id_key_writer;
    id_key_writer.writeStartObject();
    id_key_writer.writeKey(static_cast<JsonbKeyValue::keyid_type>(42));
    id_key_writer.writeInt(1);
    id_key_writer.writeEndObject();
    const auto* id_key = jsonb_value(id_key_writer);

    // Both keys are stored with klen() == 0, but key id 42 is not the empty key.
    EXPECT_FALSE(empty_key->contains(id_key));
    EXPECT_FALSE(id_key->contains(empty_key));
    EXPECT_TRUE(empty_key->contains(empty_key));
    EXPECT_TRUE(id_key->contains(id_key));
}

TEST_F(JsonbDocumentTest, jsonb_path_member_to_string_escapes_all_control_forms) {
    std::string key = "a";
    key.push_back('\b');
    key.append("b");
    key.push_back('\f');
    key.append("c");
    key.push_back('\0');
    key.push_back('\x1F');
    key.append("d");

    leg_info leg(key.data(), static_cast<unsigned int>(key.size()), 0, MEMBER_CODE);

    std::string out;
    ASSERT_TRUE(leg.to_string(&out));
    EXPECT_EQ(out, ".\"a\\bb\\fc\\u0000\\u001fd\"");
    EXPECT_EQ(out.find('\b'), std::string::npos);
    EXPECT_EQ(out.find('\f'), std::string::npos);
    EXPECT_EQ(out.find('\0'), std::string::npos);
    EXPECT_EQ(out.find('\x1F'), std::string::npos);

    const std::string expected_path = "$" + out;
    std::string parsed_path = expected_path;
    JsonbPath path;
    ASSERT_TRUE(path.seek(parsed_path.data(), parsed_path.size()));

    std::string round_trip;
    ASSERT_TRUE(path.to_string(&round_trip));
    EXPECT_EQ(round_trip, expected_path);
}

TEST_F(JsonbDocumentTest, jsonb_path_escaped_member_round_trips_with_following_legs) {
    const std::string expected_path = R"($."a\nb".c.d)";
    std::string parsed_path = expected_path;

    JsonbPath path;
    ASSERT_TRUE(path.seek(parsed_path.data(), parsed_path.size()));
    EXPECT_EQ(path.get_leg_vector_size(), 3);

    std::string round_trip;
    ASSERT_TRUE(path.to_string(&round_trip));
    EXPECT_EQ(round_trip, expected_path);
}

TEST_F(JsonbDocumentTest, jsonb_path_remove_escapes_decodes_json_sequences) {
    std::string expected = "a";
    expected.push_back('\b');
    expected.append("b");
    expected.push_back('\f');
    expected.append("c");
    expected.push_back('\n');
    expected.append("d");
    expected.push_back('\r');
    expected.append("e");
    expected.push_back('\t');
    expected.append("f\"g\\h/i");
    expected.push_back('\0');
    expected.append("j");
    expected.push_back('\x1F');
    expected.append("k");
    expected.push_back('\x1F');
    expected.append("l");

    const auto decoded =
            remove_path_member_escapes(R"(a\bb\fc\nd\re\tf\"g\\h\/i\u0000j\u001fk\u001Fl)");
    EXPECT_EQ(decoded.size(), expected.size());
    EXPECT_EQ(decoded, expected);
}

TEST_F(JsonbDocumentTest, jsonb_path_remove_escapes_keeps_invalid_unicode_escape_body) {
    EXPECT_EQ(remove_path_member_escapes(R"(\u0101)"), "u0101");
    EXPECT_EQ(remove_path_member_escapes(R"(\u00g1)"), "u00g1");
    EXPECT_EQ(remove_path_member_escapes(R"(\u00G1)"), "u00G1");
    EXPECT_EQ(remove_path_member_escapes(R"(\u001g)"), "u001g");
    EXPECT_EQ(remove_path_member_escapes(R"(\u00)"), "u00");
    EXPECT_EQ(remove_path_member_escapes(R"(\q)"), "q");
    EXPECT_EQ(remove_path_member_escapes("\\"), "");
}

TEST_F(JsonbDocumentTest, invaild_jsonb_document) {
    const JsonbDocument* doc = nullptr;
    auto st = JsonbDocument::checkAndCreateDocument(nullptr, 0, &doc);
    EXPECT_TRUE(st.ok());
    EXPECT_TRUE(doc != nullptr);
    EXPECT_TRUE(doc->getValue()->isNull());

    JsonbToJson jsonb_to_json;
    std::string json_null = jsonb_to_json.to_json_string(doc->getValue());
    EXPECT_EQ(json_null, "null");

    std::string json_string = JsonbToJson::jsonb_to_json_string(nullptr, 0);
    EXPECT_EQ(json_null, json_string);
}

TEST_F(JsonbDocumentTest, contains_numeric_equality) {
    JsonbWriter int_writer;
    ASSERT_TRUE(int_writer.writeInt(1));

    JsonbWriter double_writer;
    ASSERT_TRUE(double_writer.writeDouble(1.0));

    JsonbWriter non_integer_double_writer;
    ASSERT_TRUE(non_integer_double_writer.writeDouble(1.5));

    JsonbWriter decimal32_writer;
    ASSERT_TRUE(decimal32_writer.writeDecimal(Decimal32(int32_t(100)), 3, 2));

    JsonbWriter decimal32_scale1_writer;
    ASSERT_TRUE(decimal32_scale1_writer.writeDecimal(Decimal32(int32_t(10)), 2, 1));

    JsonbWriter decimal64_writer;
    ASSERT_TRUE(decimal64_writer.writeDecimal(Decimal64(int64_t(1000)), 4, 3));

    JsonbWriter decimal128_non_integer_writer;
    ASSERT_TRUE(decimal128_non_integer_writer.writeDecimal(Decimal128V3(int128_t(150)), 3, 2));

    JsonbWriter large_int128_writer;
    ASSERT_TRUE(large_int128_writer.writeInt128((int128_t(1) << 100) + 1));

    JsonbWriter large_decimal128_writer;
    ASSERT_TRUE(
            large_decimal128_writer.writeDecimal(Decimal128V3((int128_t(1) << 100) + 1), 31, 0));

    JsonbWriter large_double_writer;
    ASSERT_TRUE(large_double_writer.writeDouble(std::ldexp(1.0, 100)));

    EXPECT_TRUE(jsonb_value(int_writer)->contains(jsonb_value(double_writer)));
    EXPECT_TRUE(jsonb_value(double_writer)->contains(jsonb_value(int_writer)));
    EXPECT_FALSE(jsonb_value(int_writer)->contains(jsonb_value(non_integer_double_writer)));
    EXPECT_FALSE(jsonb_value(large_int128_writer)->contains(jsonb_value(large_double_writer)));
    EXPECT_FALSE(jsonb_value(large_decimal128_writer)->contains(jsonb_value(large_double_writer)));
    EXPECT_FALSE(jsonb_value(large_double_writer)->contains(jsonb_value(large_decimal128_writer)));

    EXPECT_TRUE(jsonb_value(decimal32_writer)->contains(jsonb_value(decimal32_scale1_writer)));
    EXPECT_TRUE(jsonb_value(decimal32_scale1_writer)->contains(jsonb_value(decimal32_writer)));
    EXPECT_TRUE(jsonb_value(decimal32_writer)->contains(jsonb_value(decimal64_writer)));
    EXPECT_TRUE(jsonb_value(decimal64_writer)->contains(jsonb_value(decimal32_writer)));
    EXPECT_TRUE(jsonb_value(decimal32_writer)->contains(jsonb_value(int_writer)));
    EXPECT_TRUE(jsonb_value(int_writer)->contains(jsonb_value(decimal32_writer)));
    EXPECT_TRUE(jsonb_value(decimal32_writer)->contains(jsonb_value(double_writer)));
    EXPECT_TRUE(jsonb_value(double_writer)->contains(jsonb_value(decimal32_writer)));
    EXPECT_FALSE(jsonb_value(decimal128_non_integer_writer)->contains(jsonb_value(int_writer)));
    EXPECT_FALSE(jsonb_value(int_writer)->contains(jsonb_value(decimal128_non_integer_writer)));
    EXPECT_FALSE(jsonb_value(decimal128_non_integer_writer)->contains(jsonb_value(double_writer)));
    EXPECT_FALSE(jsonb_value(double_writer)->contains(jsonb_value(decimal128_non_integer_writer)));
}

TEST_F(JsonbDocumentTest, contains_invalid_decimal_scale) {
    JsonbWriter invalid_decimal_writer;
    ASSERT_TRUE(invalid_decimal_writer.writeDecimal(
            Decimal32(int32_t(100)), 2, static_cast<uint32_t>(BeConsts::MAX_DECIMALV3_SCALE) + 1));

    JsonbWriter double_writer;
    ASSERT_TRUE(double_writer.writeDouble(1.0));

    EXPECT_THROW(jsonb_value(invalid_decimal_writer)->contains(jsonb_value(double_writer)),
                 Exception);
    EXPECT_THROW(jsonb_value(double_writer)->contains(jsonb_value(invalid_decimal_writer)),
                 Exception);
}

} // namespace doris
