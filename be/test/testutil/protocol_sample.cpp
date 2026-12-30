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

#include "testutil/protocol_sample.h"

#include <absl/strings/ascii.h>
#include <absl/strings/str_split.h>
#include <gen_cpp/Types_types.h>
#include <gtest/gtest.h>

#include <cctype>
#include <fstream>
#include <map>
#include <stdexcept>
#include <utility>

#include "agent/be_exec_version_manager.h"
#include "core/data_type/data_type_factory.hpp"

namespace doris::test {

namespace {

// Turns a type written as in SQL into the nodes that the frontend sends for it: a type first, then
// its children. Everything that can be NULL is nullable, which is what SQL declares by default.
class SqlTypeReader {
public:
    explicit SqlTypeReader(const std::string& sql_type) {
        bool in_word = false;
        for (const char c : sql_type) {
            const bool word = std::isalnum(static_cast<unsigned char>(c)) || c == '_';
            if (word && in_word) {
                _tokens.back() += c;
            } else if (c != ' ') {
                _tokens.emplace_back(1, c);
            }
            in_word = word;
        }
    }

    std::vector<TTypeNode> read() {
        const std::string name = next();
        TTypeNode node;
        std::vector<TTypeNode> children;
        const auto read_child = [&] {
            const auto child = read();
            children.insert(children.end(), child.begin(), child.end());
        };
        if (name == "ARRAY") {
            node.__set_type(TTypeNodeType::ARRAY);
            node.__set_contains_nulls({true});
            expect("<");
            read_child();
            expect(">");
        } else if (name == "MAP") {
            node.__set_type(TTypeNodeType::MAP);
            node.__set_contains_nulls({true, true});
            expect("<");
            read_child();
            expect(",");
            read_child();
            expect(">");
        } else if (name == "STRUCT") {
            node.__set_type(TTypeNodeType::STRUCT);
            std::vector<TStructField> fields;
            // Each field follows a "<" or a ",".
            while (next() != ">") {
                TStructField& field = fields.emplace_back();
                field.__set_name(next());
                field.__set_contains_null(true);
                expect(":");
                read_child();
            }
            node.__set_struct_fields(fields);
        } else if (name == "AGG_STATE") {
            node.__set_type(TTypeNodeType::AGG_STATE);
            node.__set_agg_state(read_agg_state());
        } else {
            node.__set_type(TTypeNodeType::SCALAR);
            node.__set_scalar_type(read_scalar(name));
        }
        children.insert(children.begin(), node);
        return children;
    }

private:
    // For example "<group_concat(STRING)>".
    std::shared_ptr<TAggStateSignature> read_agg_state() {
        auto signature = std::make_shared<TAggStateSignature>();
        expect("<");
        signature->__set_function_name(next());
        std::vector<TTypeDesc> arguments;
        // Each argument follows a "(" or a ",".
        while (next() != ")") {
            TTypeDesc& argument = arguments.emplace_back();
            argument.__set_types(read());
            argument.__set_is_nullable(true);
        }
        expect(">");
        signature->__set_sub_types(arguments);
        signature->__set_result_is_nullable(true);
        signature->__set_be_exec_version(BeExecVersionManager::get_newest_version());
        return signature;
    }

    // For example "DECIMALV3(9, 2)", whose name has been read already.
    TScalarType read_scalar(const std::string& name) {
        std::vector<int> parameters;
        if (_position < _tokens.size() && _tokens[_position] == "(") {
            while (next() != ")") {
                parameters.push_back(std::stoi(next()));
            }
        }
        TScalarType scalar;
        scalar.__set_type(name == "DECIMALV3" ? decimal_v3(parameters.at(0)) : primitive(name));
        switch (scalar.type) {
        case TPrimitiveType::CHAR:
        case TPrimitiveType::VARCHAR:
        case TPrimitiveType::VARBINARY:
            scalar.__set_len(parameters.at(0));
            break;
        case TPrimitiveType::DECIMALV2:
        case TPrimitiveType::DECIMAL32:
        case TPrimitiveType::DECIMAL64:
        case TPrimitiveType::DECIMAL128I:
        case TPrimitiveType::DECIMAL256:
            scalar.__set_precision(parameters.at(0));
            scalar.__set_scale(parameters.at(1));
            break;
        case TPrimitiveType::DATETIMEV2:
        case TPrimitiveType::TIMESTAMPTZ:
        case TPrimitiveType::TIMEV2:
            scalar.__set_scale(parameters.at(0));
            break;
        case TPrimitiveType::GEOGRAPHY:
            scalar.__set_spatial_algorithm("spherical");
            [[fallthrough]];
        case TPrimitiveType::GEOMETRY:
            scalar.__set_spatial_crs("OGC:CRS84");
            break;
        default:
            break;
        }
        return scalar;
    }

    static TPrimitiveType::type decimal_v3(int precision) {
        if (precision <= 9) {
            return TPrimitiveType::DECIMAL32;
        }
        if (precision <= 18) {
            return TPrimitiveType::DECIMAL64;
        }
        return precision <= 38 ? TPrimitiveType::DECIMAL128I : TPrimitiveType::DECIMAL256;
    }

    static TPrimitiveType::type primitive(const std::string& name) {
        static const std::map<std::string, TPrimitiveType::type> other_names {
                {"NULL", TPrimitiveType::NULL_TYPE},
                {"DATEV1", TPrimitiveType::DATE},
                {"DATETIMEV1", TPrimitiveType::DATETIME},
                {"TIME", TPrimitiveType::TIMEV2}};
        if (const auto it = other_names.find(name); it != other_names.end()) {
            return it->second;
        }
        for (const auto& [type, type_name] : _TPrimitiveType_VALUES_TO_NAMES) {
            if (name == type_name) {
                return static_cast<TPrimitiveType::type>(type);
            }
        }
        throw std::invalid_argument("not a type: " + name);
    }

    std::string next() { return _tokens.at(_position++); }

    void expect(const std::string& token) {
        if (const std::string actual = next(); actual != token) {
            throw std::invalid_argument("expected " + token + " instead of " + actual);
        }
    }

    std::vector<std::string> _tokens;
    size_t _position = 0;
};

} // namespace

std::vector<std::string> read_protocol_sample(const std::string& path) {
    std::ifstream input(path);
    std::vector<std::string> lines;
    for (std::string line; std::getline(input, line);) {
        if (!line.empty() && line[0] != '#') {
            lines.push_back(line);
        }
    }
    EXPECT_FALSE(lines.empty()) << path << " has no lines. Unit tests run in the source root.";
    return lines;
}

std::vector<std::vector<std::string>> read_protocol_sample_table(const std::string& path) {
    std::vector<std::vector<std::string>> rows;
    for (const std::string& line : read_protocol_sample(path)) {
        std::vector<std::string> cells = absl::StrSplit(line, " | ");
        for (std::string& cell : cells) {
            absl::StripAsciiWhitespace(&cell);
        }
        rows.push_back(std::move(cells));
    }
    return rows;
}

DataTypePtr create_column_type(const std::string& sql_type) {
    const auto nodes = SqlTypeReader(sql_type).read();
    const bool is_nullable =
            nodes[0].type != TTypeNodeType::AGG_STATE || sql_type.ends_with(" NULL");
    int index = 0;
    return DataTypeFactory::instance().create_data_type(nodes, &index, is_nullable);
}

} // namespace doris::test
