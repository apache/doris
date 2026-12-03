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

#include "exprs/table_function/table_function_factory.h"

#include <gen_cpp/Types_types.h>

#include <memory>
#include <string_view>

#include "agent/be_exec_version_manager.h"
#include "common/object_pool.h"
#include "exec/common/util.hpp"
#include "exprs/table_function/python_udtf_function.h"
#include "exprs/table_function/table_function.h"
#include "exprs/table_function/udf_table_function.h"
#include "exprs/table_function/vexplode.h"
#include "exprs/table_function/vexplode_bitmap.h"
#include "exprs/table_function/vexplode_file.h"
#include "exprs/table_function/vexplode_json_object.h"
#include "exprs/table_function/vexplode_map.h"
#include "exprs/table_function/vexplode_numbers.h"
#include "exprs/table_function/vexplode_v2.h"
#include "exprs/table_function/vjson_each.h"
#include "exprs/table_function/vstack.h"

namespace doris {

template <typename TableFunctionType>
struct TableFunctionCreator {
    std::unique_ptr<TableFunction> operator()() { return TableFunctionType::create_unique(); }
};

const std::unordered_map<std::string, std::function<std::unique_ptr<TableFunction>()>>
        TableFunctionFactory::_function_map {
                {"explode_variant_array", TableFunctionCreator<VExplodeV2TableFunction>()},
                {"explode_numbers", TableFunctionCreator<VExplodeNumbersTableFunction>()},
                {"explode_bitmap", TableFunctionCreator<VExplodeBitmapTableFunction>()},
                {"explode_bitmap_v2", TableFunctionCreator<VExplodeBitmapV2TableFunction>()},
                {"explode_map", TableFunctionCreator<VExplodeMapTableFunction> {}},
                {"explode_file", TableFunctionCreator<VExplodeFileTableFunction> {}},
                {"explode_json_object", TableFunctionCreator<VExplodeJsonObjectTableFunction> {}},
                {"json_each", TableFunctionCreator<VJsonEachTableFn> {}},
                {"json_each_text", TableFunctionCreator<VJsonEachTextTableFn> {}},
                {"posexplode", TableFunctionCreator<VExplodeV2TableFunction> {}},
                {"stack", TableFunctionCreator<VStackTableFunction> {}},
                {"explode", TableFunctionCreator<VExplodeV2TableFunction> {}},
                {"explode_variant_array_old", TableFunctionCreator<VExplodeTableFunction>()},
                {"explode_old", TableFunctionCreator<VExplodeTableFunction> {}}};

const std::unordered_map<std::string, std::string> TableFunctionFactory::_function_to_replace = {
        {"explode", "explode_old"}, {"explode_variant_array", "explode_variant_array_old"}};

Status TableFunctionFactory::get_fn(const TFunction& t_fn, ObjectPool* pool, TableFunction** fn,
                                    int be_version = BeExecVersionManager::get_newest_version()) {
    bool is_outer = match_suffix(t_fn.name.function_name, COMBINATOR_SUFFIX_OUTER);
    if (t_fn.binary_type == TFunctionBinaryType::JAVA_UDF) {
        *fn = pool->add(UDFTableFunction::create_unique(t_fn).release());
        if (is_outer) {
            (*fn)->set_outer();
        }
        return Status::OK();
    } else if (t_fn.binary_type == TFunctionBinaryType::PYTHON_UDF) {
        *fn = pool->add(PythonUDTFFunction::create_unique(t_fn).release());
        if (is_outer) {
            (*fn)->set_outer();
        }
        return Status::OK();
    } else {
        const std::string& fn_name_raw = t_fn.name.function_name;
        const std::string& fn_name_real =
                is_outer ? remove_suffix(fn_name_raw, COMBINATOR_SUFFIX_OUTER) : fn_name_raw;

        std::string fn_name_real_temp = fn_name_real;
        temporary_function_update(be_version, fn_name_real_temp);

        auto fn_iterator = _function_map.find(fn_name_real_temp);
        if (fn_iterator != _function_map.end()) {
            *fn = pool->add(fn_iterator->second().release());
            if (is_outer) {
                (*fn)->set_outer();
            }

            if (fn_name_real_temp == "posexplode") {
                static_cast<VExplodeV2TableFunction*>(*fn)->set_generate_row_index(true);
            }

            return Status::OK();
        }
    }
    return Status::NotSupported("Table function {} is not support", t_fn.name.function_name);
}

} // namespace doris
