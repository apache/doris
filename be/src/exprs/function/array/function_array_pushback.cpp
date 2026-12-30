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
// This file is copied from
// https://github.com/ClickHouse/ClickHouse/blob/master/src/Functions/array/arrayIndex.h
// and modified by Doris

#include "exprs/function/array/function_array_push.h"
#include "exprs/function/simple_function_factory.h"

namespace doris {

class FunctionArrayPushback : public FunctionArrayPush<FunctionArrayPushback> {
public:
    static constexpr auto name = "array_pushback";
    static constexpr bool is_front = false;
};

void register_function_array_pushback(SimpleFunctionFactory& factory) {
    factory.register_function<FunctionArrayPushback>();
    factory.register_alias("array_pushback", "array_append");
}
} // namespace doris
