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

#include <ipnsort.h>
#include <pdqsort.h>

#include <concepts>
#include <functional>
#include <iterator>
#include <memory>

namespace doris {

template <typename RandomIt, typename Compare>
inline void sort(RandomIt first, RandomIt last, Compare compare) {
    if constexpr (std::contiguous_iterator<RandomIt>) {
        ::ipnsort::sort(std::to_address(first), std::to_address(last), compare);
    } else {
        ::pdqsort(first, last, compare);
    }
}

template <typename RandomIt>
inline void sort(RandomIt first, RandomIt last) {
    using value_type = typename std::iterator_traits<RandomIt>::value_type;
    doris::sort(first, last, std::less<value_type>());
}

} // namespace doris
