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

#include <parallel_hashmap/btree.h>
#include <parallel_hashmap/phmap.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstdarg>
#include <cstdint>
#include <cstdio>
#include <initializer_list>
#include <iterator>
#include <limits>
#include <map>
#include <memory>
#include <new>
#include <numeric>
#include <queue>
#include <roaring/roaring.hh>
#include <set>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "common/config.h"
#include "common/exception.h"
#include "common/logging.h"
#include "core/pod_array.h"
#include "core/pod_array_fwd.h"
#include "util/coding.h"
namespace doris {

// serialized bitmap := TypeCode(1), Payload
// The format of payload depends on value of TypeCode which is defined below
struct BitmapTypeCode {
    enum type {
        // An empty bitmap. Payload is 0 byte.
        // added in 0.11
        EMPTY = 0,
        // A bitmap containing only one element that is in [0, UINT32_MAX]
        // Payload := UInt32LittleEndian(4 byte)
        // added in 0.11
        SINGLE32 = 1,
        // A bitmap whose maximum element is in [0, UINT32_MAX]
        // Payload := the standard RoaringBitmap format described by
        // https://github.com/RoaringBitmap/RoaringFormatSpec/
        // added in 0.11
        BITMAP32 = 2,
        // A bitmap containing only one element that is in (UINT32_MAX, UINT64_MAX]
        // Payload := UInt64LittleEndian(8 byte)
        // added in 0.12
        SINGLE64 = 3,
        // A bitmap whose maximum element is in (UINT32_MAX, UINT64_MAX].
        //
        // To support 64-bits elements, all elements with the same high 32 bits are stored in a
        // RoaringBitmap containing only the lower 32 bits. Thus we could use
        // map<uint32_t, RoaringBitmap> to represent bitmap of 64-bits ints.
        //
        // Since there is no standard format for 64-bits RoaringBitmap, we define our own as below
        // Payload := NumRoaring(vint64), { MapKey, MapValue }^NumRoaring
        // - MapKey := the shared high 32 bits in UInt32LittleEndian(4 byte)
        // - MapValue := the standard RoaringBitmap format
        //
        // added in 0.12
        BITMAP64 = 4,
        SET = 5, // V1
        SET_V2 = 10,
        BITMAP32_V2 = 12,
        BITMAP64_V2 = 13,
        TYPE_MAX
    };
    Status static inline validate(int bitmap_type) {
        if (UNLIKELY(bitmap_type < type::EMPTY || bitmap_type >= type::TYPE_MAX)) {
            std::string err_msg =
                    fmt::format("BitmapTypeCode invalid, should between: {} and {} actrual is {}",
                                BitmapTypeCode::EMPTY, BitmapTypeCode::BITMAP64, bitmap_type);
            LOG(ERROR) << err_msg;
            return Status::Corruption(err_msg);
        }
        return Status::OK();
    }
};

namespace detail {

class Roaring64MapSetBitForwardIterator;

// Forked from https://github.com/RoaringBitmap/CRoaring/blob/v4.7.2/cpp/roaring/roaring64map.hh
// What we change includes
// - a custom serialization format is used inside read()/write()/getSizeInBytes()
// - added clear() and is32BitsEnough()
class Roaring64Map {
public:
    using RoaringMap = std::map<uint32_t, roaring::Roaring>;

    /**
     * Create an empty bitmap
     */
    Roaring64Map() = default;

    /**
     * Construct a bitmap from a list of 32-bit integer values.
     */
    Roaring64Map(size_t n, const uint32_t* data) { addMany(n, data); }

    /**
     * Construct a bitmap from a list of 64-bit integer values.
     */
    Roaring64Map(size_t n, const uint64_t* data) { addMany(n, data); }

    /**
     * Construct a 64-bit map from a 32-bit one
     */
    explicit Roaring64Map(const roaring::Roaring& r) { emplaceOrInsert(0, r); }

    Roaring64Map(const Roaring64Map& r) = default;

    Roaring64Map(Roaring64Map&& r) = default;

    /**
     * Assignment operator.
     */
    Roaring64Map& operator=(const Roaring64Map& r) {
        roarings = r.roarings;
        return *this;
    }

    /**
     * Add value x
     *
     */
    void add(uint32_t x) { lookupOrCreateInner(0).add(x); }

    void add(uint64_t x) { lookupOrCreateInner(highBytes(x)).add(lowBytes(x)); }

    template <typename T,
              typename = std::enable_if_t<std::is_integral_v<T> &&
                                          !std::is_same_v<std::remove_cv_t<T>, uint64_t>>>
    void addMany(size_t n_args, const T* vals) {
        if constexpr (sizeof(T) == sizeof(uint32_t)) {
            lookupOrCreateInner(0).addMany(n_args, reinterpret_cast<const uint32_t*>(vals));
        } else if constexpr (sizeof(T) < sizeof(uint32_t)) {
            std::vector<uint32_t> values(n_args);
            for (size_t i = 0; i != n_args; ++i) {
                values[i] = static_cast<uint32_t>(vals[i]);
            }
            lookupOrCreateInner(0).addMany(n_args, values.data());
        } else {
            addMany64(n_args, vals);
        }
    }

    void addMany(size_t n_args, const uint64_t* vals) { addMany64(n_args, vals); }

    template <typename T>
    void addMany64(size_t n_args, const T* vals) {
        // Potentially reduce outer map lookups by optimistically
        // assuming that adjacent values will belong to the same inner bitmap.
        roaring::Roaring* last_inner_bitmap = nullptr;
        uint32_t last_value_high = 0;
        roaring::BulkContext last_bulk_context;
        for (size_t lcv = 0; lcv < n_args; lcv++) {
            auto value = static_cast<uint64_t>(vals[lcv]);
            auto value_high = highBytes(value);
            auto value_low = lowBytes(value);
            if (last_inner_bitmap == nullptr || value_high != last_value_high) {
                last_inner_bitmap = &lookupOrCreateInner(value_high);
                last_value_high = value_high;
                last_bulk_context = roaring::BulkContext {};
            }
            last_inner_bitmap->addBulk(last_bulk_context, value_low);
        }
    }

    /**
     * Remove value x
     *
     */
    void remove(uint32_t x) { roarings[0].remove(x); }
    void remove(uint64_t x) {
        auto roaring_iter = roarings.find(highBytes(x));
        if (roaring_iter != roarings.cend()) {
            roaring_iter->second.remove(lowBytes(x));
        }
    }
    /**
     * Return the largest value (if not empty)
     */
    uint64_t maximum() const {
        for (auto roaring_iter = roarings.crbegin(); roaring_iter != roarings.crend();
             ++roaring_iter) {
            if (!roaring_iter->second.isEmpty()) {
                return uniteBytes(roaring_iter->first, roaring_iter->second.maximum());
            }
        }
        // we put std::numeric_limits<>::max/min in parentheses
        // to avoid a clash with the Windows.h header under Windows
        return (std::numeric_limits<uint64_t>::min)();
    }

    /**
     * Return the smallest value (if not empty)
     */
    uint64_t minimum() const {
        for (auto roaring_iter = roarings.cbegin(); roaring_iter != roarings.cend();
             ++roaring_iter) {
            if (!roaring_iter->second.isEmpty()) {
                return uniteBytes(roaring_iter->first, roaring_iter->second.minimum());
            }
        }
        // we put std::numeric_limits<>::max/min in parentheses
        // to avoid a clash with the Windows.h header under Windows
        return (std::numeric_limits<uint64_t>::max)();
    }

    /**
     * Check if value x is present
     */
    bool contains(uint32_t x) const {
        auto iter = roarings.find(0);
        if (iter == roarings.end()) {
            return false;
        }
        return iter->second.contains(x);
    }
    bool contains(uint64_t x) const {
        auto iter = roarings.find(highBytes(x));
        if (iter == roarings.end()) {
            return false;
        }
        return iter->second.contains(lowBytes(x));
    }

    /**
     * Compute the intersection of the current bitmap and the provided bitmap,
     * writing the result in the current bitmap. The provided bitmap is not
     * modified.
     *
     * Performance hint: if you are computing the intersection between several
     * bitmaps, two-by-two, it is best to start with the smallest bitmap.
     */
    Roaring64Map& operator&=(const Roaring64Map& other) {
        if (this == &other) {
            // ANDing *this with itself is a no-op.
            return *this;
        }

        // Logic table summarizing what to do when a given outer key is
        // present vs. absent from self and other.
        //
        // self     other    (self & other)  work to do
        // --------------------------------------------
        // absent   absent   empty           None
        // absent   present  empty           None
        // present  absent   empty           Erase self
        // present  present  empty or not    Intersect self with other, but
        //                                   erase self if result is empty.
        //
        // Because there is only work to do when a key is present in 'self', the
        // main for loop iterates over entries in 'self'.

        decltype(roarings.begin()) self_next;
        for (auto self_iter = roarings.begin(); self_iter != roarings.end();
             self_iter = self_next) {
            // Do the 'next' operation now, so we don't have to worry about
            // invalidation of self_iter down below with the 'erase' operation.
            self_next = std::next(self_iter);

            auto self_key = self_iter->first;
            auto& self_bitmap = self_iter->second;

            auto other_iter = other.roarings.find(self_key);
            if (other_iter == other.roarings.end()) {
                // 'other' doesn't have self_key. In the logic table above,
                // this reflects the case (self.present & other.absent).
                // So, erase self.
                roarings.erase(self_iter);
                continue;
            }

            // Both sides have self_key. In the logic table above, this reflects
            // the case (self.present & other.present). So, intersect self with
            // other.
            const auto& other_bitmap = other_iter->second;
            self_bitmap &= other_bitmap;
            if (self_bitmap.isEmpty()) {
                // ...but if intersection is empty, remove it altogether.
                roarings.erase(self_iter);
            }
        }
        return *this;
    }

    /**
     * Compute the difference between the current bitmap and the provided
     * bitmap, writing the result in the current bitmap. The provided bitmap
     * is not modified.
     */
    Roaring64Map& operator-=(const Roaring64Map& other) {
        if (this == &other) {
            // Subtracting *this from itself results in the empty map.
            roarings.clear();
            return *this;
        }

        // Logic table summarizing what to do when a given outer key is
        // present vs. absent from self and other.
        //
        // self     other    (self - other)  work to do
        // --------------------------------------------
        // absent   absent   empty           None
        // absent   present  empty           None
        // present  absent   unchanged       None
        // present  present  empty or not    Subtract other from self, but
        //                                   erase self if result is empty
        //
        // Because there is only work to do when a key is present in both 'self'
        // and 'other', the main while loop ping-pongs back and forth until it
        // finds the next key that is the same on both sides.

        auto self_iter = roarings.begin();
        auto other_iter = other.roarings.cbegin();

        while (self_iter != roarings.end() && other_iter != other.roarings.cend()) {
            auto self_key = self_iter->first;
            auto other_key = other_iter->first;
            if (self_key < other_key) {
                // Because self_key is < other_key, advance self_iter to the
                // first point where self_key >= other_key (or end).
                self_iter = roarings.lower_bound(other_key);
                continue;
            }

            if (self_key > other_key) {
                // Because self_key is > other_key, advance other_iter to the
                // first point where other_key >= self_key (or end).
                other_iter = other.roarings.lower_bound(self_key);
                continue;
            }

            // Both sides have self_key. In the logic table above, this reflects
            // the case (self.present & other.present). So subtract other from
            // self.
            auto& self_bitmap = self_iter->second;
            const auto& other_bitmap = other_iter->second;
            self_bitmap -= other_bitmap;

            if (self_bitmap.isEmpty()) {
                // ...but if subtraction is empty, remove it altogether.
                self_iter = roarings.erase(self_iter);
            } else {
                ++self_iter;
            }
            ++other_iter;
        }
        return *this;
    }

    /**
     * Compute the union of the current bitmap and the provided bitmap,
     * writing the result in the current bitmap. The provided bitmap is not
     * modified.
     *
     * See also the fastunion function to aggregate many bitmaps more quickly.
     */
    Roaring64Map& operator|=(const Roaring64Map& other) {
        if (this == &other) {
            // ORing *this with itself is a no-op.
            return *this;
        }

        // Logic table summarizing what to do when a given outer key is
        // present vs. absent from self and other.
        //
        // self     other    (self | other)  work to do
        // --------------------------------------------
        // absent   absent   empty           None
        // absent   present  not empty       Copy other to self and set flags
        // present  absent   unchanged       None
        // present  present  not empty       self |= other
        //
        // Because there is only work to do when a key is present in 'other',
        // the main for loop iterates over entries in 'other'.

        for (const auto& other_entry : other.roarings) {
            const auto& other_bitmap = other_entry.second;

            // Try to insert other_bitmap into self at other_key. We take
            // advantage of the fact that std::map::insert will not overwrite an
            // existing entry.
            auto insert_result = roarings.insert(other_entry);
            auto self_iter = insert_result.first;
            auto insert_happened = insert_result.second;
            auto& self_bitmap = self_iter->second;

            if (insert_happened) {
                // Key was not present in self, so insert was performed above.
                // In the logic table above, this reflects the case
                // (self.absent | other.present). Because the copy has already
                // happened, thanks to the 'insert' operation above, we just
                // need to set the copyOnWrite flag.
                self_bitmap.setCopyOnWrite(copyOnWrite);
                continue;
            }

            // Both sides have self_key, and the insert was not performed. In
            // the logic table above, this reflects the case
            // (self.present & other.present). So OR other into self.
            self_bitmap |= other_bitmap;
        }
        return *this;
    }

    /**
     * Compute the XOR of the current bitmap and the provided bitmap, writing
     * the result in the current bitmap. The provided bitmap is not modified.
     */
    Roaring64Map& operator^=(const Roaring64Map& other) {
        if (this == &other) {
            // XORing *this with itself results in the empty map.
            roarings.clear();
            return *this;
        }

        // Logic table summarizing what to do when a given outer key is
        // present vs. absent from self and other.
        //
        // self     other    (self ^ other)  work to do
        // --------------------------------------------
        // absent   absent   empty           None
        // absent   present  non-empty       Copy other to self and set flags
        // present  absent   unchanged       None
        // present  present  empty or not    XOR other into self, but erase self
        //                                   if result is empty.
        //
        // Because there is only work to do when a key is present in 'other',
        // the main for loop iterates over entries in 'other'.

        for (const auto& other_entry : other.roarings) {
            const auto& other_bitmap = other_entry.second;

            // Try to insert other_bitmap into self at other_key. We take
            // advantage of the fact that std::map::insert will not overwrite an
            // existing entry.
            auto insert_result = roarings.insert(other_entry);
            auto self_iter = insert_result.first;
            auto insert_happened = insert_result.second;
            auto& self_bitmap = self_iter->second;

            if (insert_happened) {
                // Key was not present in self, so insert was performed above.
                // In the logic table above, this reflects the case
                // (self.absent ^ other.present). Because the copy has already
                // happened, thanks to the 'insert' operation above, we just
                // need to set the copyOnWrite flag.
                self_bitmap.setCopyOnWrite(copyOnWrite);
                continue;
            }

            // Both sides have self_key, and the insert was not performed. In
            // the logic table above, this reflects the case
            // (self.present ^ other.present). So XOR other into self.
            self_bitmap ^= other_bitmap;

            if (self_bitmap.isEmpty()) {
                // ...but if intersection is empty, remove it altogether.
                roarings.erase(self_iter);
            }
        }
        return *this;
    }

    /**
     * Exchange the content of this bitmap with another.
     */
    void swap(Roaring64Map& r) { roarings.swap(r.roarings); }

    /**
     * Get the cardinality of the bitmap (number of elements).
     * Throws std::length_error in the special case where the bitmap is full
     * (cardinality() == 2^64). Check isFull() before calling to avoid
     * exception.
     */
    uint64_t cardinality() const {
        if (isFull()) {
            throw doris::Exception(doris::ErrorCode::INTERNAL_ERROR,
                                   "bitmap is full, cardinality is 2^64, "
                                   "unable to represent in a 64-bit integer");
        }
        return std::accumulate(roarings.cbegin(), roarings.cend(), (uint64_t)0,
                               [](uint64_t previous,
                                  const std::pair<const uint32_t, roaring::Roaring>& map_entry) {
                                   return previous + map_entry.second.cardinality();
                               });
    }
    /**
     * Computes the size of the intersection between two bitmaps.
     *
     */
    uint64_t andCardinality(const Roaring64Map& r) const {
        uint64_t card = 0;
        for (const auto& map_entry : roarings) {
            if (r.roarings.count(map_entry.first) == 1) {
                card += map_entry.second.and_cardinality(r.roarings.at(map_entry.first));
            }
        }
        return card;
    }

    bool intersect(const Roaring64Map& r) const {
        const auto& smaller = roarings.size() <= r.roarings.size() ? roarings : r.roarings;
        const auto& larger = roarings.size() <= r.roarings.size() ? r.roarings : roarings;
        for (const auto& map_entry : smaller) {
            auto it = larger.find(map_entry.first);
            if (it != larger.cend() && map_entry.second.intersect(it->second)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Computes the size of the union between two bitmaps.
     *
     */
    uint64_t orCardinality(const Roaring64Map& r) const {
        uint64_t card = 0;
        for (const auto& map_entry : roarings) {
            if (r.roarings.count(map_entry.first) == 0) {
                card += map_entry.second.cardinality();
            }
        }
        for (const auto& map_entry : r.roarings) {
            if (roarings.count(map_entry.first) == 0) {
                card += map_entry.second.cardinality();
            } else {
                card += roarings.at(map_entry.first).or_cardinality(map_entry.second);
            }
        }
        return card;
    }

    /**
     * Computes the size of the difference (andnot) between two bitmaps.
     * r1.cardinality - (r1 & r2).cardinality
     */
    uint64_t andnotCardinality(const Roaring64Map& r) const {
        uint64_t card = 0;
        for (const auto& map_entry : roarings) {
            card += map_entry.second.cardinality();
            if (r.roarings.count(map_entry.first) == 1) {
                card -= r.roarings.at(map_entry.first).and_cardinality(map_entry.second);
            }
        }
        return card;
    }

    /**
     * Computes the size of the symmetric difference (andnot) between two
     * bitmaps.
     * r1.cardinality + r2.cardinality - 2 * (r1 & r2).cardinality
     */
    uint64_t xorCardinality(const Roaring64Map& r) const {
        uint64_t card = 0;
        for (const auto& map_entry : roarings) {
            card += map_entry.second.cardinality();
        }
        for (const auto& map_entry : r.roarings) {
            card += map_entry.second.cardinality();
            if (roarings.count(map_entry.first) == 1) {
                card -= 2 * roarings.at(map_entry.first).and_cardinality(map_entry.second);
            }
        }
        return card;
    }

    bool isSubset(const Roaring64Map& r) const {
        for (const auto& map_entry : roarings) {
            if (map_entry.second.isEmpty()) {
                continue;
            }
            auto roaring_iter = r.roarings.find(map_entry.first);
            if (roaring_iter == r.roarings.cend())
                return false;
            else if (!map_entry.second.isSubset(roaring_iter->second))
                return false;
        }
        return true;
    }

    /**
    * Returns true if the bitmap is empty (cardinality is zero).
    */
    bool isEmpty() const {
        return std::all_of(roarings.cbegin(), roarings.cend(),
                           [](const std::pair<const uint32_t, roaring::Roaring>& map_entry) {
                               return map_entry.second.isEmpty();
                           });
    }

    /**
    * Returns true if the bitmap is full (cardinality is max uint64_t + 1).
    */
    bool isFull() const {
        // only bother to check if map is fully saturated
        //
        // we put std::numeric_limits<>::max/min in parenthesis
        // to avoid a clash with the Windows.h header under Windows
        return roarings.size() == ((uint64_t)(std::numeric_limits<uint32_t>::max)()) + 1
                       ? std::all_of(roarings.cbegin(), roarings.cend(),
                                     [](const std::pair<const uint32_t, roaring::Roaring>&
                                                roaring_map_entry) {
                                         // roarings within map are saturated if cardinality
                                         // is uint32_t max + 1
                                         return roaring_map_entry.second.cardinality() ==
                                                ((uint64_t)(std::numeric_limits<uint32_t>::max)()) +
                                                        1;
                                     })
                       : false;
    }

    /**
     * Convert the bitmap to a sorted array. Write the output to "ans", the
     * caller is responsible to ensure that there is enough memory allocated
     * (e.g., ans = new uint64_t[mybitmap.cardinality()];)
     */
    void toUint64Array(uint64_t* ans) const {
        // Annoyingly, VS 2017 marks std::accumulate() as [[nodiscard]]
        (void)std::accumulate(roarings.cbegin(), roarings.cend(), ans,
                              [](uint64_t* previous,
                                 const std::pair<const uint32_t, roaring::Roaring>& map_entry) {
                                  for (uint32_t low_bits : map_entry.second)
                                      *previous++ = uniteBytes(map_entry.first, low_bits);
                                  return previous;
                              });
    }

    /**
     * Return true if the two bitmaps contain the same elements.
     */
    bool operator==(const Roaring64Map& r) const {
        // we cannot use operator == on the map because either side may contain
        // empty Roaring Bitmaps
        auto lhs_iter = roarings.cbegin();
        auto lhs_cend = roarings.cend();
        auto rhs_iter = r.roarings.cbegin();
        auto rhs_cend = r.roarings.cend();
        while (lhs_iter != lhs_cend && rhs_iter != rhs_cend) {
            auto lhs_key = lhs_iter->first, rhs_key = rhs_iter->first;
            const auto &lhs_map = lhs_iter->second, &rhs_map = rhs_iter->second;
            if (lhs_map.isEmpty()) {
                ++lhs_iter;
                continue;
            }
            if (rhs_map.isEmpty()) {
                ++rhs_iter;
                continue;
            }
            if (!(lhs_key == rhs_key)) {
                return false;
            }
            if (!(lhs_map == rhs_map)) {
                return false;
            }
            ++lhs_iter;
            ++rhs_iter;
        }
        while (lhs_iter != lhs_cend) {
            if (!lhs_iter->second.isEmpty()) {
                return false;
            }
            ++lhs_iter;
        }
        while (rhs_iter != rhs_cend) {
            if (!rhs_iter->second.isEmpty()) {
                return false;
            }
            ++rhs_iter;
        }
        return true;
    }

    /** convert array and bitmap containers to run containers when it is more
     * efficient;
     * also convert from run containers when more space efficient.  Returns
     * true if the result has at least one run container.
     * Additional savings might be possible by calling shrinkToFit().
     */
    bool runOptimize() {
        return std::accumulate(
                roarings.begin(), roarings.end(), true,
                [](bool previous, std::pair<const uint32_t, roaring::Roaring>& map_entry) {
                    return map_entry.second.runOptimize() && previous;
                });
    }

    /**
     * If needed, reallocate memory to shrink the memory usage.
     * Returns the number of bytes saved.
     */
    size_t shrinkToFit() {
        size_t savedBytes = 0;
        auto iter = roarings.begin();
        while (iter != roarings.cend()) {
            if (iter->second.isEmpty()) {
                // empty Roarings are 84 bytes
                savedBytes += 88;
                roarings.erase(iter++);
            } else {
                savedBytes += iter->second.shrinkToFit();
                iter++;
            }
        }
        return savedBytes;
    }

    /**
     * Iterate over the bitmap elements in order(start from the smallest one)
     * and call iterator once for every element until the iterator function
     * returns false. To iterate over all values, the iterator function should
     * always return true.
     *
     * The roaring_iterator64 parameter is a pointer to a function that
     * returns bool (true means that the iteration should continue while false
     * means that it should stop), and takes (uint64_t element, void* ptr) as
     * inputs.
     */
    void iterate(roaring::api::roaring_iterator64 iterator, void* ptr) const {
        for (const auto& map_entry : roarings) {
            bool should_continue = roaring_iterate64(&map_entry.second.roaring, iterator,
                                                     uint64_t(map_entry.first) << 32, ptr);
            if (!should_continue) {
                break;
            }
        }
    }

    /**
     * write a bitmap to a char buffer.
     * Returns how many bytes were written which should be getSizeInBytes().
     */
    size_t write(char* buf, int serialize_version) const {
        bool is_v1 = serialize_version == 1;
        BitmapTypeCode::type type_bitmap32 =
                is_v1 ? BitmapTypeCode::type::BITMAP32 : BitmapTypeCode::type::BITMAP32_V2;
        BitmapTypeCode::type type_bitmap64 =
                is_v1 ? BitmapTypeCode::type::BITMAP64 : BitmapTypeCode::type::BITMAP64_V2;

        if (is32BitsEnough()) {
            *(buf++) = type_bitmap32;
            auto it = roarings.find(0);
            if (it == roarings.end()) { // empty bitmap
                roaring::Roaring r;
                return r.write(buf, is_v1) + 1;
            }
            return it->second.write(buf, is_v1) + 1;
        }

        const char* orig = buf;
        // put type code
        *(buf++) = type_bitmap64;
        // push map size
        buf = (char*)encode_varint64((uint8_t*)buf, roarings.size());
        std::for_each(roarings.cbegin(), roarings.cend(),
                      [&buf, is_v1](const std::pair<const uint32_t, roaring::Roaring>& map_entry) {
                          // push map key
                          encode_fixed32_le((uint8_t*)buf, map_entry.first);
                          buf += sizeof(uint32_t);
                          // push map value Roaring
                          buf += map_entry.second.write(buf, is_v1);
                      });
        return buf - orig;
    }

    /**
     * read a bitmap from a serialized version.
     *
     * This function is unsafe in the sense that if you provide bad data,
     * many bytes could be read, possibly causing a buffer overflow, unless
     * `max_bytes` is set to the size of `buf`. When `strict` is true, a payload
     * that does not fit, or whose keys or containers are inconsistent, throws
     * std::runtime_error instead of returning a bitmap. A repeated 64-bit map key is
     * rejected; distinct keys are accepted in any order. A failure to allocate a
     * well-formed payload, including the copy into the map, throws
     * Exception(MEM_ALLOC_FAILED). A roaring64 map-size varint that does not
     * terminate throws std::runtime_error when `strict` is true, and
     * Exception(INTERNAL_ERROR) otherwise. The stored-column reader must not use
     * std::runtime_error for that case: BitmapValue::_deserialize turns it into a
     * false return, and column decode ignores the bool.
     *
     * Overloads:
     * - read(buf[, bytes_read]): unbounded, strict=false (stored-column path).
     * - read(buf, bytes_read, max_bytes): strict iff max_bytes != SIZE_MAX, so a
     *   finite bound cannot silently skip validation.
     * - read(buf, bytes_read, max_bytes, strict): explicit. BitmapValue::deserialize
     *   (src, size) always passes strict=true even when size == SIZE_MAX, so a
     *   mistaken length cannot fall back to the unbounded reader.
     */
    static Roaring64Map read(const char* buf, size_t* bytes_read, size_t max_bytes, bool strict) {
        Roaring64Map result;
        const char* start = buf;
        if (buf == nullptr || max_bytes == 0) [[unlikely]] {
            throw std::runtime_error("empty roaring bitmap buffer");
        }

        bool is_v1 = BitmapTypeCode::BITMAP32 == *buf || BitmapTypeCode::BITMAP64 == *buf;
        bool is_bitmap32 = BitmapTypeCode::BITMAP32 == *buf || BitmapTypeCode::BITMAP32_V2 == *buf;
        bool is_bitmap64 = BitmapTypeCode::BITMAP64 == *buf || BitmapTypeCode::BITMAP64_V2 == *buf;
        if (is_bitmap32) {
            size_t roaring_bytes = 0;
            roaring::Roaring read =
                    read_roaring(buf + 1, is_v1, &roaring_bytes, max_bytes - 1, strict);
            if (bytes_read != nullptr) {
                *bytes_read = 1 + roaring_bytes;
            }
            insert_loaded(result, 0, std::move(read), strict);
            return result;
        }

        if (!is_bitmap64) [[unlikely]] {
            throw std::runtime_error("invalid roaring bitmap type code");
        }
        buf++;
        auto remaining = [&]() { return max_bytes - static_cast<size_t>(buf - start); };

        // get map size (varint64 took 1~10 bytes)
        uint64_t map_size;
        const char* varint_start = buf;
        buf = reinterpret_cast<const char*>(decode_varint64_ptr(
                reinterpret_cast<const uint8_t*>(buf),
                reinterpret_cast<const uint8_t*>(buf + std::min<size_t>(10, remaining())),
                &map_size));
        if (buf == nullptr) [[unlikely]] {
            // Ten 0x80 bytes never terminate a varint. Bounded input is one bad row.
            // The stored-column path must throw Exception, not std::runtime_error:
            // _deserialize catches runtime_error and returns false, and
            // DataTypeBitMap::deserialize ignores that bool, leaving _type == BITMAP
            // with a null _bitmap.
            if (strict) {
                throw std::runtime_error("truncated roaring64 map size");
            }
            throw Exception(ErrorCode::INTERNAL_ERROR, "truncated roaring64 map size");
        }
        // decode_varint64_ptr shifts the 10th byte by 63 bits, silently dropping bits 1..6.
        // Reject overflowing 10-byte varints on the bounded path instead of truncating map_size.
        if (strict && buf - varint_start == 10 && static_cast<uint8_t>(buf[-1]) > 1) [[unlikely]] {
            throw std::runtime_error("overflowing roaring64 map size");
        }
        for (uint64_t lcv = 0; lcv < map_size; lcv++) {
            if (remaining() < sizeof(uint32_t)) [[unlikely]] {
                throw std::runtime_error("truncated roaring64 map key");
            }
            // get map key
            uint32_t key = decode_fixed32_le(reinterpret_cast<const uint8_t*>(buf));
            buf += sizeof(uint32_t);
            // Java Roaring64Map emits high keys in signed order (keys >= 2^31 before
            // key 0), so distinct keys are accepted in any order. Reject a repeated key
            // before reading or copying its roaring value so a duplicate fails fast as
            // malformed input instead of wasting work or turning an allocation failure
            // on a bad row into query OOM.
            if (strict && result.roarings.contains(key)) [[unlikely]] {
                throw std::runtime_error("duplicate roaring64 map key");
            }
            // read map value Roaring
            size_t roaring_bytes = 0;
            roaring::Roaring read_var =
                    read_roaring(buf, is_v1, &roaring_bytes, remaining(), strict);
            // forward buffer past the last Roaring Bitmap
            buf += roaring_bytes;
            insert_loaded(result, key, std::move(read_var), strict);
        }
        if (bytes_read != nullptr) {
            *bytes_read = static_cast<size_t>(buf - start);
        }
        return result;
    }

    static Roaring64Map read(const char* buf, size_t* bytes_read, size_t max_bytes) {
        const bool strict = max_bytes != std::numeric_limits<size_t>::max();
        return read(buf, bytes_read, max_bytes, strict);
    }

    static Roaring64Map read(const char* buf, size_t* bytes_read = nullptr) {
        return read(buf, bytes_read, std::numeric_limits<size_t>::max(), false);
    }

    /**
     * How many bytes are required to serialize this bitmap
     */
    size_t getSizeInBytes(int serialize_version) const {
        bool is_v1 = serialize_version == 1;
        if (is32BitsEnough()) {
            auto it = roarings.find(0);
            if (it == roarings.end()) { // empty bitmap
                roaring::Roaring r;
                return r.getSizeInBytes(is_v1) + 1;
            }
            return it->second.getSizeInBytes(is_v1) + 1;
        }
        // start with type code, map size and size of keys for each map entry
        size_t init = 1 + varint_length(roarings.size()) + roarings.size() * sizeof(uint32_t);
        return std::accumulate(
                roarings.cbegin(), roarings.cend(), init,
                [=](size_t previous, const std::pair<const uint32_t, roaring::Roaring>& map_entry) {
                    // add in bytes used by each Roaring
                    return previous + map_entry.second.getSizeInBytes(is_v1);
                });
    }

    /**
     * remove all elements
     */
    void clear() { roarings.clear(); }

    /**
     * Return whether all elements can be represented in 32 bits
     */
    bool is32BitsEnough() const { return maximum() <= std::numeric_limits<uint32_t>::max(); }

    /**
     * Computes the intersection between two bitmaps and returns new bitmap.
     * The current bitmap and the provided bitmap are unchanged.
     */
    Roaring64Map operator&(const Roaring64Map& o) const { return Roaring64Map(*this) &= o; }

    /**
     * Computes the difference between two bitmaps and returns new bitmap.
     * The current bitmap and the provided bitmap are unchanged.
     */
    Roaring64Map operator-(const Roaring64Map& o) const { return Roaring64Map(*this) -= o; }

    /**
     * Computes the union between two bitmaps and returns new bitmap.
     * The current bitmap and the provided bitmap are unchanged.
     */
    Roaring64Map operator|(const Roaring64Map& o) const { return Roaring64Map(*this) |= o; }

    /**
     * Computes the symmetric union between two bitmaps and returns new bitmap.
     * The current bitmap and the provided bitmap are unchanged.
     */
    Roaring64Map operator^(const Roaring64Map& o) const { return Roaring64Map(*this) ^= o; }

    /**
     * computes the logical or (union) between "n" bitmaps (referenced by a
     * pointer).
     */
    static Roaring64Map fastunion(size_t n, const Roaring64Map** inputs) {
        struct pq_entry {
            RoaringMap::const_iterator iterator;
            RoaringMap::const_iterator end;
        };

        struct pq_comp {
            bool operator()(const pq_entry& lhs, const pq_entry& rhs) const {
                auto left_key = lhs.iterator->first;
                auto right_key = rhs.iterator->first;
                // We compare in the opposite direction than normal because priority
                // queues normally order from largest to smallest, but we want
                // smallest to largest.
                return left_key > right_key;
            }
        };

        std::priority_queue<pq_entry, std::vector<pq_entry>, pq_comp> pq;

        for (auto i = 0; i < n; ++i) {
            const auto& roaring = inputs[i]->roarings;
            if (roaring.begin() != roaring.end()) {
                pq.push({roaring.begin(), roaring.end()});
            }
        }

        std::vector<const roaring::api::roaring_bitmap_t*> group_bitmaps;
        Roaring64Map result;
        while (!pq.empty()) {
            auto group_key = pq.top().iterator->first;
            group_bitmaps.clear();

            while (!pq.empty()) {
                auto candidate_current_iter = pq.top().iterator;
                auto candidate_end_iter = pq.top().end;

                auto candidate_key = candidate_current_iter->first;
                const auto& candidate_bitmap = candidate_current_iter->second;

                if (candidate_key != group_key) {
                    break;
                }

                group_bitmaps.push_back(&candidate_bitmap.roaring);
                pq.pop();
                ++candidate_current_iter;
                if (candidate_current_iter != candidate_end_iter) {
                    pq.push({candidate_current_iter, candidate_end_iter});
                }
            }
            auto* inner_result = roaring::api::roaring_bitmap_or_many(group_bitmaps.size(),
                                                                      group_bitmaps.data());
            result.roarings.insert(result.roarings.end(),
                                   std::make_pair(group_key, roaring::Roaring(inner_result)));
        }

        return result;
    }

    friend class Roaring64MapSetBitForwardIterator;
    using const_iterator = Roaring64MapSetBitForwardIterator;

    /**
    * Returns an iterator that can be used to access the position of the
    * set bits. The running time complexity of a full scan is proportional to
    * the
    * number
    * of set bits: be aware that if you have long strings of 1s, this can be
    * very inefficient.
    *
    * It can be much faster to use the toArray method if you want to
    * retrieve the set bits.
    */
    const_iterator begin() const;

    /**
    * A bogus iterator that can be used together with begin()
    * for constructions such as for(auto i = b.begin();
    * i!=b.end(); ++i) {}
    */
    const_iterator end() const;

private:
    RoaringMap roarings {};
    bool copyOnWrite {false};
    static uint32_t highBytes(const uint64_t in) { return uint32_t(in >> 32); }
    static uint32_t lowBytes(const uint64_t in) { return uint32_t(in); }
    static uint64_t uniteBytes(const uint32_t highBytes, const uint32_t lowBytes) {
        return (uint64_t(highBytes) << 32) | uint64_t(lowBytes);
    }
    void emplaceOrInsert(const uint32_t key, const roaring::Roaring& value) {
        roarings.emplace(std::make_pair(key, value));
    }

    void emplaceOrInsert(const uint32_t key, roaring::Roaring&& value) {
        // CRoaring's C++ move constructor bit-copies the underlying C struct and
        // is unsafe with phmap::btree_map value relocation after operations such as shrinkToFit().
        roarings.emplace(key, value);
    }

    roaring::Roaring& lookupOrCreateInner(uint32_t key) {
        auto& bitmap = roarings[key];
        bitmap.setCopyOnWrite(copyOnWrite);
        return bitmap;
    }

    // CRoaring's validator accepts a run container with no runs, which leaves a key with
    // no values: the bitmap is empty but reports itself non-empty and a minimum of 0.
    static void reject_empty_run_containers(const roaring::Roaring& r) {
        const auto& ra = r.roaring.high_low_container;
        for (int32_t i = 0; i < ra.size; ++i) {
            if (ra.typecodes[i] == RUN_CONTAINER_TYPE &&
                static_cast<const roaring::internal::run_container_t*>(ra.containers[i])->n_runs ==
                        0) [[unlikely]] {
                throw std::runtime_error("run container has no runs");
            }
        }
    }

    [[noreturn]] static void throw_roaring_alloc_failed() {
        throw Exception(ErrorCode::MEM_ALLOC_FAILED, "failed to allocate roaring bitmap");
    }

    // Out of line so this header does not include util/debug_points.h. Callers check
    // config::enable_debug_points first, so production never calls it.
    static bool debug_point_hit(const char* name);

    // emplaceOrInsert's rvalue overload copies the roaring bitmap into the map entry.
    // Both the roaring copy (std::runtime_error) and map node allocation (std::bad_alloc)
    // allocate; on the bounded path either failure is reported as MEM_ALLOC_FAILED
    // instead of a bad payload or an uncaught std::bad_alloc.
    static void insert_loaded(Roaring64Map& result, uint32_t key, roaring::Roaring&& bitmap,
                              bool strict) {
        try {
            if (config::enable_debug_points) [[unlikely]] {
                if (strict && debug_point_hit("Roaring64Map.read.emplace_alloc_failed")) {
                    throw std::runtime_error("failed to copy roaring bitmap");
                }
                // Intentionally not gated on `strict`: the unbounded path must keep
                // propagating std::bad_alloc so callers of Roaring64Map::read(buf)
                // match the documented contract (tested by roaring64map_read_reports_bad_alloc).
                if (debug_point_hit("Roaring64Map.read.emplace_bad_alloc")) {
                    throw std::bad_alloc();
                }
            }
            result.emplaceOrInsert(key, std::move(bitmap));
        } catch (const std::runtime_error&) {
            if (strict) {
                throw_roaring_alloc_failed();
            }
            throw;
        } catch (const std::bad_alloc&) {
            if (strict) {
                throw_roaring_alloc_failed();
            }
            throw;
        }
    }

    // `strict` is set when the caller bounds the read by the bytes it has. A loaded
    // portable bitmap must pass CRoaring's own consistency check, which the portable
    // reader does not run. Prefer MEM_ALLOC_FAILED over a row-level NULL when a
    // well-formed payload fails to allocate.
    //
    // Allocation-vs-malformed (CRoaring v2.1.2, no Doris patches): after the Doris
    // pre-check for SERIAL_COOKIE_NO_RUNCONTAINER unsigned size <= (1U << 16),
    // ra_portable_deserialize_size and ra_portable_deserialize share most format
    // rejection branches, so a false return after the size check usually means
    // allocation NULL (ra_init_with_capacity / bitset|array_container_create*).
    // Native tag=1 (flat array) similarly fails roaring_bitmap_deserialize only when
    // create fails once the length is checked.
    //
    // Caveat: portable payloads that use run containers (SERIAL_COOKIE) can still
    // crash inside CRoaring if run_container_grow's malloc fails (runs left NULL,
    // then memcpy). That path is not turned into MEM_ALLOC_FAILED without a
    // CRoaring-side fix. Do not treat this helper as a complete OOM safety net.
    static roaring::Roaring read_roaring(const char* buf, bool is_v1, size_t* bytes_read,
                                         size_t max_bytes = std::numeric_limits<size_t>::max(),
                                         bool strict = false) {
        if (!is_v1) {
            // CRoaring native (v2) layout:
            //   tag=1 (flat array): [ 1(1B) | card(4B) | uint32[card] ]
            //   tag=2 (portable)  : [ 2(1B) | portable roaring bytes ]
            if (max_bytes == 0) [[unlikely]] {
                throw std::runtime_error("truncated native roaring bitmap");
            }
            const auto tag = static_cast<uint8_t>(buf[0]);
            if (tag == 1) {
                if (max_bytes < 1 + sizeof(uint32_t)) [[unlikely]] {
                    throw std::runtime_error("truncated native roaring bitmap");
                }
                uint32_t card = 0;
                memcpy(&card, buf + 1, sizeof(uint32_t));
                if (card > (max_bytes - 1 - sizeof(uint32_t)) / sizeof(uint32_t)) [[unlikely]] {
                    throw std::runtime_error("truncated native roaring bitmap");
                }
                *bytes_read = 1 + sizeof(uint32_t) + static_cast<size_t>(card) * sizeof(uint32_t);
                if (!strict) {
                    return roaring::Roaring::read(buf, false);
                }
                // The length is checked, so a null bitmap from CRoaring means allocation failed.
                try {
                    return roaring::Roaring::read(buf, false);
                } catch (const std::runtime_error&) {
                    throw_roaring_alloc_failed();
                }
            }
            if (tag != 2) [[unlikely]] {
                throw std::runtime_error("invalid native roaring serialization tag");
            }
        }
        const char* portable_buf = is_v1 ? buf : buf + 1;
        const size_t portable_max_bytes = is_v1 ? max_bytes : max_bytes - 1;
        // CRoaring returns false both for malformed bytes and for a failed allocation.
        // The size check reads the same layout without allocating, so in strict mode a
        // failure after it passes is an allocation failure.
        if (strict) {
            // CRoaring v2.1.2's ra_portable_deserialize_size checks size > (1 << 16) on a
            // signed int32_t without checking size < 0. A negative size (such as INT32_MIN)
            // overflows size * 4 to 0 so the size check returns non-zero, and
            // ra_portable_deserialize then rejects it and would be misclassified as OOM.
            if (portable_max_bytes < sizeof(uint32_t)) [[unlikely]] {
                throw std::runtime_error("malformed portable roaring bitmap");
            }
            uint32_t cookie = decode_fixed32_le(reinterpret_cast<const uint8_t*>(portable_buf));
            if (cookie == roaring::internal::SERIAL_COOKIE_NO_RUNCONTAINER) {
                if (portable_max_bytes < 2 * sizeof(uint32_t) ||
                    decode_fixed32_le(reinterpret_cast<const uint8_t*>(
                            portable_buf + sizeof(uint32_t))) > (1U << 16)) [[unlikely]] {
                    throw std::runtime_error("malformed portable roaring bitmap");
                }
            }
            if (roaring::internal::ra_portable_deserialize_size(portable_buf, portable_max_bytes) ==
                0) [[unlikely]] {
                throw std::runtime_error("malformed portable roaring bitmap");
            }
        }
        roaring::Roaring r;
        size_t readbytes = 0;
        const bool simulate_alloc_failure =
                strict && config::enable_debug_points &&
                debug_point_hit("Roaring64Map.read_roaring.alloc_failed");
        if (simulate_alloc_failure ||
            !roaring::internal::ra_portable_deserialize(&r.roaring.high_low_container, portable_buf,
                                                        portable_max_bytes, &readbytes)) {
            if (strict) {
                throw_roaring_alloc_failed();
            }
            throw std::runtime_error("failed to deserialize portable roaring bitmap");
        }
        if (strict) {
            reject_empty_run_containers(r);
            const char* reason = nullptr;
            if (!roaring::api::roaring_bitmap_internal_validate(&r.roaring, &reason)) [[unlikely]] {
                throw std::runtime_error(
                        fmt::format("invalid portable roaring bitmap: {}", reason));
            }
        }
        *bytes_read = (is_v1 ? 0 : 1) + readbytes;
        return r;
    }
};

// Forked from https://github.com/RoaringBitmap/CRoaring/blob/v4.7.2/cpp/roaring/roaring64map.hh
// Used to go through the set bits. Not optimally fast, but convenient.
class Roaring64MapSetBitForwardIterator {
public:
    using iterator_category = std::forward_iterator_tag;
    using pointer = uint64_t*;
    using reference_type = uint64_t&;
    using value_type = uint64_t;
    using difference_type = int64_t;
    using type_of_iterator = Roaring64MapSetBitForwardIterator;

    /**
     * Provides the location of the set bit.
     */
    value_type operator*() const {
        return Roaring64Map::uniteBytes(map_iter->first, i.current_value);
    }

    bool operator<(const type_of_iterator& o) const {
        if (map_iter == map_end) return false;
        if (o.map_iter == o.map_end) return true;
        return **this < *o;
    }

    bool operator<=(const type_of_iterator& o) const {
        if (o.map_iter == o.map_end) return true;
        if (map_iter == map_end) return false;
        return **this <= *o;
    }

    bool operator>(const type_of_iterator& o) const {
        if (o.map_iter == o.map_end) return false;
        if (map_iter == map_end) return true;
        return **this > *o;
    }

    bool operator>=(const type_of_iterator& o) const {
        if (map_iter == map_end) return true;
        if (o.map_iter == o.map_end) return false;
        return **this >= *o;
    }

    type_of_iterator& operator++() { // ++i, must returned inc. value
        if (i.has_value) {
            roaring_advance_uint32_iterator(&i);
        }
        while (!i.has_value) {
            map_iter++;
            if (map_iter == map_end) return *this;
            roaring_init_iterator(&map_iter->second.roaring, &i);
        }
        return *this;
    }

    type_of_iterator operator++(int) { // i++, must return orig. value
        Roaring64MapSetBitForwardIterator orig(*this);
        roaring_advance_uint32_iterator(&i);
        while (!i.has_value) {
            map_iter++;
            if (map_iter == map_end) return orig;
            roaring_init_iterator(&map_iter->second.roaring, &i);
        }
        return orig;
    }

    bool operator==(const Roaring64MapSetBitForwardIterator& o) const {
        if (map_iter == map_end && o.map_iter == o.map_end) return true;
        if (o.map_iter == o.map_end) return false;
        return **this == *o;
    }

    bool operator!=(const Roaring64MapSetBitForwardIterator& o) const {
        if (map_iter == map_end && o.map_iter == o.map_end) return false;
        if (o.map_iter == o.map_end) return true;
        return **this != *o;
    }
    Roaring64MapSetBitForwardIterator& operator=(const Roaring64MapSetBitForwardIterator& r) {
        map_iter = r.map_iter;
        map_end = r.map_end;
        i = r.i;
        return *this;
    }

    Roaring64MapSetBitForwardIterator(const Roaring64MapSetBitForwardIterator& r)
            : p(r.p), map_iter(r.map_iter), map_end(r.map_end), i(r.i) {}

    Roaring64MapSetBitForwardIterator(const Roaring64Map& parent, bool exhausted = false)
            : p(parent.roarings), map_end(parent.roarings.cend()) {
        if (exhausted || parent.roarings.empty()) {
            map_iter = parent.roarings.cend();
        } else {
            map_iter = parent.roarings.cbegin();
            roaring_init_iterator(&map_iter->second.roaring, &i);
            while (!i.has_value) {
                map_iter++;
                if (map_iter == map_end) return;
                roaring_init_iterator(&map_iter->second.roaring, &i);
            }
        }
    }

protected:
    const Roaring64Map::RoaringMap& p;
    Roaring64Map::RoaringMap::const_iterator map_iter {};
    Roaring64Map::RoaringMap::const_iterator map_end {};
    roaring::api::roaring_uint32_iterator_t i {};
};

inline Roaring64MapSetBitForwardIterator Roaring64Map::begin() const {
    return {*this};
}

inline Roaring64MapSetBitForwardIterator Roaring64Map::end() const {
    return {*this, true};
}

} // namespace detail

class BitmapValue;

class BitmapSmallSet {
public:
    using value_type = uint64_t;
    using iterator = value_type*;
    using const_iterator = const value_type*;

    static constexpr size_t INLINE_CAPACITY = 32;
    static_assert(INLINE_CAPACITY <= std::numeric_limits<uint8_t>::max(),
                  "INLINE_CAPACITY must fit into uint8_t");

    BitmapSmallSet() = default;
    BitmapSmallSet(const BitmapSmallSet&) = default;
    BitmapSmallSet& operator=(const BitmapSmallSet&) = default;
    BitmapSmallSet(BitmapSmallSet&& other) noexcept { *this = std::move(other); }

    BitmapSmallSet& operator=(BitmapSmallSet&& other) noexcept {
        if (this == &other) {
            return *this;
        }
        _values = other._values;
        _size = other._size;
        other.clear();
        return *this;
    }

    size_t size() const { return _size; }
    bool empty() const { return _size == 0; }

    iterator begin() { return _values.data(); }
    iterator end() { return _values.data() + _size; }
    const_iterator begin() const { return _values.data(); }
    const_iterator end() const { return _values.data() + _size; }
    const_iterator cbegin() const { return begin(); }
    const_iterator cend() const { return end(); }
    const value_type* data() const { return _values.data(); }

    void clear() { _size = 0; }

    bool contains(value_type value) const { return find_index(value) != npos; }

    // Use `insert/insert_many` only when the caller has proved the inline storage will not overflow.
    // Paths that may increase cardinality should call `BitmapValue::add/add_many` instead.
    void insert(value_type value) {
        size_t pos = find_index(value);
        if (pos != npos) {
            return;
        }

        DORIS_CHECK(_size < INLINE_CAPACITY) << "BitmapSmallSet overflow";

        _values[_size] = value;
        ++_size;
    }

    template <typename T, typename = std::enable_if_t<std::is_integral_v<T>>>
    void insert_many(const T* values, size_t n) {
        DORIS_CHECK(_size + n <= INLINE_CAPACITY) << "BitmapSmallSet overflow";
        if (n == 0) {
            return;
        }

        if constexpr (std::is_same_v<std::remove_cv_t<T>, value_type>) {
            memcpy(_values.data() + _size, values, sizeof(value_type) * n);
        } else {
            std::array<value_type, INLINE_CAPACITY> converted_values {};
            for (size_t i = 0; i < n; ++i) {
                converted_values[i] = static_cast<value_type>(values[i]);
            }
            memcpy(_values.data() + _size, converted_values.data(), sizeof(value_type) * n);
        }
        _size = static_cast<uint8_t>(_size + n);
        compact_unique();
    }

    template <typename T, typename = std::enable_if_t<std::is_integral_v<T>>>
    bool try_insert_many(const T* values, size_t n) {
        if (_size + n <= INLINE_CAPACITY) {
            insert_many(values, n);
            return true;
        }

        BitmapSmallSet candidate = *this;
        for (size_t i = 0; i < n; ++i) {
            auto value = static_cast<value_type>(values[i]);
            if (candidate.contains(value)) {
                continue;
            }
            if (candidate.size() >= INLINE_CAPACITY) {
                return false;
            }
            candidate.insert(value);
        }
        *this = std::move(candidate);
        return true;
    }

    // Read serialized SET payload. Values are stored as fixed little-endian uint64_t.
    bool read(const void* src, size_t n, bool deduplicate = false) {
        DORIS_CHECK(n <= INLINE_CAPACITY) << "BitmapSmallSet overflow";
        clear();
        decode_fixed64_le_array(_values.data(), src, n);
        _size = static_cast<uint8_t>(n);
        if (deduplicate) {
            compact_unique();
            return true;
        }
        return has_unique_values();
    }

    void copy_to_sorted(value_type* dst) const {
        if (_size > 0) {
            memcpy(dst, _values.data(), sizeof(value_type) * _size);
        }
        std::sort(dst, dst + _size);
    }

    size_t erase(value_type value) {
        size_t pos = find_index(value);
        if (pos == npos) {
            return 0;
        }
        erase_at(pos);
        return 1;
    }

    value_type operator[](size_t index) const { return _values[index]; }
    value_type& operator[](size_t index) { return _values[index]; }

private:
    friend class BitmapValue;

    size_t find_index(value_type value) const {
        for (size_t i = 0; i < _size; ++i) {
            if (_values[i] == value) {
                return i;
            }
        }
        return npos;
    }

    void erase_at(size_t pos) {
        DCHECK_LT(pos, _size);
        _values[pos] = _values[_size - 1];
        --_size;
    }

    bool has_unique_values() const {
        for (size_t i = 0; i < _size; ++i) {
            for (size_t j = i + 1; j < _size; ++j) {
                if (_values[i] == _values[j]) {
                    return false;
                }
            }
        }
        return true;
    }

    void compact_unique() {
        size_t unique_size = 0;
        for (size_t i = 0; i < _size; ++i) {
            bool found = false;
            for (size_t j = 0; j < unique_size; ++j) {
                if (_values[j] == _values[i]) {
                    found = true;
                    break;
                }
            }
            if (!found) {
                _values[unique_size++] = _values[i];
            }
        }
        _size = static_cast<uint8_t>(unique_size);
    }

    std::array<value_type, INLINE_CAPACITY> _values {};
    uint8_t _size = 0;
    static constexpr size_t npos = static_cast<size_t>(-1);
};

// Represent the in-memory and on-disk structure of Doris's BITMAP data type.
// Optimize for the case where the bitmap contains 0 or 1 element which is common
// for streaming load scenario.
class BitmapValueIterator;
class BitmapValue {
public:
    // Construct an empty bitmap.
    BitmapValue() : _sv(0), _bitmap(nullptr), _type(EMPTY), _is_shared(false) { _set.clear(); }

    // Construct a bitmap with one element.
    explicit BitmapValue(uint64_t value)
            : _sv(value), _bitmap(nullptr), _type(SINGLE), _is_shared(false) {}

    // Construct a bitmap from serialized data.
    explicit BitmapValue(const char* src) : _is_shared(false) {
        bool res = deserialize(src);
        DCHECK(res);
    }

    // !FIXME: We should rethink the logic here
    BitmapValue(const BitmapValue& other) {
        _type = other._type;
        switch (other._type) {
        case EMPTY:
            break;
        case SINGLE:
            _sv = other._sv;
            break;
        case BITMAP:
            _bitmap = other._bitmap;
            break;
        case SET:
            _set = other._set;
            break;
        }

        if (other._type == BITMAP) {
            _is_shared = true;
            // should also set other's state to shared, so that other bitmap value will
            // create a new bitmap when it wants to modify it.
            other._is_shared = true;
        }
    }

    // !FIXME: We should rethink the logic here
    BitmapValue(BitmapValue&& other) noexcept {
        _type = other._type;
        switch (other._type) {
        case EMPTY:
            break;
        case SINGLE:
            _sv = other._sv;
            break;
        case BITMAP:
            _bitmap = std::move(other._bitmap);
            other._bitmap = nullptr;
            break;
        case SET:
            _set = std::move(other._set);
            break;
        }
        _is_shared = other._is_shared;
        other._type = EMPTY;
        other._is_shared = false;
    }

    // !FIXME: We should rethink the logic here
    BitmapValue& operator=(const BitmapValue& other) {
        if (this == &other) {
            return *this;
        }
        reset();
        _type = other._type;
        switch (other._type) {
        case EMPTY:
            break;
        case SINGLE:
            _sv = other._sv;
            break;
        case BITMAP:
            _bitmap = other._bitmap;
            break;
        case SET:
            _set = other._set;
            break;
        }

        if (other._type == BITMAP) {
            _is_shared = true;
            // should also set other's state to shared, so that other bitmap value will
            // create a new bitmap when it wants to modify it.
            other._is_shared = true;
        }
        return *this;
    }

    static BitmapValue empty_bitmap() { return BitmapValue {}; }

    BitmapValue& operator=(BitmapValue&& other) noexcept {
        if (this == &other) {
            return *this;
        }
        reset();

        _type = other._type;
        switch (other._type) {
        case EMPTY:
            break;
        case SINGLE:
            _sv = other._sv;
            break;
        case BITMAP:
            _bitmap = std::move(other._bitmap);
            other._bitmap = nullptr;
            break;
        case SET:
            _set = std::move(other._set);
            break;
        }
        _is_shared = other._is_shared;
        other._type = EMPTY;
        other._is_shared = false;
        return *this;
    }

    // Construct a bitmap from given elements.
    template <typename T, typename = std::enable_if_t<std::is_integral_v<T>>>
    explicit BitmapValue(const std::vector<T>& bits) : _is_shared(false) {
        _type = EMPTY;
        this->add_many(bits.data(), bits.size());
    }

    explicit BitmapValue(const std::vector<uint64_t>& bits) : _is_shared(false) {
        _type = EMPTY;
        add_many(bits.data(), bits.size());
    }

    BitmapTypeCode::type get_type_code() const {
        switch (_type) {
        case EMPTY:
            return BitmapTypeCode::EMPTY;
        case SINGLE:
            if (_sv <= std::numeric_limits<uint32_t>::max()) {
                return BitmapTypeCode::SINGLE32;
            } else {
                return BitmapTypeCode::SINGLE64;
            }
        case SET:
            return BitmapTypeCode::SET;
        case BITMAP:
            bool is_v1 = (config::bitmap_serialize_version == 1);
            if (_bitmap->is32BitsEnough()) {
                return is_v1 ? BitmapTypeCode::type::BITMAP32 : BitmapTypeCode::type::BITMAP32_V2;
            } else {
                return is_v1 ? BitmapTypeCode::type::BITMAP64 : BitmapTypeCode::type::BITMAP64_V2;
            }
        }
        __builtin_unreachable();
    }

    template <typename T, typename = std::enable_if_t<std::is_integral_v<T>>>
    void add_many(const T* values, const size_t count) {
        if (count == 0) {
            return;
        }

        switch (_type) {
        case EMPTY:
            if (count == 1) {
                _sv = static_cast<uint64_t>(values[0]);
                _type = SINGLE;
            } else if (config::enable_set_in_bitmap_value) {
                BitmapSmallSet new_set;
                if (new_set.try_insert_many(values, count)) {
                    _set = std::move(new_set);
                    _type = SET;
                } else {
                    _prepare_bitmap_for_write();
                    _bitmap->addMany(count, values);
                    _type = BITMAP;
                }
            } else {
                _prepare_bitmap_for_write();
                _bitmap->addMany(count, values);
                _type = BITMAP;
            }
            break;
        case SINGLE:
            if (config::enable_set_in_bitmap_value) {
                BitmapSmallSet new_set;
                new_set.insert(_sv);
                if (new_set.try_insert_many(values, count)) {
                    _set = std::move(new_set);
                    _type = SET;
                } else {
                    _prepare_bitmap_for_write();
                    _bitmap->add(_sv);
                    _bitmap->addMany(count, values);
                    _type = BITMAP;
                }
            } else {
                _prepare_bitmap_for_write();
                _bitmap->add(_sv);
                _bitmap->addMany(count, values);
                _type = BITMAP;
            }
            break;
        case BITMAP:
            _prepare_bitmap_for_write();
            _bitmap->addMany(count, values);
            break;
        case SET:
            if (!_set.try_insert_many(values, count)) {
                _convert_set_to_bitmap();
                _bitmap->addMany(count, values);
            }
            break;
        }
    }

    void add(uint64_t value) {
        switch (_type) {
        case EMPTY:
            if (!config::enable_set_in_bitmap_value) {
                _sv = value;
                _type = SINGLE;
            } else {
                _type = SET;
                _set.clear();
                _set.insert(value);
            }
            break;
        case SINGLE:
            //there is no need to convert the type if two variables are equal
            if (_sv == value) {
                break;
            }
            if (config::enable_set_in_bitmap_value) {
                _set.clear();
                _set.insert(_sv);
                _set.insert(value);
                _type = SET;
            } else {
                _prepare_bitmap_for_write();
                _bitmap->add(_sv);
                _bitmap->add(value);
                _type = BITMAP;
            }
            break;
        case BITMAP:
            _prepare_bitmap_for_write();
            _bitmap->add(value);
            break;
        case SET:
            if (_set.contains(value)) {
                break;
            }
            if (_set.size() < SET_TYPE_THRESHOLD) {
                _set.insert(value);
            } else {
                _convert_set_to_bitmap();
                _bitmap->add(value);
            }
            break;
        }
    }

    void remove(uint64_t value) {
        switch (_type) {
        case EMPTY:
            break;
        case SINGLE:
            //there is need to convert the type if two variables are equal
            if (_sv == value) {
                _type = EMPTY;
            }
            break;
        case BITMAP:
            _prepare_bitmap_for_write();
            _bitmap->remove(value);
            _convert_to_smaller_type();
            break;
        case SET:
            _set.erase(value);
            _convert_to_smaller_type();
            break;
        }
    }

    // Compute the union between the current bitmap and the provided bitmap.
    BitmapValue& operator-=(const BitmapValue& rhs) {
        switch (rhs._type) {
        case EMPTY:
            break;
        case SINGLE:
            remove(rhs._sv);
            break;
        case BITMAP:
            switch (_type) {
            case EMPTY:
                break;
            case SINGLE:
                if (rhs._bitmap->contains(_sv)) {
                    _type = EMPTY;
                }
                break;
            case BITMAP:
                _prepare_bitmap_for_write();
                *_bitmap -= *rhs._bitmap;
                _convert_to_smaller_type();
                break;
            case SET: {
                for (size_t i = 0; i < _set.size();) {
                    if (rhs.contains(_set[i])) {
                        _set.erase_at(i);
                    } else {
                        ++i;
                    }
                }
                _convert_to_smaller_type();
                break;
            }
            }
            break;
        case SET: {
            switch (_type) {
            case EMPTY:
                break;
            case SINGLE:
                if (rhs._set.contains(_sv)) {
                    _type = EMPTY;
                }
                break;
            case BITMAP:
                _prepare_bitmap_for_write();
                for (auto v : rhs._set) {
                    _bitmap->remove(v);
                }
                _convert_to_smaller_type();
                break;
            case SET: {
                for (size_t i = 0; i < _set.size();) {
                    if (rhs.contains(_set[i])) {
                        _set.erase_at(i);
                    } else {
                        ++i;
                    }
                }
                _convert_to_smaller_type();
                break;
            }
            }
        }
        }
        return *this;
    }

    // Compute the union between the current bitmap and the provided bitmap.
    // Possible type transitions are:
    // EMPTY  -> SINGLE
    // EMPTY  -> BITMAP
    // SINGLE -> BITMAP
    // !FIXME: We should rethink the logic here
    BitmapValue& operator|=(const BitmapValue& rhs) {
        switch (rhs._type) {
        case EMPTY:
            break;
        case SINGLE:
            add(rhs._sv);
            break;
        case BITMAP:
            switch (_type) {
            case EMPTY:
                _bitmap = rhs._bitmap;
                rhs._is_shared = true;
                _is_shared = true;
                _type = BITMAP;
                break;
            case SINGLE:
                _bitmap = rhs._bitmap;
                rhs._is_shared = true;
                _is_shared = true;
                _prepare_bitmap_for_write();
                _bitmap->add(_sv);
                _type = BITMAP;
                break;
            case BITMAP:
                _prepare_bitmap_for_write();
                *_bitmap |= *rhs._bitmap;
                break;
            case SET: {
                _prepare_bitmap_for_write();
                *_bitmap = *rhs._bitmap;
                _bitmap->addMany(_set.size(), _set.data());
                _type = BITMAP;

                _set.clear();
                break;
            }
            }
            break;
        case SET:
            switch (_type) {
            case EMPTY:
                _set = rhs._set;
                _type = SET;
                break;
            case SINGLE: {
                _set = rhs._set;
                _type = SET;
                this->add(_sv);
                break;
            }
            case BITMAP:
                _prepare_bitmap_for_write();
                _bitmap->addMany(rhs._set.size(), rhs._set.data());
                break;
            case SET:
                this->add_many(rhs._set.data(), rhs._set.size());
                break;
            }
            break;
        }
        return *this;
    }

    BitmapValue& fastunion(const std::vector<const BitmapValue*>& values) {
        std::vector<const detail::Roaring64Map*> bitmaps;
        std::vector<uint64_t> single_values;
        std::vector<const BitmapSmallSet*> sets;
        for (const auto* value : values) {
            switch (value->_type) {
            case EMPTY:
                break;
            case SINGLE:
                single_values.push_back(value->_sv);
                break;
            case BITMAP:
                bitmaps.push_back(value->_bitmap.get());
                break;
            case SET:
                sets.push_back(&value->_set);
                break;
            }
        }

        if (!bitmaps.empty()) {
            _prepare_bitmap_for_write();
            switch (_type) {
            case EMPTY:
                *_bitmap = detail::Roaring64Map::fastunion(bitmaps.size(), bitmaps.data());
                break;
            case SINGLE:
                *_bitmap = detail::Roaring64Map::fastunion(bitmaps.size(), bitmaps.data());
                _bitmap->add(_sv);
                break;
            case BITMAP:
                for (const auto* bitmap : bitmaps) {
                    *_bitmap |= *bitmap;
                }
                break;
            case SET: {
                *_bitmap = detail::Roaring64Map::fastunion(bitmaps.size(), bitmaps.data());
                _bitmap->addMany(_set.size(), _set.data());
                _set.clear();
                break;
            }
            }
            _type = BITMAP;
        }

        if (!sets.empty()) {
            for (auto& set : sets) {
                this->add_many(set->data(), set->size());
            }
        }

        if (!single_values.empty()) {
            this->add_many(single_values.data(), single_values.size());
        }

        return *this;
    }

    // Compute the intersection between the current bitmap and the provided bitmap.
    // Possible type transitions are:
    // SINGLE -> EMPTY
    // BITMAP -> EMPTY
    // BITMAP -> SINGLE
    BitmapValue& operator&=(const BitmapValue& rhs) {
        switch (rhs._type) {
        case EMPTY:
            reset(); // empty & any = empty
            break;
        case SINGLE:
            switch (_type) {
            case EMPTY:
                break;
            case SINGLE:
                if (_sv != rhs._sv) {
                    _type = EMPTY;
                }
                break;
            case BITMAP:
                if (!_bitmap->contains(rhs._sv)) {
                    _type = EMPTY;
                } else {
                    _type = SINGLE;
                    _sv = rhs._sv;
                }
                _bitmap.reset();
                _is_shared = false;
                break;
            case SET:
                if (!_set.contains(rhs._sv)) {
                    _type = EMPTY;
                } else {
                    _type = SINGLE;
                    _sv = rhs._sv;
                }
                _set.clear();
                break;
            }
            break;
        case BITMAP:
            switch (_type) {
            case EMPTY:
                break;
            case SINGLE:
                if (!rhs._bitmap->contains(_sv)) {
                    _type = EMPTY;
                }
                break;
            case BITMAP:
                _prepare_bitmap_for_write();
                *_bitmap &= *rhs._bitmap;
                _convert_to_smaller_type();
                break;
            case SET:
                for (size_t i = 0; i < _set.size();) {
                    if (!rhs._bitmap->contains(_set[i])) {
                        _set.erase_at(i);
                    } else {
                        ++i;
                    }
                }
                _convert_to_smaller_type();
                break;
            }
            break;
        case SET:
            switch (_type) {
            case EMPTY:
                break;
            case SINGLE:
                if (!rhs._set.contains(_sv)) {
                    _type = EMPTY;
                }
                break;
            case BITMAP:
                _prepare_bitmap_for_write();
                for (auto v : rhs._set) {
                    if (_bitmap->contains(v)) {
                        _set.insert(v);
                    }
                }
                _type = SET;
                _bitmap.reset();
                _is_shared = false;
                _convert_to_smaller_type();
                break;
            case SET:
                for (size_t i = 0; i < _set.size();) {
                    if (!rhs._set.contains(_set[i])) {
                        _set.erase_at(i);
                    } else {
                        ++i;
                    }
                }
                _convert_to_smaller_type();
                break;
            }
            break;
        }
        return *this;
    }

    // Compute the symmetric union between the current bitmap and the provided bitmap.
    // Possible type transitions are:
    // SINGLE -> EMPTY
    // BITMAP -> EMPTY
    // BITMAP -> SINGLE
    // !FIXME: We should rethink the logic here
    BitmapValue& operator^=(const BitmapValue& rhs) {
        switch (rhs._type) {
        case EMPTY:
            break;
        case SINGLE:
            switch (_type) {
            case EMPTY:
                add(rhs._sv);
                break;
            case SINGLE:
                if (_sv == rhs._sv) {
                    _type = EMPTY;
                } else {
                    this->add(rhs._sv);
                }
                break;
            case BITMAP:
                if (!_bitmap->contains(rhs._sv)) {
                    this->add(rhs._sv);
                } else {
                    this->remove(rhs._sv);
                }
                _convert_to_smaller_type();
                break;
            case SET:
                if (!_set.contains(rhs._sv)) {
                    this->add(rhs._sv);
                } else {
                    this->remove(rhs._sv);
                }
                break;
            }
            break;
        case BITMAP:
            switch (_type) {
            case EMPTY:
                _bitmap = rhs._bitmap;
                rhs._is_shared = true;
                _is_shared = true;
                _type = BITMAP;
                break;
            case SINGLE:
                _bitmap = rhs._bitmap;
                rhs._is_shared = true;
                _is_shared = true;
                _type = BITMAP;
                _prepare_bitmap_for_write();
                if (!rhs._bitmap->contains(_sv)) {
                    _bitmap->add(_sv);
                } else {
                    this->remove(_sv);
                }
                break;
            case BITMAP:
                _prepare_bitmap_for_write();
                *_bitmap ^= *rhs._bitmap;
                _convert_to_smaller_type();
                break;
            case SET:
                _prepare_bitmap_for_write();
                *_bitmap = *rhs._bitmap;
                for (auto v : _set) {
                    if (_bitmap->contains(v)) {
                        _bitmap->remove(v);
                    } else {
                        _bitmap->add(v);
                    }
                }
                _set.clear();
                _type = BITMAP;
                _convert_to_smaller_type();
                break;
            }
            break;
        case SET:
            switch (_type) {
            case EMPTY:
                _set = rhs._set;
                _type = SET;
                break;
            case SINGLE:
                _set = rhs._set;
                _type = SET;
                if (_set.contains(_sv)) {
                    this->remove(_sv);
                } else {
                    this->add(_sv);
                }
                break;
            case BITMAP:
                _prepare_bitmap_for_write();
                for (auto v : rhs._set) {
                    if (_bitmap->contains(v)) {
                        _bitmap->remove(v);
                    } else {
                        _bitmap->add(v);
                    }
                }
                _convert_to_smaller_type();
                break;
            case SET:
                if (this == &rhs) {
                    reset();
                    break;
                }

                std::array<uint64_t, SET_TYPE_THRESHOLD> values_to_add {};
                size_t add_count = 0;
                for (size_t i = 0; i < rhs._set.size(); ++i) {
                    auto v = rhs._set[i];
                    if (_set.erase(v) == 0) {
                        values_to_add[add_count++] = v;
                    }
                }

                if (_set.size() + add_count <= SET_TYPE_THRESHOLD) {
                    _set.insert_many(values_to_add.data(), add_count);
                    _convert_to_smaller_type();
                } else {
                    _convert_set_to_bitmap();
                    _bitmap->addMany(add_count, values_to_add.data());
                }
                break;
            }
            break;
        }
        return *this;
    }

    // check if value x is present
    bool contains(uint64_t x) const {
        switch (_type) {
        case EMPTY:
            return false;
        case SINGLE:
            return _sv == x;
        case BITMAP:
            return _bitmap->contains(x);
        case SET:
            return _set.contains(x);
        }
        return false;
    }

    bool intersects(const BitmapValue& rhs) const {
        switch (rhs._type) {
        case EMPTY:
            return false;
        case SINGLE:
            return contains(rhs._sv);
        case BITMAP:
            switch (_type) {
            case EMPTY:
                return false;
            case SINGLE:
                return rhs._bitmap->contains(_sv);
            case BITMAP:
                return _bitmap->intersect(*rhs._bitmap);
            case SET:
                for (auto v : _set) {
                    if (rhs._bitmap->contains(v)) {
                        return true;
                    }
                }
                return false;
            }
            break;
        case SET:
            switch (_type) {
            case EMPTY:
                return false;
            case SINGLE:
                return rhs._set.contains(_sv);
            case BITMAP:
                for (auto v : rhs._set) {
                    if (_bitmap->contains(v)) {
                        return true;
                    }
                }
                return false;
            case SET: {
                const auto& smaller = _set.size() <= rhs._set.size() ? _set : rhs._set;
                const auto& larger = _set.size() <= rhs._set.size() ? rhs._set : _set;
                for (auto v : smaller) {
                    if (larger.contains(v)) {
                        return true;
                    }
                }
                return false;
            }
            }
        }
        return false;
    }

    bool contains_all(const BitmapValue& rhs) const {
        if (rhs.cardinality() == 0) {
            return true;
        }

        switch (rhs._type) {
        case EMPTY:
            return true;
        case SINGLE:
            return contains(rhs._sv);
        case BITMAP:
            switch (_type) {
            case EMPTY:
                return false;
            case SINGLE:
                return rhs._bitmap->cardinality() == 0 ||
                       (rhs._bitmap->cardinality() == 1 && rhs._bitmap->contains(_sv));
            case SET:
                if (rhs._bitmap->cardinality() > _set.size()) {
                    return false;
                }
                for (auto v : *rhs._bitmap) {
                    if (!_set.contains(v)) {
                        return false;
                    }
                }
                return true;
            case BITMAP:
                return rhs._bitmap->isSubset(*_bitmap);
            }
            break;
        case SET:
            switch (_type) {
            case EMPTY:
                return false;
            case SINGLE:
                return rhs._set.size() == 1 && rhs._set.contains(_sv);
            case BITMAP:
                for (auto v : rhs._set) {
                    if (!_bitmap->contains(v)) {
                        return false;
                    }
                }
                return true;
            case SET:
                for (auto v : rhs._set) {
                    if (!_set.contains(v)) {
                        return false;
                    }
                }
                return true;
            }
        }
        return false;
    }

    uint64_t cardinality() const {
        switch (_type) {
        case EMPTY:
            return 0;
        case SINGLE:
            return 1;
        case BITMAP:
            return _bitmap->cardinality();
        case SET:
            return _set.size();
        }
        return 0;
    }

    uint64_t and_cardinality(const BitmapValue& rhs) const {
        switch (rhs._type) {
        case EMPTY:
            return 0;
        case SINGLE:
            switch (_type) {
            case EMPTY:
                return 0;
            case SINGLE:
                return _sv == rhs._sv;
            case BITMAP:
                return _bitmap->contains(rhs._sv);
            case SET:
                return _set.contains(rhs._sv);
            }
            break;
        case BITMAP:
            switch (_type) {
            case EMPTY:
                return 0;
            case SINGLE:
                return rhs._bitmap->contains(_sv);
            case BITMAP:
                return _bitmap->andCardinality(*rhs._bitmap);
            case SET: {
                uint64_t cardinality = 0;
                for (auto v : _set) {
                    if (rhs._bitmap->contains(v)) {
                        ++cardinality;
                    }
                }
                return cardinality;
            }
            }
            break;
        case SET:
            switch (_type) {
            case EMPTY:
                return 0;
            case SINGLE:
                return rhs._set.contains(_sv);
            case BITMAP: {
                uint64_t cardinality = 0;
                for (auto v : rhs._set) {
                    if (_bitmap->contains(v)) {
                        ++cardinality;
                    }
                }
                return cardinality;
            }
            case SET: {
                uint64_t cardinality = 0;
                const auto& smaller = _set.size() <= rhs._set.size() ? _set : rhs._set;
                const auto& larger = _set.size() <= rhs._set.size() ? rhs._set : _set;
                for (auto v : smaller) {
                    if (larger.contains(v)) {
                        ++cardinality;
                    }
                }
                return cardinality;
            }
            }
        }
        return 0;
    }

    uint64_t or_cardinality(const BitmapValue& rhs) const {
        switch (rhs._type) {
        case EMPTY:
            return cardinality();
        case SINGLE:
            switch (_type) {
            case EMPTY:
                return 1;
            case SINGLE:
                return 1 + (_sv != rhs._sv);
            case BITMAP:
                return cardinality() + !_bitmap->contains(rhs._sv);
            case SET:
                return _set.size() + !_set.contains(rhs._sv);
            }
            break;
        case BITMAP:
            switch (_type) {
            case EMPTY:
                return rhs.cardinality();
            case SINGLE:
                return rhs.cardinality() + !rhs._bitmap->contains(_sv);
            case BITMAP:
                return _bitmap->orCardinality(*rhs._bitmap);
            case SET: {
                uint64_t cardinality = rhs._bitmap->cardinality();
                for (auto v : _set) {
                    if (!rhs._bitmap->contains(v)) {
                        ++cardinality;
                    }
                }
                return cardinality;
            }
            }
            break;
        case SET:
            switch (_type) {
            case EMPTY:
                return rhs.cardinality();
            case SINGLE:
                return rhs.cardinality() + !rhs._set.contains(_sv);
            case BITMAP: {
                uint64_t cardinality = _bitmap->cardinality();
                for (auto v : rhs._set) {
                    if (!_bitmap->contains(v)) {
                        ++cardinality;
                    }
                }
                return cardinality;
            }
            case SET: {
                return _set.size() + rhs._set.size() - and_cardinality(rhs);
            }
            }
        }
        return 0;
    }

    uint64_t xor_cardinality(const BitmapValue& rhs) const {
        switch (rhs._type) {
        case EMPTY:
            return cardinality();
        case SINGLE:
            switch (_type) {
            case EMPTY:
                return 1;
            case SINGLE:
                return 2 * (_sv != rhs._sv);
            case BITMAP:
                return cardinality() + 1 - 2 * _bitmap->contains(rhs._sv);
            case SET:
                return _set.size() + 1 - 2 * _set.contains(rhs._sv);
            }
            break;
        case BITMAP:
            switch (_type) {
            case EMPTY:
                return rhs.cardinality();
            case SINGLE:
                return rhs.cardinality() + 1 - 2 * rhs._bitmap->contains(_sv);
            case BITMAP:
                return _bitmap->xorCardinality(*rhs._bitmap);
            case SET: {
                uint64_t cardinality = rhs._bitmap->cardinality();
                for (auto v : _set) {
                    if (rhs._bitmap->contains(v)) {
                        --cardinality;
                    } else {
                        ++cardinality;
                    }
                }
                return cardinality;
            }
            }
            break;
        case SET:
            switch (_type) {
            case EMPTY:
                return rhs.cardinality();
            case SINGLE:
                return rhs.cardinality() + 1 - 2 * rhs._set.contains(_sv);
            case BITMAP: {
                uint64_t cardinality = _bitmap->cardinality();
                for (auto v : rhs._set) {
                    if (_bitmap->contains(v)) {
                        --cardinality;
                    } else {
                        ++cardinality;
                    }
                }
                return cardinality;
            }
            case SET:
                return _set.size() + rhs._set.size() - 2 * and_cardinality(rhs);
            }
        }
        return 0;
    }

    uint64_t andnot_cardinality(const BitmapValue& rhs) const {
        switch (rhs._type) {
        case EMPTY:
            return cardinality();
        case SINGLE:
            switch (_type) {
            case EMPTY:
                return 0;
            case SINGLE:
                return 1 - (_sv == rhs._sv);
            case BITMAP:
                return cardinality() - _bitmap->contains(rhs._sv);
            case SET:
                return cardinality() - _set.contains(rhs._sv);
            }
            break;
        case BITMAP:
            switch (_type) {
            case EMPTY:
                return 0;
            case SINGLE:
                return !rhs._bitmap->contains(_sv);
            case BITMAP:
                return _bitmap->andnotCardinality(*rhs._bitmap);
            case SET: {
                uint64_t cardinality = _set.size();
                for (auto v : _set) {
                    if (rhs._bitmap->contains(v)) {
                        cardinality -= 1;
                    }
                }
                return cardinality;
            }
            }
            break;
        case SET:
            switch (_type) {
            case EMPTY:
                return 0;
            case SINGLE:
                return !rhs._set.contains(_sv);
            case BITMAP: {
                uint64_t cardinality = _bitmap->cardinality();
                for (auto v : rhs._set) {
                    if (_bitmap->contains(v)) {
                        cardinality -= 1;
                    }
                }
                return cardinality;
            }
            case SET: {
                return _set.size() - and_cardinality(rhs);
            }
            }
        }
        return 0;
    }

    // Return how many bytes are required to serialize this bitmap.
    // See BitmapTypeCode for the serialized format.
    // !FIXME: We should rethink the logic here
    size_t getSizeInBytes() const {
        size_t res = 0;
        switch (_type) {
        case EMPTY:
            res = 1;
            break;
        case SINGLE:
            if (_sv <= std::numeric_limits<uint32_t>::max()) {
                res = 1 + sizeof(uint32_t);
            } else {
                res = 1 + sizeof(uint64_t);
            }
            break;
        case BITMAP:
            _prepare_bitmap_for_write();
            _bitmap->runOptimize();
            _bitmap->shrinkToFit();
            res = _bitmap->getSizeInBytes(config::bitmap_serialize_version);
            break;
        case SET:
            /// 1 byte for type, 1 byte for count
            res = 2 + sizeof(uint64_t) * _set.size();
            break;
        }
        return res;
    }

    // Serialize the bitmap value to dst, which should be large enough.
    // Client should call `getSizeInBytes` first to get the serialized size.
    void write_to(char* dst) const {
        switch (_type) {
        case EMPTY:
            *dst = BitmapTypeCode::EMPTY;
            break;
        case SINGLE:
            if (_sv <= std::numeric_limits<uint32_t>::max()) {
                *(dst++) = BitmapTypeCode::SINGLE32;
                encode_fixed32_le(reinterpret_cast<uint8_t*>(dst), static_cast<uint32_t>(_sv));
            } else {
                *(dst++) = BitmapTypeCode::SINGLE64;
                encode_fixed64_le(reinterpret_cast<uint8_t*>(dst), _sv);
            }
            break;
        case SET:
            DCHECK(config::enable_set_in_bitmap_value);
            *dst = BitmapTypeCode::SET;
            ++dst;
            *dst = static_cast<uint8_t>(_set.size());
            ++dst;
            {
                // SET serialization does not guarantee a canonical value order. The old phmap-backed
                // SET order also depended on bucket state, so write the current inline order directly.
                //   TypeCode::SET(1 byte) | count(1 byte) | uint64 values in little-endian order.
                for (auto v : _set) {
                    encode_fixed64_le(reinterpret_cast<uint8_t*>(dst), v);
                    dst += sizeof(uint64_t);
                }
            }
            break;
        case BITMAP:
            _bitmap->write(dst, config::bitmap_serialize_version);
            break;
        }
    }

    // Deserialize a bitmap value from `src`.
    // Return false if `src` begins with unknown type code, true otherwise.
    // A BITMAP64 or BITMAP64_V2 whose map-size varint does not terminate throws
    // Exception(INTERNAL_ERROR). Column decode ignores a false return, so that
    // cell has to fail the scan instead of remaining in the column.
    bool deserialize(const char* src) { return _deserialize(src); }

    // Deserialize the first bitmap value from `src`, where `size` is the number of
    // bytes available to the reader. Never reads past `size`. Bytes left after a
    // complete bitmap are ignored. Returns false and leaves an empty bitmap if the
    // payload is malformed, has an unknown type code, is truncated, or holds
    // inconsistent roaring keys or containers. Throws Exception(MEM_ALLOC_FAILED) if
    // a well-formed payload cannot be allocated, including copying it into the result.
    // Always uses the bounded reader (`bounded = true`), even when `size == SIZE_MAX`,
    // so a mistaken length cannot silently fall back to the unbounded stored-bitmap path.
    // A null `src` is a malformed row for this sized reader. The check stays here, not in
    // `_deserialize`: unbounded `deserialize(src)` is the stored-column path, and
    // `DataTypeBitMap::deserialize` ignores the bool. Swallowing a null pointer there
    // would leave EMPTY in the column and the scan would return it as data. That path
    // still faults on `*src`.
    bool deserialize(const char* src, size_t size) {
        if (src == nullptr) {
            reset();
            return false;
        }
        try {
            if (_deserialize(src, nullptr, size, true)) {
                return true;
            }
        } catch (const Exception&) {
            reset();
            throw;
        } catch (const std::bad_alloc&) {
            // Bounded deserialization can allocate via std::make_shared, std::vector, or
            // std::map (BITMAP*, SET_V2, or SET when enable_set_in_bitmap_value is false).
            // Report ordinary new failures as MEM_ALLOC_FAILED so query execution catches
            // them as MEM_LIMIT_EXCEEDED instead of letting std::bad_alloc escape.
            reset();
            throw Exception(ErrorCode::MEM_ALLOC_FAILED, "failed to allocate bitmap");
        }
        reset();
        return false;
    }

    // Deserialize a bitmap value from `src` and return the consumed byte count, or 0 on failure.
    size_t deserialize_with_size(const char* src) {
        size_t consumed = 0;
        return _deserialize(src, &consumed) ? consumed : 0;
    }

private:
    // `bounded` selects the user-input reader: length checks, roaring validation, row-level
    // NULL for bad SET payloads, and VLOG_DEBUG on expected parse failures. Unbounded callers
    // (stored BITMAP columns) keep the historical LOG(ERROR) / INTERNAL_ERROR behavior and
    // skip the strict roaring content checks for compatibility and scan-path cost.
    bool _deserialize(const char* src, size_t* bytes_read = nullptr,
                      size_t max_bytes = std::numeric_limits<size_t>::max(), bool bounded = false) {
        reset();
        // Only deserialize(src, size) passes a finite max_bytes. Zero means that caller
        // has an empty buffer, which is a malformed row. Unbounded callers pass SIZE_MAX,
        // so this does not hide a null pointer on the stored-column path.
        if (max_bytes == 0) {
            return false;
        }
        switch (*src) {
        case BitmapTypeCode::EMPTY:
            _type = EMPTY;
            if (bytes_read != nullptr) {
                *bytes_read = 1;
            }
            break;
        case BitmapTypeCode::SINGLE32:
            if (max_bytes < 1 + sizeof(uint32_t)) {
                return false;
            }
            _type = SINGLE;
            _sv = decode_fixed32_le(reinterpret_cast<const uint8_t*>(src + 1));
            if (config::enable_set_in_bitmap_value) {
                _type = SET;
                _set.clear();
                _set.insert(_sv);
            }
            if (bytes_read != nullptr) {
                *bytes_read = 1 + sizeof(uint32_t);
            }
            break;
        case BitmapTypeCode::SINGLE64:
            if (max_bytes < 1 + sizeof(uint64_t)) {
                return false;
            }
            _type = SINGLE;
            _sv = decode_fixed64_le(reinterpret_cast<const uint8_t*>(src + 1));
            if (config::enable_set_in_bitmap_value) {
                _type = SET;
                _set.clear();
                _set.insert(_sv);
            }
            if (bytes_read != nullptr) {
                *bytes_read = 1 + sizeof(uint64_t);
            }
            break;
        case BitmapTypeCode::BITMAP32:
        case BitmapTypeCode::BITMAP64:
        case BitmapTypeCode::BITMAP32_V2:
        case BitmapTypeCode::BITMAP64_V2:
            _type = BITMAP;
            _is_shared = false;
            try {
                _bitmap = std::make_shared<detail::Roaring64Map>(
                        detail::Roaring64Map::read(src, bytes_read, max_bytes, bounded));
            } catch (const Exception&) {
                // read() may throw before _bitmap is assigned, while _type is already
                // BITMAP. reset() so the exception does not leave a null bitmap.
                // A stored BITMAP64 whose map size is ten 0x80 bytes takes this path.
                reset();
                throw;
            } catch (const std::runtime_error& e) {
                if (!bounded) {
                    LOG(ERROR) << "Decode roaring bitmap failed, " << e.what();
                } else {
                    VLOG_DEBUG << "Decode roaring bitmap failed, " << e.what();
                }
                return false;
            }
            break;
        case BitmapTypeCode::SET: {
            if (max_bytes < 2) {
                return false;
            }
            ++src;
            uint8_t count = *src;
            ++src;
            if (count > SET_TYPE_THRESHOLD) {
                // The bounded reader is given user input, so a bad count is a NULL row.
                // Exception(INTERNAL_ERROR) captures a stack trace and logs a warning.
                if (bounded) {
                    return false;
                }
                throw Exception(ErrorCode::INTERNAL_ERROR,
                                "bitmap value with incorrect set count, count: {}", count);
            }
            if (sizeof(uint64_t) * count > max_bytes - 2) {
                return false;
            }
            if (count == 0) {
                _type = EMPTY;
            } else {
                _type = SET;
                if (!_set.read(src, count)) {
                    if (bounded) {
                        return false;
                    }
                    throw Exception(ErrorCode::INTERNAL_ERROR,
                                    "bitmap value with duplicated set values, count: {}", count);
                }
                src += sizeof(uint64_t) * count;

                if (!config::enable_set_in_bitmap_value) {
                    _convert_set_to_bitmap();
                }
            }
            if (bytes_read != nullptr) {
                *bytes_read = 1 + sizeof(count) + sizeof(uint64_t) * count;
            }
            break;
        }
        case BitmapTypeCode::SET_V2: {
            if (max_bytes < 1 + sizeof(uint32_t)) {
                return false;
            }
            uint32_t size = decode_fixed32_le(reinterpret_cast<const uint8_t*>(src + 1));
            if (size > (max_bytes - 1 - sizeof(uint32_t)) / sizeof(uint64_t)) {
                return false;
            }
            src += sizeof(uint32_t) + 1;

            if (size == 0) {
                _type = EMPTY;
            } else if (!config::enable_set_in_bitmap_value || size > SET_TYPE_THRESHOLD) {
                _type = BITMAP;
                _prepare_bitmap_for_write();

                std::vector<uint64_t> values(size);
                decode_fixed64_le_array(values.data(), src, size);
                // bitmap_from_base64("CgIAAAAHAAAAAAAAAAcAAAAAAAAA") is SET_V2 {7, 7}.
                // Bounded SET already returns NULL for that pair. A SET_V2 copy of the
                // same pair must too, instead of keeping a single 7. Stored columns
                // still deduplicate: deserialize(src) of these bytes stays {7}.
                // Sort the decoded array in place: addMany does not need the original
                // order, and a second vector would add 8 bytes per member on every
                // valid large SET_V2 row.
                if (bounded) {
                    std::sort(values.begin(), values.end());
                    if (std::adjacent_find(values.begin(), values.end()) != values.end()) {
                        return false;
                    }
                }
                _bitmap->addMany(size, values.data());
                src += sizeof(uint64_t) * size;
            } else {
                _type = SET;
                // enable_set_in_bitmap_value keeps a two-value SET_V2 as a SET.
                // {7, 7} is the same malformed pair as above; only the stored reader merges it.
                if (bounded) {
                    if (!_set.read(src, size)) {
                        return false;
                    }
                } else {
                    _set.read(src, size, true);
                }
            }
            if (bytes_read != nullptr) {
                *bytes_read = 1 + sizeof(uint32_t) + sizeof(uint64_t) * size;
            }
            break;
        }
        default:
            if (!bounded) {
                LOG(ERROR) << "BitmapTypeCode invalid, should between: " << BitmapTypeCode::EMPTY
                           << " and " << BitmapTypeCode::BITMAP64 << " actual is "
                           << static_cast<int>(*src);
            } else {
                VLOG_DEBUG << "BitmapTypeCode invalid, actual is " << static_cast<int>(*src);
            }
            return false;
        }
        // Maintain the BitmapValue invariant that an empty bitmap always uses _type == EMPTY.
        // Payloads such as BITMAP64(map_size=0), a 0-container BITMAP32, or an empty
        // native flat-array BITMAP32_V2 would otherwise leave _type == BITMAP with 0 values,
        // breaking empty() and min()/max().
        if ((_type == SET && _set.empty()) || (_type == BITMAP && _bitmap->isEmpty())) {
            reset();
        }
        return true;
    }

public:
    int64_t minimum() const {
        switch (_type) {
        case SINGLE:
            return _sv;
        case BITMAP:
            return _bitmap->minimum();
        case SET:
            return _min_in_set();
        default:
            return 0;
        }
    }

    // TODO limit string size to avoid OOM
    std::string to_string() const {
        std::stringstream ss;
        switch (_type) {
        case EMPTY:
            break;
        case SINGLE:
            ss << _sv;
            break;
        case BITMAP: {
            struct IterCtx {
                std::stringstream* ss = nullptr;
                bool first = true;
            } iter_ctx;
            iter_ctx.ss = &ss;

            _bitmap->iterate(
                    [](uint64_t value, void* c) -> bool {
                        auto ctx = reinterpret_cast<IterCtx*>(c);
                        if (ctx->first) {
                            ctx->first = false;
                        } else {
                            (*ctx->ss) << ",";
                        }
                        (*ctx->ss) << value;
                        return true;
                    },
                    &iter_ctx);
            break;
        }
        case SET: {
            struct IterCtx {
                std::stringstream* ss = nullptr;
                bool first = true;
            } iter_ctx;
            iter_ctx.ss = &ss;

            std::array<uint64_t, SET_TYPE_THRESHOLD> values {};
            _set.copy_to_sorted(values.data());

            for (size_t i = 0; i < _set.size(); ++i) {
                auto v = values[i];
                if (iter_ctx.first) {
                    iter_ctx.first = false;
                } else {
                    (*iter_ctx.ss) << ",";
                }
                (*iter_ctx.ss) << v;
            }
            break;
        }
        }
        return ss.str();
    }

    int64_t maximum() const {
        switch (_type) {
        case SINGLE:
            return _sv;
        case BITMAP:
            return _bitmap->maximum();
        case SET:
            return _max_in_set();
        default:
            return 0;
        }
    }

    uint64_t max(bool* empty) const {
        return min_or_max(empty, [&]() { return maximum(); });
    }

    uint64_t min(bool* empty) const {
        return min_or_max(empty, [&]() { return minimum(); });
    }

    uint64_t _min_in_set() const {
        DCHECK_EQ(_type, SET);
        return *std::min_element(_set.begin(), _set.end());
    }

    uint64_t _max_in_set() const {
        DCHECK_EQ(_type, SET);
        return *std::max_element(_set.begin(), _set.end());
    }

    bool empty() const { return _type == EMPTY; }

    /**
     * Return new set with specified range (not include the range_end)
     */
    int64_t sub_range(const int64_t& range_start, const int64_t& range_end,
                      BitmapValue* ret_bitmap) const {
        switch (_type) {
        case EMPTY:
            return 0;
        case SINGLE: {
            //only single value, so _sv must in [range_start,range_end)
            if (range_start <= _sv && _sv < range_end) {
                ret_bitmap->add(_sv);
                return 1;
            } else {
                return 0;
            }
        }
        case BITMAP: {
            int64_t count = 0;
            for (auto it = _bitmap->begin(); it != _bitmap->end(); ++it) {
                if (*it < range_start) {
                    continue;
                }
                if (*it < range_end) {
                    ret_bitmap->add(*it);
                    ++count;
                } else {
                    break;
                }
            }
            return count;
        }
        case SET: {
            int64_t count = 0;
            for (size_t i = 0; i < _set.size(); ++i) {
                uint64_t v = _set[i];
                if (v >= range_start && v < range_end) {
                    ret_bitmap->add(v);
                    ++count;
                }
            }
            return count;
        }
        }
        return 0;
    }

    /**
     * Return new set with specified start and limit
     * @param range_start the start value for the range
     * @param cardinality_limit the length of the subset
     * @return the real count for subset, maybe less than cardinality_limit
     */
    int64_t sub_limit(const int64_t& range_start, const int64_t& cardinality_limit,
                      BitmapValue* ret_bitmap) const {
        if (cardinality_limit <= 0) {
            return 0;
        }
        switch (_type) {
        case EMPTY:
            return 0;
        case SINGLE: {
            // Only single value, so range_start must be less than or equal to _sv.
            if (range_start > _sv) {
                return 0;
            } else {
                ret_bitmap->add(_sv);
                return 1;
            }
        }
        case BITMAP: {
            int64_t count = 0;
            for (auto it = _bitmap->begin(); it != _bitmap->end(); ++it) {
                if (*it < range_start) {
                    continue;
                }
                if (count < cardinality_limit) {
                    ret_bitmap->add(*it);
                    ++count;
                } else {
                    break;
                }
            }
            return count;
        }
        case SET: {
            std::array<uint64_t, SET_TYPE_THRESHOLD> values {};
            size_t count = 0;
            for (size_t i = 0; i < _set.size(); ++i) {
                auto v = _set[i];
                if (v < range_start) {
                    continue;
                }
                values[count++] = v;
            }

            const auto output_count = std::min(count, static_cast<size_t>(cardinality_limit));
            if (output_count == 0) {
                return 0;
            }
            if (output_count < count) {
                std::nth_element(values.begin(), values.begin() + output_count,
                                 values.begin() + count);
            }
            ret_bitmap->add_many(values.data(), output_count);
            return output_count;
        }
        }
        return 0;
    }

    /**
     * Returns the bitmap elements, starting from the offset position.
     * The number of returned elements is limited by the cardinality_limit parameter.
     * Analog of the substring string function, but for bitmap.
     */
    int64_t offset_limit(const int64_t& offset, const int64_t& limit,
                         BitmapValue* ret_bitmap) const {
        if (limit <= 0) {
            return 0;
        }

        switch (_type) {
        case EMPTY:
            return 0;
        case SINGLE: {
            //only single value, so offset must start 0 or -1
            if (offset == 0 || offset == -1) {
                ret_bitmap->add(_sv);
                return 1;
            } else {
                return 0;
            }
        }
        default:
            break;
        }
        if (_type == BITMAP) {
            if (std::abs(offset) > _bitmap->cardinality()) {
                return 0;
            }
            int64_t abs_offset = offset;
            if (offset < 0) {
                abs_offset = _bitmap->cardinality() + offset;
            }

            int64_t count = 0;
            int64_t offset_count = 0;
            auto it = _bitmap->begin();
            for (; it != _bitmap->end() && offset_count < abs_offset; ++it) {
                ++offset_count;
            }
            for (; it != _bitmap->end() && count < limit; ++it, ++count) {
                ret_bitmap->add(*it);
            }
            return count;
        } else {
            if (std::abs(offset) > _set.size() || limit <= 0) {
                return 0;
            }

            int64_t abs_offset = offset;
            if (offset < 0) {
                abs_offset = _set.size() + offset;
            }
            if (abs_offset >= _set.size()) {
                return 0;
            }

            std::array<uint64_t, SET_TYPE_THRESHOLD> values {};
            memcpy(values.data(), _set.data(), sizeof(uint64_t) * _set.size());

            const auto start = static_cast<size_t>(abs_offset);
            const auto end = std::min(_set.size(), start + static_cast<size_t>(limit));
            if (end == start) {
                return 0;
            }

            if (end < _set.size()) {
                std::nth_element(values.begin(), values.begin() + end,
                                 values.begin() + _set.size());
            }
            if (start > 0) {
                std::nth_element(values.begin(), values.begin() + start, values.begin() + end);
            }
            ret_bitmap->add_many(values.data() + start, end - start);
            return end - start;
        }
    }

    //for function bitmap_to_array
    void to_array(PaddedPODArray<int64_t>& data) const {
        switch (_type) {
        case EMPTY:
            break;
        case SINGLE: {
            data.emplace_back(_sv);
            break;
        }
        case BITMAP: {
            const auto old_size = data.size();
            const auto cardinality = _bitmap->cardinality();
            data.resize(old_size + cardinality);
            _bitmap->toUint64Array(reinterpret_cast<uint64_t*>(data.data() + old_size));
            break;
        }
        case SET: {
            std::array<uint64_t, SET_TYPE_THRESHOLD> values {};
            _set.copy_to_sorted(values.data());
            for (size_t i = 0; i < _set.size(); ++i) {
                data.emplace_back(values[i]);
            }
            break;
        }
        }
    }

    void reset() {
        _type = EMPTY;
        _sv = 0;
        _set.clear();
        _is_shared = false;
        _bitmap = nullptr;
    }
    // Implement an iterator for convenience
    friend class BitmapValueIterator;
    typedef BitmapValueIterator b_iterator;

    b_iterator begin() const;
    b_iterator end() const;

private:
    void _convert_to_smaller_type() {
        if (_type == BITMAP) {
            uint64_t c = _bitmap->cardinality();
            if (config::enable_set_in_bitmap_value && c > SET_TYPE_THRESHOLD) {
                return;
            } else if (c > 1) {
                return;
            }
            if (c == 0) {
                _type = EMPTY;
            } else if (c == 1 && !config::enable_set_in_bitmap_value) {
                _type = SINGLE;
                _sv = _bitmap->minimum();
            } else {
                _type = SET;
                _set.clear();
                for (auto v : *_bitmap) {
                    _set.insert(v);
                }
            }
            _bitmap.reset();
        } else if (_type == SET) {
            if (_set.size() == 1 && !config::enable_set_in_bitmap_value) {
                _type = SINGLE;
                _sv = *_set.begin();
                _set.clear();
            } else if (_set.empty()) {
                _type = EMPTY;
            }
        }
    }

    uint64_t min_or_max(bool* empty, std::function<uint64_t()> func) const {
        bool is_empty = false;
        uint64_t result = 0;
        switch (_type) {
        case SINGLE:
            result = _sv;
            break;
        case BITMAP:
        case SET:
            result = func();
            break;
        default:
            is_empty = true;
        }
        if (empty) {
            *empty = is_empty;
        }
        return result;
    }

    void _prepare_bitmap_for_write() const {
        if (!_bitmap) {
            _bitmap = std::make_shared<detail::Roaring64Map>();
            _is_shared = false;
            return;
        }

        if (!_is_shared) {
            // the state is not shared, not need to check use count any more
            return;
        }

        if (_bitmap.use_count() > 1) {
            auto new_one = std::make_shared<detail::Roaring64Map>();
            *new_one = *_bitmap;
            _bitmap = new_one;
        }
        _is_shared = false;
    }

    // Promote the current SET payload to roaring. Use this only when the caller has already
    // decided SET is no longer the right representation, for example add() detects a new value
    // cannot fit in the inline set, or an operation intentionally switches to roaring first.
    void _convert_set_to_bitmap() {
        _prepare_bitmap_for_write();
        _bitmap->addMany(_set.size(), _set.data());
        _type = BITMAP;
        _set.clear();
    }

    enum BitmapDataType {
        EMPTY = 0,
        SINGLE = 1, // single element
        BITMAP = 2, // more than one elements
        SET = 3     // elements count less or equal than 32
    };
    uint64_t _sv = 0; // store the single value when _type == SINGLE
    // !FIXME: We should rethink the logic about _bitmap and _is_shared
    mutable std::shared_ptr<detail::Roaring64Map> _bitmap; // used when _type == BITMAP
    BitmapSmallSet _set;
    BitmapDataType _type {EMPTY};
    // Indicate whether the state is shared among multi BitmapValue object
    mutable bool _is_shared = true;
    static constexpr uint64_t SET_TYPE_THRESHOLD = 32;
};

// A simple implement of bitmap value iterator(Read only)
// Usage:
//  BitmapValueIterator iter = bitmap_value.begin();
//  BitmapValueIterator end = bitmap_value.end();
//  for (; iter != end(); ++iter) {
//      uint64_t v = *iter;
//      ... do something with "v" ...
//  }
class BitmapValueIterator {
public:
    BitmapValueIterator(const BitmapValue& bitmap, bool end = false) : _bitmap(bitmap), _end(end) {
        switch (_bitmap._type) {
        case BitmapValue::BitmapDataType::EMPTY:
            _end = true;
            break;
        case BitmapValue::BitmapDataType::SINGLE:
            _sv = _bitmap._sv;
            break;
        case BitmapValue::BitmapDataType::BITMAP:
            _iter = new detail::Roaring64MapSetBitForwardIterator(*_bitmap._bitmap, _end);
            break;
        case BitmapValue::BitmapDataType::SET:
            _set_iter = _end ? _bitmap._set.end() : _bitmap._set.begin();
            break;
        default:
            CHECK(false) << _bitmap._type;
        }
    }

    BitmapValueIterator(const BitmapValueIterator& other)
            : _bitmap(other._bitmap), _sv(other._sv), _end(other._end) {
        _iter = other._iter ? new detail::Roaring64MapSetBitForwardIterator(*other._iter) : nullptr;
        if (_bitmap._type == BitmapValue::BitmapDataType::SET) {
            _set_iter = other._set_iter;
        }
    }

    ~BitmapValueIterator() {
        if (_iter != nullptr) {
            delete _iter;
            _iter = nullptr;
        }
    }

    uint64_t operator*() const {
        CHECK(!_end) << "should not get value of end iterator";
        switch (_bitmap._type) {
        case BitmapValue::BitmapDataType::SINGLE:
            return _sv;
        case BitmapValue::BitmapDataType::BITMAP:
            return *(*_iter);
        case BitmapValue::BitmapDataType::SET: {
            return *_set_iter;
        }
        default:
            CHECK(false) << _bitmap._type;
        }
        return 0;
    }

    BitmapValueIterator& operator++() { // ++i, must returned inc. value
        CHECK(!_end) << "should not forward when iterator ends";
        switch (_bitmap._type) {
        case BitmapValue::BitmapDataType::SINGLE:
            _end = true;
            break;
        case BitmapValue::BitmapDataType::BITMAP:
            ++(*_iter);
            break;
        case BitmapValue::BitmapDataType::SET:
            ++_set_iter;
            break;
        default:
            CHECK(false) << _bitmap._type;
        }
        return *this;
    }

    BitmapValueIterator operator++(int) { // i++, must return orig. value
        CHECK(!_end) << "should not forward when iterator ends";
        BitmapValueIterator orig(*this);
        switch (_bitmap._type) {
        case BitmapValue::BitmapDataType::SINGLE:
            _end = true;
            break;
        case BitmapValue::BitmapDataType::BITMAP:
            ++(*_iter);
            break;
        case BitmapValue::BitmapDataType::SET:
            ++_set_iter;
            break;
        default:
            CHECK(false) << _bitmap._type;
        }
        return orig;
    }

    bool operator==(const BitmapValueIterator& other) const {
        if (_end && other._end) {
            return true;
        }

        switch (_bitmap._type) {
        case BitmapValue::BitmapDataType::EMPTY:
            return other._bitmap._type == BitmapValue::BitmapDataType::EMPTY;
        case BitmapValue::BitmapDataType::SINGLE:
            return _end == other._end && _sv == other._sv;
        case BitmapValue::BitmapDataType::BITMAP:
            return *_iter == *(other._iter);
        case BitmapValue::BitmapDataType::SET:
            return _set_iter == other._set_iter;
        default:
            CHECK(false) << _bitmap._type;
        }
        return false;
    }

    bool operator!=(const BitmapValueIterator& other) const { return !(*this == other); }

private:
    const BitmapValue& _bitmap;
    detail::Roaring64MapSetBitForwardIterator* _iter = nullptr;
    BitmapSmallSet::const_iterator _set_iter;
    uint64_t _sv = 0;
    bool _end = false;
};

inline BitmapValueIterator BitmapValue::begin() const {
    return {*this};
}

inline BitmapValueIterator BitmapValue::end() const {
    return {*this, true};
}

} // namespace doris
