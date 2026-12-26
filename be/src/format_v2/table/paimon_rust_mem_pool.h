#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>

#include "common/status.h"

struct paimon_resource_context;

namespace doris {
class MemTrackerLimiter;
}

namespace doris::format::paimon {

class PaimonRustMemPool {
public:
    static Status create_resource_context(std::shared_ptr<MemTrackerLimiter> tracker,
                                          paimon_resource_context** context);

private:
    explicit PaimonRustMemPool(std::shared_ptr<MemTrackerLimiter> tracker);
    static int32_t try_reserve(void* user_data, size_t bytes) noexcept;
    static void release(void* user_data, size_t bytes) noexcept;
    static void destroy(void* user_data) noexcept;

    std::shared_ptr<MemTrackerLimiter> _tracker;
};

} // namespace doris::format::paimon
