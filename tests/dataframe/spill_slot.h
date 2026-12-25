// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DATAFRAME_SPILL_SLOT_H
#define DFTRACER_UTILS_TESTS_DATAFRAME_SPILL_SLOT_H

#include <dftracer/utils/memory/detail/manager.h>

#include <cstddef>

namespace dftracer::utils::dataframe::test_types {

/// The bytes that the spill files of this process hold now.
inline std::size_t spill_slot_bytes() {
    std::size_t total = 0;
    for (const memory::detail::ExternalStats& e :
         memory::detail::external_stats())
        if (e.name == "spill") total += e.bytes;
    return total;
}

}  // namespace dftracer::utils::dataframe::test_types

#endif  // DFTRACER_UTILS_TESTS_DATAFRAME_SPILL_SLOT_H
