// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DATAFRAME_HEAP_ROOM_H
#define DFTRACER_UTILS_TESTS_DATAFRAME_HEAP_ROOM_H

#include <dataframe/cap_guard.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/runtime/runtime.h>

#include <cstddef>

// The bytes on the heap before a cap is set. The first runtime of the process
// comes first: it sets the memory configuration, which would drop a cap, and
// counts its threads into the room that a cap keeps back.
inline std::size_t heap_base() {
    dftracer::utils::default_runtime();
    dftracer::utils::memory::detail::trim(
        dftracer::utils::memory::detail::Mode::All);
    return dftracer::utils::memory::detail::backed_total();
}

// The hard cap that leaves data `room` bytes past the heap base.
inline std::size_t cap_with(std::size_t room) {
    return cap_for(heap_base() + room);
}

#endif  // DFTRACER_UTILS_TESTS_DATAFRAME_HEAP_ROOM_H
