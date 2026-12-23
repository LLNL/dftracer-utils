// SPDX-License-Identifier: MIT
#include <dftracer/utils/memory/detail/manager.h>

namespace {

// Does for a sanitizer build what init() of global_new.cpp does. The manager
// registers the exit check when it is made, so it is made before any static
// that owns blocks; priority 101 runs before the executable's constructors, so
// the check runs after its static destructors.
[[gnu::constructor(101)]] void init() {
    (void)dftracer::utils::memory::detail::Manager::get();
    dftracer::utils::memory::detail::rearm_exit_check();
}

}  // namespace
