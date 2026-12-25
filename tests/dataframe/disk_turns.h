// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DATAFRAME_DISK_TURNS_H
#define DFTRACER_UTILS_TESTS_DATAFRAME_DISK_TURNS_H

#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/ops/group_by.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/settings.h>

#include <cstdint>

namespace dftracer::utils::dataframe::test_types {

// Picks the refused rooms of a cap sweep that go through disk: every one, and
// under Valgrind, where a disk run takes minutes, the 1st alone since the last
// fold in memory.
class DiskTurns {
   public:
    // Runs `op(disk)`, where `disk` says whether a refusal may go to disk.
    template <class Op>
    dstd::Result<DataFrame> run(Op&& op) {
        const std::uint64_t before = ops::group_columns_runs();
        dstd::Result<DataFrame> result = op(takes_disk());
        const bool folded = result && ops::group_columns_runs() == before;
        refused_ = folded ? 0 : refused_ + 1;
        return result;
    }

   private:
    bool takes_disk() const {
        // The system heap of the sanitizer builds lets a disk run start in
        // rooms where it needs minutes.
        if (memory::detail::active_backend() == memory::Backend::System)
            return false;
#ifdef DFTRACER_UTILS_VALGRIND_MODE
        return refused_ == 0;
#else
        return true;
#endif
    }

    std::uint64_t refused_ = 0;
};

}  // namespace dftracer::utils::dataframe::test_types

#endif  // DFTRACER_UTILS_TESTS_DATAFRAME_DISK_TURNS_H
