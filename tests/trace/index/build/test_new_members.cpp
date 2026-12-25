// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/trace/index/build/new_members.h>
#include <dftracer/utils/trace/index/gzip/gzip_member_scanner.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_runtime.h>
#include <testing_utilities.h>

#include <cstdint>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::index;

namespace {

// Ten bytes that look like a gzip header. The text after them is no deflate
// data, so no member opens there.
constexpr dstd::StringView FALSE_HEADER("\x1f\x8b\x08\0\0\0\0\0\0\xff", 10);

// A gzip member that stores `text` as it is.
dstd::String member_of(dstd::PathView dir, dstd::StringView text) {
    return dftu_utils_test::read_text(
        dftu_utils_test::write_stored_gz_trace(dir / "member.gz", text));
}

std::uint64_t members_end(dstd::PathView dir, dstd::StringView bytes,
                          std::uint64_t from) {
    const dstd::Path path = dir / "file.gz";
    {
        dftu_utils_test::FileOut out(path);
        out << bytes;
    }
    const auto file = dftu_utils_test::ok(dstd::File::open(path, {}));
    return dftu_utils_test::ok(
        dftu_utils_test::run_here(build::find_new_members_end(
            file.native_handle(), from, bytes.size(), false)));
}

}  // namespace

TEST_SUITE("NewMembers") {
    // The search goes from the back, so it meets the false header before the
    // header of the member that it is in.
    TEST_CASE("a false header inside the last member hides no member") {
        dftu_utils_test::TestEnvironment env(10);
        REQUIRE(gzip::gzip_header_looks_valid(
            reinterpret_cast<const unsigned char*>(FALSE_HEADER.data())));
        const dstd::String text = dstd::String(1000, 'a') +
                                  dstd::String(FALSE_HEADER) +
                                  dstd::String(1000, 'b');
        const dstd::String first = member_of(env.dir(), "first\n");
        const dstd::String last = member_of(env.dir(), text);
        REQUIRE(dstd::StringView(last).rfind(FALSE_HEADER) > 0);
        const dstd::String whole = first + last;
        CHECK(members_end(env.dir(), whole, 0) == whole.size());
        CHECK(members_end(env.dir(), whole, first.size()) == whole.size());

        // A writer may still be at the member after it, which has a false
        // header of its own.
        for (const std::size_t cut : {std::size_t{12}, std::size_t{500},
                                      last.size() - 500, last.size() - 1}) {
            CAPTURE(cut);
            CHECK(members_end(env.dir(), whole + last.substr(0, cut), 0) ==
                  whole.size());
        }
        dstd::StringView cropped(last);
        cropped.remove_suffix(1);
        CHECK(members_end(env.dir(), cropped, 0) == 0);
    }
}
