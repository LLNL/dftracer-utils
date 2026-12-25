// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/compress/zng_stream.h>
#include <dftracer/utils/runtime/io/io.h>
#include <dftracer/utils/trace/index/build/new_members.h>
#include <dftracer/utils/trace/index/gzip/gzip_member_scanner.h>
#include <zlib-ng.h>

#include <algorithm>

namespace dftracer::utils::trace::index::build {

namespace {

constexpr std::size_t CHUNK = std::size_t{1} << 20;
// A writer may pad between members with a short run of zeros.
constexpr std::size_t MAX_PADDING = 32;

/// The end of the whole member at `offset`, its CRC checked. Nullopt when it
/// is short or bad. An error on a read failure.
coro::CoroTask<dstd::Result<dstd::Optional<std::uint64_t>>> whole_member_end(
    int fd, std::uint64_t offset, std::uint64_t file_size) {
    zng_stream zs{};
    // 31: a gzip wrapper, whose trailer inflate checks.
    if (fileio::compress::open_inflate_stream(zs, 31) != Z_OK) {
        co_return common::make_error(common::ErrorCode::Compression,
                                     "failed to allocate inflate state");
    }
    struct End {
        zng_stream* zs;
        ~End() { fileio::compress::close_inflate_stream(*zs); }
    } end{&zs};
    const auto in = dstd::make_unique_for_overwrite<unsigned char[]>(CHUNK);
    const auto out = dstd::make_unique_for_overwrite<unsigned char[]>(CHUNK);
    std::uint64_t pos = offset;
    while (pos < file_size) {
        const std::size_t want = static_cast<std::size_t>(
            std::min<std::uint64_t>(CHUNK, file_size - pos));
        const ssize_t got =
            co_await runtime::io::pread(fd, in.get(), want, pos);
        if (got < 0) {
            co_return common::make_error(common::ErrorCode::Io,
                                         "cannot read a trace member");
        }
        if (got == 0) co_return dstd::Optional<std::uint64_t>{};
        pos += static_cast<std::uint64_t>(got);
        zs.next_in = in.get();
        zs.avail_in = static_cast<std::uint32_t>(got);
        do {
            zs.next_out = out.get();
            zs.avail_out = static_cast<std::uint32_t>(CHUNK);
            const int rc = fileio::compress::run_inflate_stream(zs, Z_NO_FLUSH);
            if (rc == Z_STREAM_END)
                co_return dstd::Optional<std::uint64_t>(pos - zs.avail_in);
            if (rc != Z_OK && rc != Z_BUF_ERROR)
                co_return dstd::Optional<std::uint64_t>{};
        } while (zs.avail_in > 0 || zs.avail_out == 0);
    }
    co_return dstd::Optional<std::uint64_t>{};
}

/// The first offset at or after `offset` that is not padding.
coro::CoroTask<std::uint64_t> skip_padding(int fd, std::uint64_t offset,
                                           std::uint64_t file_size) {
    unsigned char buf[MAX_PADDING];
    const std::size_t want = static_cast<std::size_t>(
        std::min<std::uint64_t>(MAX_PADDING, file_size - offset));
    const ssize_t got = co_await runtime::io::pread(fd, buf, want, offset);
    if (got <= 0) co_return offset;
    std::size_t zeros = 0;
    while (zeros < static_cast<std::size_t>(got) && buf[zeros] == 0) ++zeros;
    // A longer run is a hole, which the next member check reports.
    co_return zeros == static_cast<std::size_t>(got) &&
            static_cast<std::size_t>(got) == MAX_PADDING
        ? offset
        : offset + zeros;
}

coro::CoroTask<dstd::Result<std::uint64_t>> walk_members(
    int fd, std::uint64_t from, std::uint64_t file_size) {
    std::uint64_t whole_end = from;
    std::uint64_t at = from;
    while (at < file_size) {
        const auto walked = co_await whole_member_end(fd, at, file_size);
        if (!walked) co_return walked.error();
        const dstd::Optional<std::uint64_t> end = *walked;
        if (!end) break;
        whole_end = *end;
        at = co_await skip_padding(fd, whole_end, file_size);
    }
    co_return whole_end;
}

constexpr std::size_t HEADER_BYTES = 10;

/// The last offset in [from, limit) that a gzip header may start at, read from
/// the back, so the bytes before it stay unread. Nullopt when there is none or
/// the file is shorter now. `buf` holds CHUNK + HEADER_BYTES bytes. An error on
/// a read failure.
coro::CoroTask<dstd::Result<dstd::Optional<std::uint64_t>>> last_header(
    int fd, std::uint64_t from, std::uint64_t limit, std::uint64_t file_size,
    unsigned char* buf) {
    while (limit > from) {
        const std::uint64_t begin = limit - from > CHUNK ? limit - CHUNK : from;
        const std::size_t want = static_cast<std::size_t>(
            std::min(limit + HEADER_BYTES - 1, file_size) - begin);
        for (std::size_t have = 0; have < want;) {
            const ssize_t got = co_await runtime::io::pread(
                fd, buf + have, want - have, begin + have);
            if (got < 0) {
                co_return common::make_error(common::ErrorCode::Io,
                                             "cannot read a trace member");
            }
            if (got == 0) co_return dstd::Optional<std::uint64_t>{};
            have += static_cast<std::size_t>(got);
        }
        std::size_t at = want < HEADER_BYTES ? 0 : want - HEADER_BYTES + 1;
        while (at-- > 0)
            if (gzip::gzip_header_looks_valid(buf + at))
                co_return dstd::Optional<std::uint64_t>(begin + at);
        limit = begin;
    }
    co_return dstd::Optional<std::uint64_t>{};
}

}  // namespace

coro::CoroTask<dstd::Result<std::uint64_t>> find_new_members_end(
    int fd, std::uint64_t from, std::uint64_t file_size, bool walk) {
    if (walk) co_return co_await walk_members(fd, from, file_size);
    const auto buf =
        dstd::make_unique_for_overwrite<unsigned char[]>(CHUNK + HEADER_BYTES);
    const auto opens = co_await last_header(
        fd, from, std::min(from + 1, file_size), file_size, buf.get());
    if (!opens) co_return opens.error();
    // Not every writer's header looks valid. The walk needs none to.
    if (!opens->has_value())
        co_return co_await walk_members(fd, from, file_size);
    std::uint64_t cut = file_size;
    while (cut > from) {
        const auto last =
            co_await last_header(fd, from, cut, file_size, buf.get());
        if (!last) co_return last.error();
        if (!last->has_value()) break;
        const std::uint64_t at = **last;
        // Past `cut`: the header there may be false and inside this member.
        const auto proven = co_await whole_member_end(fd, at, file_size);
        if (!proven) co_return proven.error();
        const dstd::Optional<std::uint64_t> end = *proven;
        if (end) co_return *end;
        // Short, or a false header inside the member before it.
        cut = at;
    }
    co_return from;
}

coro::CoroTask<dstd::Result<dstd::Optional<std::uint64_t>>>
find_member_after_hole(int fd, std::uint64_t from, std::uint64_t file_size) {
    dstd::Vector<gzip::GzipMember> candidates;
    const bool scanned = co_await gzip::enumerate_gzip_member_candidates(
        fd, file_size, candidates, from);
    if (!scanned || candidates.empty() || candidates.front().c_offset == from)
        co_return dstd::Optional<std::uint64_t>{};
    for (const gzip::GzipMember& candidate : candidates) {
        const auto proven =
            co_await whole_member_end(fd, candidate.c_offset, file_size);
        if (!proven) co_return proven.error();
        if (*proven)
            co_return dstd::Optional<std::uint64_t>(candidate.c_offset);
    }
    co_return dstd::Optional<std::uint64_t>{};
}

}  // namespace dftracer::utils::trace::index::build
