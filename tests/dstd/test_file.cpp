// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/file_buffer.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/temp_dir.h>
#include <dftracer/utils/dstd/temp_file.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <testing_utilities.h>

#include <cerrno>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <utility>

using namespace dftracer::utils;

namespace {

dstd::Path in(const dftu_utils_test::ScopedTestDir& dir,
              dstd::StringView name) {
    return dstd::Path(dir.file(name));
}

dstd::OpenOptions options(dstd::Access access, dstd::Creation creation) {
    dstd::OpenOptions o;
    o.access = access;
    o.creation = creation;
    return o;
}

/// Creates the file "a.bin" in @p dir, open with @p access.
dstd::Result<dstd::File> new_file(const dftu_utils_test::ScopedTestDir& dir,
                                  dstd::Access access) {
    auto f = dstd::File::open(in(dir, "a.bin"),
                              options(access, dstd::Creation::AlwaysNew));
    REQUIRE(f);
    return f;
}

/// Creates the file "a.bin" in @p dir for reading and writing, holding
/// @p content.
dstd::Result<dstd::File> new_file_with(
    const dftu_utils_test::ScopedTestDir& dir, dstd::StringView content) {
    auto f = new_file(dir, dstd::Access::ReadWrite);
    REQUIRE(f->write_all_at(0, dstd::ByteView(content.data(), content.size())));
    return f;
}

/// Checks that @p path, which does not exist, cannot be opened this way.
void check_not_found(const dstd::Path& path, dstd::Access access,
                     dstd::Creation creation) {
    INFO(static_cast<int>(creation));
    auto opened = dstd::File::open(path, options(access, creation));
    REQUIRE_FALSE(opened);
    CHECK(opened.error().is(dstd::Condition::NotFound));
}

/// Opens @p path twice with @p access, creating it when it is missing.
struct TwoHandles {
    TwoHandles(const dstd::Path& path, dstd::Access access)
        : a(dstd::File::open(path, options(access, dstd::Creation::IfNeeded))),
          b(dstd::File::open(path, options(access, dstd::Creation::IfNeeded))) {
        REQUIRE(a);
        REQUIRE(b);
    }

    dstd::Result<dstd::File> a;
    dstd::Result<dstd::File> b;
};

}  // namespace

TEST_CASE("bytes written at an offset read back at that offset") {
    dftu_utils_test::ScopedTestDir dir("dstd_file_roundtrip");
    auto f = new_file(dir, dstd::Access::ReadWrite);
    REQUIRE(f->write_all_at(0, dstd::ByteView("hello world", 11)));
    REQUIRE(f->write_all_at(6, dstd::ByteView("there", 5)));
    CHECK(f->size().value() == 11);

    dstd::Vector<std::uint8_t> out(5);
    REQUIRE(f->read_exact_at(6, out));
    CHECK(dstd::String(out.begin(), out.end()) == "there");
    REQUIRE(f->read_exact_at(0, out));
    CHECK(dstd::String(out.begin(), out.end()) == "hello");
}

TEST_CASE("a read at the end returns 0 and an exact read fails") {
    dftu_utils_test::ScopedTestDir dir("dstd_file_eof");
    auto f = new_file_with(dir, "abc");

    dstd::Vector<std::uint8_t> out(8);
    auto n = f->read_at(1, out);
    REQUIRE(n);
    CHECK(*n == 2);
    CHECK(f->read_at(3, out).value() == 0);
    auto exact = f->read_exact_at(0, out);
    REQUIRE_FALSE(exact);
    CHECK(exact.error().is(dstd::Condition::Io));
}

TEST_CASE("a write past the end fills the gap with zeros") {
    dftu_utils_test::ScopedTestDir dir("dstd_file_gap");
    auto f = new_file(dir, dstd::Access::ReadWrite);
    REQUIRE(f->write_all_at(4, dstd::ByteView("x", 1)));
    dstd::Vector<std::uint8_t> out(5);
    REQUIRE(f->read_exact_at(0, out));
    CHECK(out == dstd::Vector<std::uint8_t>{0, 0, 0, 0, 'x'});

    REQUIRE(f->resize(2));
    CHECK(f->size().value() == 2);
    REQUIRE(f->resize(3));
    REQUIRE(f->read_exact_at(0, dstd::Span<std::uint8_t>(out.data(), 3)));
    CHECK(out[2] == 0);
    REQUIRE(f->sync(dstd::SyncMode::Data));
    REQUIRE(f->sync(dstd::SyncMode::All));
}

TEST_CASE("creation rules decide whether open succeeds") {
    dftu_utils_test::ScopedTestDir dir("dstd_file_creation");
    const auto path = in(dir, "a.bin");

    check_not_found(path, dstd::Access::Read, dstd::Creation::OpenExisting);
    check_not_found(path, dstd::Access::Write,
                    dstd::Creation::TruncateExisting);

    auto created = dstd::File::open(
        path, options(dstd::Access::Write, dstd::Creation::OnlyIfNew));
    REQUIRE(created);
    REQUIRE(created->write_all_at(0, dstd::ByteView("abc", 3)));
    REQUIRE(created->close());

    CHECK_FALSE(dstd::File::open(
        path, options(dstd::Access::Write, dstd::Creation::OnlyIfNew)));
    auto kept = dstd::File::open(
        path, options(dstd::Access::Write, dstd::Creation::IfNeeded));
    REQUIRE(kept);
    CHECK(kept->size().value() == 3);
    auto cut = dstd::File::open(
        path, options(dstd::Access::Write, dstd::Creation::TruncateExisting));
    REQUIRE(cut);
    CHECK(cut->size().value() == 0);
}

TEST_CASE("read access cannot create or truncate") {
    dftu_utils_test::ScopedTestDir dir("dstd_file_read_create");
    auto f = dstd::File::open(
        in(dir, "a.bin"),
        options(dstd::Access::Read, dstd::Creation::AlwaysNew));
    REQUIRE_FALSE(f);
    CHECK(f.error().is(dstd::Condition::InvalidArgument));
    CHECK_FALSE(dstd::fs::exists(in(dir, "a.bin")).value());
}

TEST_CASE("close is idempotent and a moved-from file is closed") {
    dftu_utils_test::ScopedTestDir dir("dstd_file_close");
    auto f = new_file(dir, dstd::Access::Write);
    dstd::File moved = std::move(*f);
    CHECK_FALSE(f->is_open());
    CHECK(moved.is_open());
    REQUIRE(moved.close());
    CHECK_FALSE(moved.is_open());
    CHECK(moved.close());
}

TEST_CASE("append writes at the end whatever the other handles do") {
    dftu_utils_test::ScopedTestDir dir("dstd_file_append");
    const auto path = in(dir, "log.bin");
    TwoHandles open(path, dstd::Access::Append);
    auto& [a, b] = open;
    CHECK(a->append(dstd::ByteView("one,", 4)).value() == 4);
    CHECK(b->append(dstd::ByteView("two,", 4)).value() == 4);
    CHECK(a->append(dstd::ByteView("three", 5)).value() == 5);

    auto r = dstd::File::open(path, {});
    REQUIRE(r);
    dstd::Vector<std::uint8_t> out(13);
    REQUIRE(r->read_exact_at(0, out));
    CHECK(dstd::String(out.begin(), out.end()) == "one,two,three");
}

TEST_CASE("a vectored read fills the buffers in order") {
    dftu_utils_test::ScopedTestDir dir("dstd_file_vectored");
    auto f = new_file_with(dir, "abcdefghij");
    dstd::Vector<std::uint8_t> first(3);
    dstd::Vector<std::uint8_t> second(4);
    const dstd::Span<std::uint8_t> parts[] = {first, second};
    CHECK(f->read_vectored_at(2, parts).value() == 7);
    CHECK(dstd::String(first.begin(), first.end()) == "cde");
    CHECK(dstd::String(second.begin(), second.end()) == "fghi");
    CHECK(f->read_vectored_at(8, parts).value() == 2);
    CHECK(dstd::String(first.begin(), first.begin() + 2) == "ij");
}

TEST_CASE("stat of an open file matches the path stat") {
    dftu_utils_test::ScopedTestDir dir("dstd_file_stat");
    const auto path = in(dir, "a.bin");
    auto f = dstd::File::open(
        path, options(dstd::Access::Write, dstd::Creation::AlwaysNew));
    REQUIRE(f);
    REQUIRE(f->write_all_at(0, dstd::ByteView("12345", 5)));
    REQUIRE(f->advise(dstd::Advice::Sequential));
    const auto by_file = f->stat();
    const auto by_path = dstd::fs::stat(path);
    REQUIRE(by_file);
    REQUIRE(by_path);
    CHECK(by_file->size == 5);
    CHECK(by_file->kind == dstd::fs::FileKind::File);
    CHECK(by_file->ino == by_path->ino);
    CHECK(by_file->mtime_ns == by_path->mtime_ns);
}

TEST_CASE("one open file holds the lock until it unlocks") {
    dftu_utils_test::ScopedTestDir dir("dstd_file_lock");
    const auto path = in(dir, ".lock");
    TwoHandles open(path, dstd::Access::ReadWrite);
    auto& [a, b] = open;
    CHECK(a->try_lock().value());
    CHECK_FALSE(b->try_lock().value());
    REQUIRE(a->unlock());
    CHECK(b->try_lock().value());
    REQUIRE(b->close());
    CHECK(a->try_lock().value());
}

TEST_CASE("shared holders of a lock keep an exclusive one out") {
    dftu_utils_test::ScopedTestDir dir("dstd_file_shared_lock");
    TwoHandles open(in(dir, ".lock"), dstd::Access::ReadWrite);
    auto& [a, b] = open;
    CHECK(a->try_lock_shared().value());
    CHECK(b->try_lock_shared().value());
    CHECK_FALSE(b->try_lock().value());
    REQUIRE(a->unlock());
    CHECK(b->try_lock().value());
    CHECK_FALSE(a->try_lock_shared().value());
}

TEST_CASE("bypass caching opens or reports Unsupported") {
    dftu_utils_test::ScopedTestDir dir("dstd_file_bypass");
    const auto path = in(dir, "a.bin");
    {
        auto w = dstd::File::open(
            path, options(dstd::Access::Write, dstd::Creation::AlwaysNew));
        REQUIRE(w);
        dstd::Vector<std::uint8_t> block(8192, std::uint8_t{7});
        REQUIRE(w->write_all_at(0, block));
    }
    const std::uint32_t align = dstd::File::direct_alignment(path);
    dstd::OpenOptions o;
    o.caching = dstd::Caching::Bypass;
    auto f = dstd::File::open(path, o);
    if (!f) {
        CHECK(f.error().is(dstd::Condition::Unsupported));
        MESSAGE("direct I/O refused here: ", f.error().message());
        return;
    }
    REQUIRE(align != 0);
    REQUIRE(align <= 4096);
    void* raw = nullptr;
    REQUIRE(::posix_memalign(&raw, align, 4096) == 0);
    auto* buf = static_cast<std::uint8_t*>(raw);
    auto n = f->read_at(4096, dstd::Span<std::uint8_t>(buf, 4096));
    CHECK(n.value() == 4096);
    CHECK(buf[0] == 7);
    CHECK(buf[4095] == 7);
    std::free(raw);
}

TEST_CASE("temporary storage and buffered positional IO") {
    auto dir = dstd::TempDir::create("buffer");
    REQUIRE(dir);
    auto temp = dstd::TempFile::create(dir->path());
    REQUIRE(temp);
    auto handle = dir->open();
    REQUIRE(handle);
    auto entries = handle->entries();
    REQUIRE(entries);
    CHECK(entries->begin() == entries->end());
    auto& file = temp->file();
    const auto flags = ::fcntl(file.native_handle(), F_GETFD);
    REQUIRE(flags >= 0);
    CHECK((flags & FD_CLOEXEC) != 0);
    std::uint8_t buffer[3];
    dstd::FileWriter writer(file, buffer, 1);
    REQUIRE(writer.write({"a", 1}));
    REQUIRE(writer.write({"bcde", 4}));
    REQUIRE(writer.flush());
    CHECK(writer.offset() == 6);
    dstd::FileReader reader(file, buffer, 1);
    REQUIRE(reader.size() == 6);
    auto first = reader.view(2);
    REQUIRE(first);
    CHECK(std::memcmp(first->data(), "ab", 2) == 0);
    std::uint8_t tail[3];
    REQUIRE(reader.read_into(tail));
    CHECK(std::memcmp(tail, "cde", 3) == 0);
    CHECK(reader.offset() == 6);
    CHECK_FALSE(reader.view(1));
    reader.seek(1);
    CHECK_FALSE(reader.view(4));
    REQUIRE(reader.view(3));
    auto path = dir->release();
    CHECK(*dstd::fs::remove_all(path) == 1);
}

TEST_CASE(
    "vectored writes cross the batch limit and keep file size on allocation") {
    auto temp = dstd::TempFile::create();
    REQUIRE(temp);
    auto& f = temp->file();
    dstd::Vector<dstd::ByteView> parts(dstd::File::MAX_VECTORED_BUFFERS + 1,
                                       {"a", 1});
    REQUIRE(*f.write_vectored_at(0, parts) == dstd::File::MAX_VECTORED_BUFFERS);
    parts.back() = {"z", 1};
    REQUIRE(f.write_all_vectored_at(0, parts));
    std::uint8_t end[1];
    REQUIRE(f.read_exact_at(parts.size() - 1, end));
    CHECK(end[0] == 'z');
    for (auto advice :
         {dstd::Advice::Random, dstd::Advice::WillNeed, dstd::Advice::DontNeed})
        REQUIRE(f.advise(advice, 0, parts.size()));
    CHECK(common::errorcode_of(dstd::Condition::NoSpace) ==
          common::ErrorCode::NoSpace);
    CHECK(common::condition_of(common::ErrorCode::NoSpace) ==
          dstd::Condition::NoSpace);
}

constexpr std::size_t SPACE_BYTES = 65536;

TEST_CASE("preallocate reserves space and keeps the file size") {
    auto temp = dstd::TempFile::create();
    REQUIRE(temp);
    auto& f = temp->file();
    REQUIRE(f.write_all_at(0, {"abc", 3}));
    REQUIRE(f.preallocate(0, SPACE_BYTES));
    CHECK(*f.size() == 3);
    struct stat st{};
    REQUIRE(::fstat(f.native_handle(), &st) == 0);
    CHECK(static_cast<std::uint64_t>(st.st_blocks) * 512 >= SPACE_BYTES);
    std::uint8_t first[3];
    REQUIRE(f.read_exact_at(0, first));
    CHECK(std::memcmp(first, "abc", 3) == 0);
}

TEST_CASE("punch_hole zeroes the range and keeps the file size") {
    auto temp = dstd::TempFile::create();
    REQUIRE(temp);
    auto& f = temp->file();
    const dstd::Vector<std::uint8_t> fill(SPACE_BYTES, 'x');
    REQUIRE(f.write_all_at(0, {fill.data(), fill.size()}));
    constexpr std::size_t HOLE_BEGIN = 100;
    constexpr std::size_t HOLE_END = SPACE_BYTES - 200;
    REQUIRE(f.punch_hole(HOLE_BEGIN, HOLE_END - HOLE_BEGIN));
    CHECK(*f.size() == SPACE_BYTES);
    dstd::Vector<std::uint8_t> back(SPACE_BYTES, 1);
    REQUIRE(f.read_exact_at(0, {back.data(), back.size()}));
    CHECK(back[HOLE_BEGIN - 1] == 'x');
    CHECK(back[HOLE_END + 1] == 'x');
    constexpr std::size_t ZERO_BEGIN = 8192;
    constexpr std::size_t ZERO_END = 49152;
    for (std::size_t i = ZERO_BEGIN; i < ZERO_END; ++i) REQUIRE(back[i] == 0);
    REQUIRE(f.punch_hole(0, SPACE_BYTES));
    REQUIRE(f.read_exact_at(0, {back.data(), back.size()}));
    for (std::size_t i = 0; i < back.size(); ++i) REQUIRE(back[i] == 0);
    CHECK(*f.size() == SPACE_BYTES);
}

TEST_CASE("a failed write makes the writer fail the same way until the end") {
    auto dir = dstd::TempDir::create("sticky");
    REQUIRE(dir);
    const auto path = dir->path() / "file";
    REQUIRE(dstd::fs::write_file(path, "x"));
    auto file = dstd::File::open(path.view(), {});
    REQUIRE(file);
    std::uint8_t buffer[4];
    dstd::FileWriter writer(*file, buffer);
    REQUIRE(writer.write({"ab", 2}));
    auto first = writer.flush();
    REQUIRE_FALSE(first);
    auto again = writer.write({"c", 1});
    REQUIRE_FALSE(again);
    CHECK(again.error().condition() == first.error().condition());
    CHECK(again.error().message() == first.error().message());
    auto last = writer.flush();
    REQUIRE_FALSE(last);
    CHECK(last.error().message() == first.error().message());
    CHECK(writer.offset() == 2);
}

TEST_CASE("a failed read_into leaves the reader where it was") {
    auto temp = dstd::TempFile::create();
    REQUIRE(temp);
    auto& file = temp->file();
    REQUIRE(file.write_all_at(0, {"0123456789", 10}));
    std::uint8_t buffer[8];
    dstd::FileReader reader(file, buffer);
    REQUIRE(reader.view(1));
    std::uint8_t out[12];
    CHECK_FALSE(reader.read_into(out));
    CHECK(reader.offset() == 1);
    auto kept = reader.view(7);
    REQUIRE(kept);
    CHECK(std::memcmp(kept->data(), "1234567", 7) == 0);
}

TEST_CASE("a temporary file whose unlink failed leaves no name behind") {
    auto dir = dstd::TempDir::create("unlink");
    REQUIRE(dir);
    const auto path = dir->path() / "named";
    auto file = dstd::File::open(
        path.view(), {dstd::Access::Write, dstd::Creation::IfNeeded});
    REQUIRE(file);
    REQUIRE(*dstd::fs::exists(path));
    const auto error =
        dstd::internal::unlink_failed(std::move(*file), path.str(), EACCES);
    CHECK(error.is(dstd::Condition::Io));
    CHECK_FALSE(*dstd::fs::exists(path));
}

TEST_CASE("temporary directory ownership follows moves") {
    auto parent = dstd::TempDir::create("parent");
    REQUIRE(parent);
    auto source = dstd::TempDir::create("source", parent->path());
    auto target = dstd::TempDir::create("target", parent->path());
    REQUIRE(source);
    REQUIRE(target);
    auto old = target->path();
    auto kept = source->path();
    REQUIRE(dstd::fs::write_file(kept / "child", "bytes"));
    {
        *target = std::move(*source);
        CHECK_FALSE(*dstd::fs::exists(old));
        dstd::TempDir moved(std::move(*target));
        CHECK(*dstd::fs::exists(moved.path() / "child"));
    }
    CHECK_FALSE(*dstd::fs::exists(kept));
    CHECK_FALSE(dstd::TempDir::create("../bad", parent->path()));
}

TEST_CASE("storage errors preserve the portable condition") {
    CHECK(dstd::internal::condition_from_errno(ENOSPC) ==
          dstd::Condition::NoSpace);
    CHECK(dstd::internal::condition_from_errno(EDQUOT) ==
          dstd::Condition::NoSpace);
    CHECK(dstd::internal::condition_from_errno(ENOMEM) ==
          dstd::Condition::OutOfMemory);
}

TEST_CASE("a full lock table is a later-retry error, not no lock support") {
    CHECK(dstd::internal::condition_from_errno(ENOLCK) ==
          dstd::Condition::Timeout);
    CHECK(dstd::internal::condition_from_errno(ENOTSUP) ==
          dstd::Condition::Unsupported);
}

TEST_CASE("buffered reads preserve the cursor after a short view") {
    auto temp = dstd::TempFile::create();
    REQUIRE(temp);
    auto& file = temp->file();
    std::uint8_t bytes[3];
    dstd::FileWriter writer(file, bytes);
    REQUIRE(writer.write({"ab", 2}));
    REQUIRE(writer.write({"cd", 2}));
    CHECK(*file.size() == 2);
    REQUIRE(writer.flush());
    dstd::FileReader reader(file, bytes);
    REQUIRE(reader.view(2));
    auto short_read = reader.view(3);
    REQUIRE_FALSE(short_read);
    CHECK(short_read.error().is(dstd::Condition::Io));
    CHECK(reader.offset() == 2);
    auto last = reader.view(2);
    REQUIRE(last);
    CHECK(std::memcmp(last->data(), "cd", 2) == 0);
    CHECK(reader.size() == 4);
    REQUIRE(file.resize(1));
    CHECK(reader.size() == 4);
}

TEST_CASE("a short vectored write resumes inside the right buffer") {
    const dstd::ByteView parts[] = {{"ab", 2}, {"", 0}, {"cde", 3}, {"f", 1}};
    std::size_t bytes = 0;
    CHECK(dstd::internal::skip_written(parts, bytes).size() == 4);
    CHECK(bytes == 0);
    bytes = 2;
    auto rest = dstd::internal::skip_written(parts, bytes);
    CHECK(rest.size() == 2);
    CHECK(bytes == 0);
    CHECK(rest.front().size() == 3);
    bytes = 4;
    rest = dstd::internal::skip_written(parts, bytes);
    CHECK(rest.size() == 2);
    CHECK(bytes == 2);
    bytes = 6;
    CHECK(dstd::internal::skip_written(parts, bytes).empty());
    CHECK(bytes == 0);
}

TEST_CASE("short vectored writes in a row resume from the rest each time") {
    const dstd::ByteView parts[] = {{"abc", 3}, {"de", 2}, {"fghij", 5}};
    std::size_t bytes = 3;
    auto rest = dstd::internal::skip_written(parts, bytes);
    REQUIRE(rest.size() == 2);
    CHECK(bytes == 0);
    CHECK(rest.front().data() == parts[1].data());
    bytes = 2;
    rest = dstd::internal::skip_written(rest, bytes);
    REQUIRE(rest.size() == 1);
    CHECK(bytes == 0);
    CHECK(rest.front().data() == parts[2].data());
    bytes = 1;
    rest = dstd::internal::skip_written(rest, bytes);
    REQUIRE(rest.size() == 1);
    CHECK(bytes == 1);
}

TEST_CASE("read_into fills the buffer behind the bytes it returns") {
    auto temp = dstd::TempFile::create();
    REQUIRE(temp);
    auto& file = temp->file();
    REQUIRE(file.write_all_at(0, {"0123456789", 10}));
    std::uint8_t buffer[4];
    dstd::FileReader reader(file, buffer);
    std::uint8_t out[3];
    REQUIRE(reader.read_into(out));
    CHECK(std::memcmp(out, "012", 3) == 0);
    auto next = reader.view(4);
    REQUIRE(next);
    CHECK(std::memcmp(next->data(), "3456", 4) == 0);
    std::uint8_t last[3];
    REQUIRE(reader.read_into(last));
    CHECK(std::memcmp(last, "789", 3) == 0);
    CHECK(reader.offset() == 10);
    std::uint8_t past[1];
    CHECK_FALSE(reader.read_into(past));
    CHECK(reader.offset() == 10);
}
