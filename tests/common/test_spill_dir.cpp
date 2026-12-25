// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/filesystem_info.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/common/spill_dir.h>
#include <dftracer/utils/common/spill_dir_internal.h>
#include <dftracer/utils/common/spill_file.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <scoped_env.h>
#include <testing_utilities.h>
#include <unistd.h>

#include <cstdio>
#include <cstdlib>
#include <fstream>

using namespace dftracer::utils;

namespace {

// A test directory under the working directory, which ctest puts in the build
// tree on disk. The system temp directory may be tmpfs, which the spill
// directory refuses as a fallback and warns about.
class DiskDir {
   public:
    explicit DiskDir(dstd::StringView tag)
        : path_(dstd::fs::current_path().value() /
                (dstd::fmt<"{}_{}_{}">(tag, ::getpid(), next_id()))) {
        REQUIRE(dstd::fs::remove_all(path_).has_value());
        REQUIRE(dstd::fs::create_directories(path_).has_value());
    }
    DiskDir(const DiskDir&) = delete;
    DiskDir& operator=(const DiskDir&) = delete;
    ~DiskDir() { dstd::fs::remove_all(path_).discard(); }
    const dstd::Path& path() const { return path_; }

   private:
    static unsigned next_id() {
        static unsigned id = 0;
        return id++;
    }
    dstd::Path path_;
};

}  // namespace

TEST_CASE("a set variable is the spill directory and is created") {
    DiskDir d("spill_dir_env");
    const dstd::Path want = d.path() / "nested" / "spill";
    dftu_utils_test::ScopedEnv env(common::constants::SPILL_DIR_ENV, want);
    auto dir = dftracer::utils::common::spill_dir();
    REQUIRE(dir.has_value());
    CHECK(dir->str() == want);
    CHECK(dstd::fs::is_directory(want).value());
}

TEST_CASE("a set variable that cannot be used is an error naming it") {
    DiskDir d("spill_dir_bad");
    const dstd::Path file = d.path() / "file";
    dftu_utils_test::FileOut(file) << "x";
    dftu_utils_test::ScopedEnv env(common::constants::SPILL_DIR_ENV, file);
    auto dir = dftracer::utils::common::spill_dir();
    REQUIRE_FALSE(dir.has_value());
    CHECK(dir.error().message().find("DFTRACER_UTILS_SPILL_DIR") !=
          dstd::String::npos);
}

TEST_CASE("an unset variable gives a writable directory that is not RAM") {
    dftu_utils_test::ScopedEnv env(common::constants::SPILL_DIR_ENV);
    auto dir = dftracer::utils::common::spill_dir();
    REQUIRE(dir.has_value());
    CHECK(dstd::fs::is_directory(dir->c_str()).value());
    CHECK_FALSE(dftracer::utils::common::is_memory_filesystem(
        dftracer::utils::common::filesystem_kind(*dir)));
    const dstd::Path probe = dstd::Path(dir->c_str()) / "dftu_probe";
    dftu_utils_test::FileOut out(probe);
    CHECK(out.good());
    out.close();
    dstd::fs::remove(probe).discard();
}

TEST_CASE("without a variable or a local disk the first usable fallback wins") {
    DiskDir d("spill_dir_fallback");
    const dstd::Path file = d.path() / "file";
    dftu_utils_test::FileOut(file) << "x";
    const dstd::Path good = d.path() / "cache" / "spill";
    const dstd::Path fallbacks[] = {dstd::Path(file / "sub"), dstd::Path(good)};
    auto dir =
        dftracer::utils::common::detail::choose_spill_dir("", {}, fallbacks);
    REQUIRE(dir.has_value());
    CHECK(dir->str() == good);
    CHECK(dstd::fs::is_directory(good).value());
}

TEST_CASE("a small writable mount does not win over a large per-user disk") {
    using dftracer::utils::common::detail::pick_spill_base;
    using dftracer::utils::common::detail::SpillBase;
    const SpillBase bases[] = {{dstd::Path("/small"), 30ULL << 20},
                               {dstd::Path("/var/tmp"), 41ULL << 30},
                               {dstd::Path("/home/u/.cache"), 41ULL << 30}};
    CHECK(pick_spill_base(bases).str() == "/var/tmp");
    CHECK(pick_spill_base({}).empty());
}

TEST_CASE("a RAM-backed fallback is never the spill directory") {
    if (dftracer::utils::common::filesystem_kind("/dev/shm") !=
        dftracer::utils::common::FilesystemKind::Tmpfs) {
        MESSAGE("/dev/shm is not tmpfs here; nothing RAM-backed to refuse");
        return;
    }
    DiskDir d("spill_dir_ram");
    const dstd::Path disk = d.path() / "spill";
    const dstd::String ram = "/dev/shm/dftu_spill_dir_test";
    const dstd::Path both[] = {dstd::Path(ram), dstd::Path(disk)};
    auto dir = dftracer::utils::common::detail::choose_spill_dir("", {}, both);
    REQUIRE(dir.has_value());
    CHECK(dir->str() == disk);
    const dstd::Path only_ram[] = {dstd::Path(ram)};
    auto none =
        dftracer::utils::common::detail::choose_spill_dir("", {}, only_ram);
    REQUIRE_FALSE(none.has_value());
    CHECK(none.error().message().find("DFTRACER_UTILS_SPILL_DIR") !=
          dstd::String::npos);
    CHECK_FALSE(dstd::fs::exists(ram).value());
}

TEST_CASE("no usable spill directory is an error naming the variable") {
    DiskDir d("spill_dir_none");
    const dstd::Path file = d.path() / "file";
    dftu_utils_test::FileOut(file) << "x";
    const dstd::Path unusable[] = {dstd::Path(file / "sub")};
    auto dir =
        dftracer::utils::common::detail::choose_spill_dir("", {}, unusable);
    REQUIRE_FALSE(dir.has_value());
    CHECK(dir.error().message().find("DFTRACER_UTILS_SPILL_DIR") !=
          dstd::String::npos);
}

TEST_CASE(
    "a failed spill operation tells the reason, the place and the way out") {
    using common::ErrorCode;
    const auto error = [](dstd::Condition condition, dstd::StringView text) {
        return common::spill_error("write a file in", dstd::PathView("/tmp/x"),
                                   dstd::Error(condition, text))
            .error();
    };
    const auto full =
        error(dstd::Condition::NoSpace, "No space left on device");
    CHECK(full.is(dstd::Condition::NoSpace));
    CHECK(full.message() ==
          "spill: cannot write a file in '/tmp/x' (No space left on device); "
          "free space there or set DFTRACER_UTILS_SPILL_DIR to a directory "
          "with more space");
    const auto refused = error(dstd::Condition::Io, "Permission denied");
    CHECK(common::errorcode_of(refused) == ErrorCode::Io);
    CHECK(refused.message() ==
          "spill: cannot write a file in '/tmp/x' (Permission denied); set "
          "DFTRACER_UTILS_SPILL_DIR to another writable directory");
    // No argument of the caller is missing or wrong.
    CHECK(common::errorcode_of(error(dstd::Condition::NotFound, "gone")) ==
          ErrorCode::Io);
    CHECK(error(dstd::Condition::OutOfMemory, "no memory")
              .is(dstd::Condition::OutOfMemory));
}

TEST_CASE("a temporary file shorter than what went to it is an error") {
    const dstd::PathView path("/tmp/x/run0");
    CHECK(common::check_spill_size(path, 0, 0).has_value());
    CHECK(common::check_spill_size(path, 10, 10).has_value());
    // Another writer may add to the file while it is read.
    CHECK(common::check_spill_size(path, 10, 11).has_value());
    const auto cut = common::check_spill_size(path, 10, 9);
    REQUIRE_FALSE(cut.has_value());
    CHECK(common::errorcode_of(cut.error()) == common::ErrorCode::Io);
    CHECK(cut.error().message() ==
          "spill: the temporary file '/tmp/x/run0' was cut from 10 to 9 bytes "
          "while a query used it");
}

TEST_CASE("the sweep removes dead directories of this host only") {
    DiskDir root("sweep_host");
    dftu_utils_test::ScopedEnv env(common::constants::SPILL_DIR_ENV,
                                   root.path());
    char host[256] = {};
    ::gethostname(host, sizeof(host) - 1);
    dstd::String tag(host);
    for (char& c : tag)
        if (c == '/' || c == '_') c = '-';
    const auto dead_pid = "2147483646";
    const auto mine =
        root.path() / (dstd::fmt<"sweeptest_{}_{}_0">(tag, dead_pid));
    const auto other =
        root.path() / (dstd::fmt<"sweeptest_otherhost_{}_0">(dead_pid));
    REQUIRE(dstd::fs::create_directories(mine).has_value());
    REQUIRE(dstd::fs::create_directories(other).has_value());
    auto sub = dftracer::utils::common::ScopedSpillSubdir::create("sweeptest");
    REQUIRE(sub);
    CHECK_FALSE(dstd::fs::exists(mine).value());
    CHECK(dstd::fs::exists(other).value());
}

TEST_CASE("a spill dir on tmpfs warns once") {
    if (dftracer::utils::common::filesystem_kind("/dev/shm") !=
        dftracer::utils::common::FilesystemKind::Tmpfs) {
        MESSAGE("/dev/shm is not tmpfs here (Linux only); test not run");
        return;
    }
    if (!DFTRACER_UTILS_LOGGER_WARN_ENABLED) {
        MESSAGE("warnings are compiled out; test not run");
        return;
    }
    std::FILE* sink = std::tmpfile();
    REQUIRE(sink != nullptr);
    dftracer::utils::common::logger::Config cfg;
    cfg.level = dftracer::utils::common::logger::Level::Warn;
    cfg.sink = sink;
    dftracer::utils::common::logger::init(cfg);
    const dstd::String ram =
        dstd::fmt<"/dev/shm/dftu_spill_warn_{}">(::getpid());
    {
        dftu_utils_test::ScopedEnv env(common::constants::SPILL_DIR_ENV, ram);
        REQUIRE(dftracer::utils::common::spill_dir().has_value());
        CHECK(dftracer::utils::common::spill_dir_in_memory(ram.c_str()));
        REQUIRE(dftracer::utils::common::spill_dir().has_value());
        auto file = dftracer::utils::common::SpillFile::create();
        REQUIRE(file.has_value());
        const dstd::Vector<char> bytes(4096, 'x');
        REQUIRE((*file)->append(bytes.data(), bytes.size()).has_value());
        auto sub =
            dftracer::utils::common::ScopedSpillSubdir::create("dftu_warn");
        REQUIRE(sub.has_value());
    }
    dftracer::utils::common::logger::init(
        dftracer::utils::common::logger::Config{});
    std::fflush(sink);
    std::rewind(sink);
    dstd::String text;
    char buf[4096];
    for (std::size_t n; (n = std::fread(buf, 1, sizeof(buf), sink)) > 0;)
        text.append(buf, n);
    std::fclose(sink);
    dstd::fs::remove_all(ram).discard();

    std::size_t warnings = 0;
    for (std::size_t at = text.find("RAM-backed"); at != dstd::String::npos;
         at = text.find("RAM-backed", at + 1))
        ++warnings;
    CHECK(warnings == 1);
    CHECK(text.find(ram) != dstd::String::npos);
    CHECK(text.find("DFTRACER_UTILS_SPILL_DIR") != dstd::String::npos);
}
