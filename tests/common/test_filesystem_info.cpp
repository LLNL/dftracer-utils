// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/filesystem_info.h>
#include <dftracer/utils/common/scratch.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_utilities.h>

#include <cstdlib>
#include <fstream>

using namespace dftracer::utils;

namespace {
// Force a usable scratch root before anything caches it, so ScratchSession is
// exercisable on any host (including macOS, where no mount root is writable).
const int g_force_scratch = [] {
    setenv("DFTRACER_UTILS_INDEX_SCRATCH", "/tmp", 1);
    return 0;
}();
}  // namespace

TEST_CASE("filesystem_kind classifies the root filesystem") {
    const common::FilesystemKind k = common::filesystem_kind("/");
    CHECK(k != common::FilesystemKind::Unknown);
    // A not-yet-created path resolves to its parent's filesystem.
    CHECK(common::filesystem_kind("/tmp/does/not/exist/yet") !=
          common::FilesystemKind::Unknown);
}

TEST_CASE("kind predicates are mutually consistent") {
    CHECK(common::is_local_filesystem(common::FilesystemKind::Local));
    CHECK(common::is_local_filesystem(common::FilesystemKind::Tmpfs));
    CHECK(common::is_memory_filesystem(common::FilesystemKind::Tmpfs));
    CHECK_FALSE(common::is_memory_filesystem(common::FilesystemKind::Local));
    CHECK(common::is_network_filesystem(common::FilesystemKind::Lustre));
    CHECK_FALSE(common::is_network_filesystem(common::FilesystemKind::Local));
    CHECK_FALSE(common::is_network_filesystem(common::FilesystemKind::Tmpfs));
}

TEST_CASE("list_mounts reports the root mount") {
    const auto mounts = common::list_mounts();
    REQUIRE_FALSE(mounts.empty());
    bool has_root = false;
    for (const auto& m : mounts)
        if (m.mountpoint.str() == "/") has_root = true;
    CHECK(has_root);
}

TEST_CASE("only a mount that shares its locks proves a cluster flock") {
    constexpr dstd::StringView TABLE =
        "rootfs / rootfs rw 0 0\n"
        "/dev/sda1 / ext4 rw,relatime 0 0\n"
        "tmpfs /tmp tmpfs rw 0 0\n"
        "mds@tcp:/a /p/flock lustre rw,flock,lazystatfs 0 0\n"
        "mds@tcp:/b /p/local lustre rw,localflock 0 0\n"
        "mds@tcp:/c /p/none lustre rw,noflock 0 0\n"
        "mds@tcp:/d /p/bare lustre rw,lazystatfs 0 0\n"
        "srv:/a /n/shared nfs4 rw,vers=4.2,local_lock=none 0 0\n"
        "srv:/b /n/nolock nfs rw,nolock,local_lock=none 0 0\n"
        "srv:/c /n/all nfs rw,vers=3,local_lock=all 0 0\n"
        "srv:/d /n/flock nfs rw,vers=3,local_lock=flock 0 0\n"
        "gpfs /g gpfs rw 0 0\n"
        "host:/x /fuse fuse.sshfs rw 0 0\n"
        "srv:/e /n/a\\040b nfs rw,nolock 0 0\n"
        "srv:/f /over nfs rw,nolock 0 0\n"
        "srv:/g /n/bare nfs\n"
        "/dev/sdb1 /over xfs rw 0 0\n";
    const auto mounts = common::parse_mount_table(TABLE);
    for (const char* shared : {"/", "/home/x", "/tmp/x", "/p/flock/run",
                               "/p/flocked", "/n/shared/run", "/over/x"}) {
        CAPTURE(shared);
        CHECK(common::has_cluster_flock(shared, mounts));
    }
    for (const char* hidden :
         {"/p/local/run", "/p/none/run", "/p/bare/run", "/n/nolock/run",
          "/n/all/run", "/n/bare/run", "/n/flock", "/g/run", "/fuse/run",
          "/n/a b/run"}) {
        CAPTURE(hidden);
        CHECK_FALSE(common::has_cluster_flock(hidden, mounts));
    }
    CHECK_FALSE(common::has_cluster_flock("/home", {}));
    const dstd::Path here = dftu_utils_test::ok(dstd::fs::canonical("/tmp"));
    CHECK(common::has_cluster_flock(here) ==
          common::is_local_filesystem(common::filesystem_kind(here)));
}

TEST_CASE("find_mountpoint returns a mounted ancestor") {
    const dstd::String mp(
        common::find_mountpoint("/tmp/a/b/c/deep/path").str());
    REQUIRE_FALSE(mp.empty());
    // The result must be a prefix of the queried path and a real directory.
    CHECK(dstd::fs::exists(mp).value());
    // A mount root maps to itself.
    CHECK(common::find_mountpoint("/").str() == "/");
}

TEST_CASE("a new folder in new folders is on the file system above them") {
    const dstd::Path here = common::find_mountpoint(".");
    CHECK(common::find_mountpoint("dftu_none/a/b").str() == here.str());
    dstd::StringView other;
    for (const dstd::StringView mount : {"/dev", "/proc", "/sys"}) {
        if (common::find_mountpoint(mount).str() == mount &&
            here.str() != mount) {
            other = mount;
            break;
        }
    }
    if (other.empty()) {
        MESSAGE("no second mount on this machine");
        return;
    }
    const dstd::Path missing = dstd::Path(other) / "dftu_none/a/b";
    CHECK(common::find_mountpoint(missing).str() == other);
    CHECK(common::filesystem_kind(missing) == common::filesystem_kind(other));

    const auto folder = dftu_utils_test::make_temp_dir("dftu_mount");
    const dstd::Path link = folder.path() / "link";
    dftu_utils_test::require_ok(dstd::fs::create_symlink(other, link),
                                "create_symlink");
    CHECK(common::find_mountpoint(link / "dftu_none/a").str() == other);
}

TEST_CASE("ScratchSession creates and cleans up its directory") {
    dstd::Path dir;
    {
        common::ScratchSession s;
        REQUIRE(s.valid());  // /tmp forced above
        dir = s.dir();
        CHECK(dstd::fs::exists(dir).value());
        CHECK(dstd::fs::is_directory(dir).value());
    }
    CHECK_FALSE(dstd::fs::exists(dir).value());  // removed on destruction
}

TEST_CASE("ScratchSession release keeps the directory") {
    dstd::Path dir;
    {
        common::ScratchSession s;
        REQUIRE(s.valid());
        dir = s.dir();
        s.release();
    }
    CHECK(dstd::fs::exists(dir).value());
    dstd::fs::remove_all(dir).discard();
}

TEST_CASE("should_stage honors the never override") {
    setenv("DFTRACER_UTILS_INDEX_STAGE", "never", 1);
    CHECK_FALSE(common::should_stage("/tmp/anywhere"));
    unsetenv("DFTRACER_UTILS_INDEX_STAGE");
}

TEST_CASE("should_stage always stages, also on the scratch mount") {
    setenv("DFTRACER_UTILS_INDEX_STAGE", "always", 1);
    CHECK(common::should_stage("/tmp/anywhere"));
    unsetenv("DFTRACER_UTILS_INDEX_STAGE");
}
