// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/dstd/ascii.h>
#include <dftracer/utils/dstd/dir.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <fcntl.h>
#include <signal.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <unistd.h>

#include <algorithm>
#include <cstdlib>
#include <fstream>

using namespace dftracer::utils;

namespace {

dstd::Path in(const dftu_utils_test::ScopedTestDir& dir,
              dstd::StringView name) {
    return dstd::Path(dir.file(name));
}

dstd::String read_text(const dstd::Path& path) {
    std::ifstream stream(path.c_str(), std::ios::binary);
    return dstd::String(std::istreambuf_iterator<char>(stream),
                        std::istreambuf_iterator<char>());
}

dstd::Expected<void, dstd::Error> copy_in(
    const dftu_utils_test::ScopedTestDir& dir, dstd::StringView from,
    dstd::StringView to, dstd::fs::CopyMode mode) {
    return dstd::fs::copy_file(in(dir, from).view(), in(dir, to).view(), mode);
}

dstd::Expected<void, dstd::Error> copy_tree_in(
    const dftu_utils_test::ScopedTestDir& dir, dstd::StringView from,
    dstd::StringView to, dstd::fs::CopyMode mode) {
    return dstd::fs::copy_tree(in(dir, from).view(), in(dir, to).view(), mode);
}

bool running_as_root() { return ::geteuid() == 0; }

bool contains(dstd::StringView text, dstd::StringView part) {
    return text.find(part) != dstd::StringView::npos;
}

}  // namespace

TEST_CASE("stat reports size, kind and mtime") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_stat");
    dir.create_file("a.txt", "hello");
    dir.create_dir("sub");

    const dstd::Path file = in(dir, "a.txt");
    const auto info = dstd::fs::stat(file.view());
    REQUIRE(info.has_value());
    CHECK(info->size == 5);
    CHECK(info->kind == dstd::fs::FileKind::File);
    CHECK(info->mtime_ns > 0);
    CHECK(info->ino != 0);
    CHECK(info->dev != 0);
    CHECK(dstd::fs::file_size(file.view()).value() == 5);
    CHECK(dstd::fs::mtime_ns(file.view()).value() == info->mtime_ns);

    const auto sub = dstd::fs::stat(in(dir, "sub").view());
    REQUIRE(sub.has_value());
    CHECK(sub->kind == dstd::fs::FileKind::Directory);

    const dstd::Path link = dir.file("link");
    REQUIRE(::symlink("a.txt", link.c_str()) == 0);
    const auto via_lstat = dstd::fs::lstat(dstd::Path(link).view());
    REQUIRE(via_lstat.has_value());
    CHECK(via_lstat->kind == dstd::fs::FileKind::Symlink);
    const auto via_stat = dstd::fs::stat(dstd::Path(link).view());
    REQUIRE(via_stat.has_value());
    CHECK(via_stat->kind == dstd::fs::FileKind::File);
    CHECK(via_stat->size == 5);
}

TEST_CASE("a failure carries the errno text and its condition") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_errors");

    const auto missing = dstd::fs::stat(in(dir, "nope").view());
    dftu_utils_test::expect_condition(missing, dstd::Condition::NotFound);
    CHECK(contains(missing.error().message(), "nope"));
    CHECK(contains(missing.error().message(), "No such file"));

    const auto too_long =
        dstd::fs::stat(in(dir, dstd::String(300, 'a')).view());
    dftu_utils_test::expect_condition(too_long,
                                      dstd::Condition::InvalidArgument);

    const auto over_path_max =
        dstd::fs::stat(in(dir, dstd::String(5000, 'b')).view());
    dftu_utils_test::expect_condition(over_path_max,
                                      dstd::Condition::InvalidArgument);

    const auto on_file = dstd::Dir::open(in(dir, "nope").view());
    dftu_utils_test::expect_condition(on_file, dstd::Condition::NotFound);
}

TEST_CASE("exists is false only for a missing entry") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_exists");
    dir.create_file("a.txt", "x");

    CHECK(dstd::fs::exists(in(dir, "a.txt").view()).value());
    CHECK(dstd::fs::exists(in(dir, ".").view()).value());
    CHECK_FALSE(dstd::fs::exists(in(dir, "nope").view()).value());
    CHECK_FALSE(dstd::fs::exists(in(dir, "a.txt/child").view()).value());

    if (running_as_root()) return;
    dir.create_file("locked/inner.txt", "x");
    const dstd::Path locked = in(dir, "locked");
    REQUIRE(::chmod(locked.c_str(), 0) == 0);
    const auto denied = dstd::fs::exists(in(dir, "locked/inner.txt").view());
    ::chmod(locked.c_str(), 0700);
    dftu_utils_test::expect_condition(denied, dstd::Condition::Io);
    CHECK(contains(denied.error().message(), "Permission denied"));
}

TEST_CASE("create_directory and create_directories") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_mkdir");

    const dstd::Path nested = in(dir, "a/b/c");
    const auto made = dstd::fs::create_directories(nested.view());
    CHECK(dftu_utils_test::ok(made));
    CHECK(dstd::fs::stat(nested.view()).value().kind ==
          dstd::fs::FileKind::Directory);

    const auto again = dstd::fs::create_directories(nested.view());
    CHECK_FALSE(dftu_utils_test::ok(again));

    const auto single = dstd::fs::create_directory(in(dir, "d").view());
    CHECK(dftu_utils_test::ok(single));
    const auto single_again = dstd::fs::create_directory(in(dir, "d").view());
    CHECK_FALSE(dftu_utils_test::ok(single_again));

    dir.create_file("a/file.txt", "x");
    const auto over_file =
        dstd::fs::create_directories(in(dir, "a/file.txt/under").view());
    dftu_utils_test::expect_condition(over_file, dstd::Condition::Io);

    const auto file_target =
        dstd::fs::create_directory(in(dir, "a/file.txt").view());
    dftu_utils_test::expect_condition(file_target, dstd::Condition::Io);
}

TEST_CASE("remove takes a file, a link or an empty directory") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_remove");
    dir.create_file("a.txt", "x");
    dir.create_dir("emptydir");
    dir.create_file("full/b.txt", "x");

    CHECK(*dstd::fs::remove(in(dir, "a.txt").view()));
    CHECK_FALSE(dstd::fs::exists(in(dir, "a.txt").view()).value());
    CHECK_FALSE(*dstd::fs::remove(in(dir, "a.txt").view()));
    CHECK(*dstd::fs::remove(in(dir, "emptydir").view()));

    const auto busy = dstd::fs::remove(in(dir, "full").view());
    dftu_utils_test::expect_condition(busy, dstd::Condition::Io);
    CHECK(dstd::fs::exists(in(dir, "full/b.txt").view()).value());
}

TEST_CASE("remove_all counts what it removed and never follows a link") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_remove_all");
    dir.create_file("root/sub/a.txt", "x");
    dir.create_file("root/b.txt", "x");
    dir.create_file("root/sub/nested/c.txt", "x");
    dir.create_file("keep/d.txt", "x");
    const dstd::Path link = dir.file("root/link");
    REQUIRE(::symlink(dir.file("keep").c_str(), link.c_str()) == 0);

    const auto removed = dstd::fs::remove_all(in(dir, "root").view());
    REQUIRE(removed.has_value());
    CHECK(*removed == 7);
    CHECK_FALSE(dstd::fs::exists(in(dir, "root").view()).value());
    CHECK(dstd::fs::exists(in(dir, "keep/d.txt").view()).value());

    const auto missing = dstd::fs::remove_all(in(dir, "root").view());
    REQUIRE(missing.has_value());
    CHECK(*missing == 0);

    dir.create_file("one.txt", "x");
    const auto single = dstd::fs::remove_all(in(dir, "one.txt").view());
    REQUIRE(single.has_value());
    CHECK(*single == 1);
}

TEST_CASE("rename") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_rename");
    dir.create_file("a.txt", "hello");

    REQUIRE(dstd::fs::rename(in(dir, "a.txt").view(), in(dir, "b.txt").view())
                .has_value());
    CHECK_FALSE(dstd::fs::exists(in(dir, "a.txt").view()).value());
    CHECK(read_text(in(dir, "b.txt")) == "hello");

    const auto missing =
        dstd::fs::rename(in(dir, "nope").view(), in(dir, "c.txt").view());
    dftu_utils_test::expect_condition(missing, dstd::Condition::NotFound);
}

TEST_CASE("rename_no_replace never replaces") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_rename_no_replace");
    dir.create_file("a.txt", "new");
    dir.create_file("b.txt", "old");

    auto refused = dstd::fs::rename_no_replace(in(dir, "a.txt").view(),
                                               in(dir, "b.txt").view());
    CHECK_FALSE(dftu_utils_test::ok(refused));
    CHECK(read_text(in(dir, "a.txt")) == "new");
    CHECK(read_text(in(dir, "b.txt")) == "old");

    auto moved = dstd::fs::rename_no_replace(in(dir, "a.txt").view(),
                                             in(dir, "c.txt").view());
    CHECK(dftu_utils_test::ok(moved));
    CHECK_FALSE(dstd::fs::exists(in(dir, "a.txt").view()).value());
    CHECK(read_text(in(dir, "c.txt")) == "new");

    auto missing = dstd::fs::rename_no_replace(in(dir, "nope").view(),
                                               in(dir, "d.txt").view());
    dftu_utils_test::expect_condition(missing, dstd::Condition::NotFound);
}

TEST_CASE("rename_exchange swaps two directories in one step") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_rename_exchange");
    REQUIRE(dstd::fs::create_directory(in(dir, "a").view()).has_value());
    REQUIRE(dstd::fs::create_directory(in(dir, "b").view()).has_value());
    dir.create_file("a/x.txt", "from-a");
    dir.create_file("b/y.txt", "from-b");

    auto swapped =
        dstd::fs::rename_exchange(in(dir, "a").view(), in(dir, "b").view());
    if (!swapped && swapped.error().is(dstd::Condition::Unsupported)) return;
    REQUIRE(swapped.has_value());
    CHECK(read_text(in(dir, "a/y.txt")) == "from-b");
    CHECK(read_text(in(dir, "b/x.txt")) == "from-a");

    auto missing =
        dstd::fs::rename_exchange(in(dir, "a").view(), in(dir, "nope").view());
    dftu_utils_test::expect_condition(missing, dstd::Condition::NotFound);
    CHECK(read_text(in(dir, "a/y.txt")) == "from-b");
}

TEST_CASE("copy_file honours the mode") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_copy");
    dir.create_file("from.txt", "hello");
    dir.create_file("target.txt", "old");

    REQUIRE(copy_in(dir, "from.txt", "copy", dstd::fs::CopyMode::FailIfExists)
                .has_value());
    CHECK(read_text(in(dir, "copy")) == "hello");

    const auto twice =
        copy_in(dir, "from.txt", "copy", dstd::fs::CopyMode::FailIfExists);
    dftu_utils_test::expect_condition(twice, dstd::Condition::Io);
    CHECK(read_text(in(dir, "copy")) == "hello");

    REQUIRE(
        copy_in(dir, "from.txt", "target.txt", dstd::fs::CopyMode::Overwrite)
            .has_value());
    CHECK(read_text(in(dir, "target.txt")) == "hello");

    const auto from_missing =
        copy_in(dir, "nope", "other", dstd::fs::CopyMode::FailIfExists);
    dftu_utils_test::expect_condition(from_missing, dstd::Condition::NotFound);
}

TEST_CASE("Dir lists names and kinds without a stat") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_dir");
    dir.create_file("root/a.txt", "hello");
    dir.create_file("root/b.txt", "x");
    dir.create_dir("root/sub");
    REQUIRE(::symlink("a.txt", dir.file("root/link").c_str()) == 0);

    auto handle = dstd::Dir::open(in(dir, "root").view());
    REQUIRE(handle.has_value());
    CHECK(handle->valid());

    auto entries = handle->entries();
    REQUIRE(entries.has_value());
    dstd::Map<dstd::String, dstd::fs::FileKind> seen;
    for (const dstd::DirEntry& entry : *entries) {
        seen.emplace(dstd::String(entry.name), entry.kind);
    }
    CHECK(entries->error() == 0);
    REQUIRE(seen.size() == 4);
    CHECK(seen.count(".") == 0);
    CHECK(seen.count("..") == 0);
    CHECK(seen["a.txt"] == dstd::fs::FileKind::File);
    CHECK(seen["b.txt"] == dstd::fs::FileKind::File);
    CHECK(seen["sub"] == dstd::fs::FileKind::Directory);
    CHECK(seen["link"] == dstd::fs::FileKind::Symlink);

    const auto info = handle->stat("a.txt");
    REQUIRE(info.has_value());
    CHECK(info->size == 5);
    CHECK(info->kind == dstd::fs::FileKind::File);

    const auto link_info = handle->lstat("link");
    REQUIRE(link_info.has_value());
    CHECK(link_info->kind == dstd::fs::FileKind::Symlink);
    const auto followed = handle->stat("link");
    REQUIRE(followed.has_value());
    CHECK(followed->kind == dstd::fs::FileKind::File);

    auto sub = handle->open_dir("sub");
    REQUIRE(sub.has_value());
    CHECK(sub->valid());
    auto nested = sub->entries();
    REQUIRE(nested.has_value());
    CHECK(nested->begin() == nested->end());

    auto opened = handle->open_file("a.txt", O_RDONLY);
    REQUIRE(opened.has_value());
    char buffer[8] = {};
    CHECK(::read(opened->get(), buffer, sizeof buffer) == 5);
    CHECK(dstd::String(buffer, 5) == "hello");

    const auto on_file = dstd::Dir::open(in(dir, "root/a.txt").view());
    dftu_utils_test::expect_condition(on_file, dstd::Condition::NotFound);
}

TEST_CASE("Dir makes directories, a unique one at mode 0700") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_dir_make");
    dir.create_dir("root");
    auto handle = dstd::Dir::open(in(dir, "root").view());
    REQUIRE(handle.has_value());

    const auto made = handle->make_dir("sub", 0755);
    REQUIRE(made.has_value());
    CHECK(*made);
    const auto again = handle->make_dir("sub", 0755);
    REQUIRE(again.has_value());
    CHECK_FALSE(*again);
    CHECK(dstd::fs::is_directory(in(dir, "root/sub").view()).value_or(false));

    const auto one = handle->make_unique_dir(".t.stage.");
    const auto two = handle->make_unique_dir(".t.stage.");
    REQUIRE(one.has_value());
    REQUIRE(two.has_value());
    CHECK(*one != *two);
    REQUIRE(one->size() == dstd::StringView(".t.stage.").size() + 6);
    CHECK(dstd::StringView(*one).starts_with(".t.stage."));
    for (const char c : dstd::StringView(*one).substr(9)) {
        CHECK(dstd::is_ascii_alnum(c));
    }
    const auto info = handle->stat(*one);
    REQUIRE(info.has_value());
    CHECK(info->kind == dstd::fs::FileKind::Directory);
    CHECK((info->mode & 0777) == 0700);
}

TEST_CASE("Dir removes a directory only when it is empty, in one step") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_dir_remove");
    dir.create_file("root/full/a.txt", "a");
    dir.create_dir("root/empty");
    auto handle = dstd::Dir::open(in(dir, "root").view());
    REQUIRE(handle.has_value());

    const auto full = handle->remove_dir("full");
    REQUIRE(full.has_value());
    CHECK_FALSE(*full);
    CHECK(dstd::fs::exists(in(dir, "root/full/a.txt").view()).value_or(false));
    const auto empty = handle->remove_dir("empty");
    REQUIRE(empty.has_value());
    CHECK(*empty);
    CHECK_FALSE(dstd::fs::exists(in(dir, "root/empty").view()).value_or(true));
    const auto missing = handle->remove_dir("empty");
    REQUIRE_FALSE(missing.has_value());
    CHECK(missing.error().is(dstd::Condition::NotFound));
}

TEST_CASE("Dir opens its own descriptor and refuses a symlink when asked") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_dir_nofollow");
    dir.create_file("root/real/a.txt", "a");
    REQUIRE(::symlink("real", in(dir, "root/alias").c_str()) == 0);
    auto handle = dstd::Dir::open(in(dir, "root").view());
    REQUIRE(handle.has_value());

    auto copy = dstd::Dir::open_fd(handle->fd());
    REQUIRE(copy.has_value());
    CHECK(copy->fd() != handle->fd());
    const auto seen = copy->lstat("real");
    REQUIRE(seen.has_value());
    CHECK(seen->kind == dstd::fs::FileKind::Directory);

    auto real = handle->open_dir_nofollow("real");
    REQUIRE(real.has_value());
    CHECK(real->lstat("a.txt").has_value());
    CHECK_FALSE(handle->open_dir_nofollow("alias").has_value());
    CHECK(handle->open_dir("alias").has_value());
}

TEST_CASE("Dir renames and links by descriptor without replacing an entry") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_dir_move");
    dir.create_file("from/a.txt", "a");
    dir.create_file("from/b.txt", "b");
    dir.create_file("to/b.txt", "old");
    REQUIRE(::symlink("nowhere", dir.file("to/dangling").c_str()) == 0);
    auto from = dstd::Dir::open(in(dir, "from").view());
    auto to = dstd::Dir::open(in(dir, "to").view());
    REQUIRE(from.has_value());
    REQUIRE(to.has_value());

    const auto moved = from->rename_no_replace("a.txt", *to, "a.txt");
    if (moved.has_value()) {
        CHECK(*moved);
        CHECK(read_text(in(dir, "to/a.txt")) == "a");
        CHECK_FALSE(
            dstd::fs::exists(in(dir, "from/a.txt").view()).value_or(true));
        const auto kept = from->rename_no_replace("b.txt", *to, "b.txt");
        REQUIRE(kept.has_value());
        CHECK_FALSE(*kept);
        CHECK(read_text(in(dir, "to/b.txt")) == "old");
        CHECK(read_text(in(dir, "from/b.txt")) == "b");
    } else {
        CHECK(moved.error().is(dstd::Condition::Unsupported));
        REQUIRE(from->rename("a.txt", *to, "a.txt").has_value());
    }

    // A link refuses any entry at its name, a dangling symlink too.
    const auto linked = from->link("b.txt", *to, "dangling");
    if (linked.has_value()) {
        CHECK_FALSE(*linked);
        const auto still = to->lstat("dangling");
        REQUIRE(still.has_value());
        CHECK(still->kind == dstd::fs::FileKind::Symlink);
        const auto fresh = from->link("b.txt", *to, "c.txt");
        REQUIRE(fresh.has_value());
        CHECK(*fresh);
        CHECK(read_text(in(dir, "to/c.txt")) == "b");
        REQUIRE(to->unlink("c.txt").has_value());
        CHECK_FALSE(
            dstd::fs::exists(in(dir, "to/c.txt").view()).value_or(true));
    } else {
        CHECK(linked.error().is(dstd::Condition::Unsupported));
    }

    // A plain rename replaces the entry at its name.
    REQUIRE(from->rename("b.txt", *to, "b.txt").has_value());
    CHECK(read_text(in(dir, "to/b.txt")) == "b");
    CHECK_FALSE(to->unlink("nope").has_value());
}

TEST_CASE("walk_strict works below an open directory") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_dir_walk_at");
    dir.create_file("root/tree/a.txt", "a");
    dir.create_file("root/tree/sub/b.txt", "b");
    auto root = dstd::Dir::open(in(dir, "root").view());
    REQUIRE(root.has_value());
    auto tree = root->open_dir("tree");
    REQUIRE(tree.has_value());

    dstd::Vector<dstd::String> seen;
    const auto walked =
        dstd::fs::walk_strict(*tree, dstd::PathView("shown"),
                              [&](dstd::PathView path, dstd::fs::FileKind) {
                                  seen.emplace_back(path.str());
                                  return dstd::fs::WalkAction::Continue;
                              });
    REQUIRE(walked.has_value());
    CHECK(*walked == 3);
    std::sort(seen.begin(), seen.end());
    REQUIRE(seen.size() == 3);
    CHECK(seen[0] == "shown/a.txt");
    CHECK(seen[1] == "shown/sub");
    CHECK(seen[2] == "shown/sub/b.txt");
}

TEST_CASE("walk is depth first and visits a parent before its children") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_walk");
    dir.create_file("root/a.txt", "x");
    dir.create_file("root/sub/b.txt", "x");
    dir.create_file("root/sub/nested/c.txt", "x");

    dstd::Vector<dstd::Path> visited;
    dstd::Map<dstd::Path, dstd::fs::FileKind> kinds;
    const auto walked =
        dstd::fs::walk(in(dir, "root").view(),
                       [&](dstd::PathView path, dstd::fs::FileKind kind) {
                           visited.emplace_back(path.str());
                           kinds[dstd::Path(path)] = kind;
                           return dstd::fs::WalkAction::Continue;
                       });
    REQUIRE(walked.has_value());
    CHECK(*walked == 6);
    CHECK(visited.size() == 6);
    REQUIRE_FALSE(visited.empty());
    CHECK(visited.front() == dir.file("root"));
    CHECK(dstd::Set<dstd::Path>(visited.begin(), visited.end()).size() == 6);
    CHECK(kinds[dir.file("root/sub/nested/c.txt")] == dstd::fs::FileKind::File);
    CHECK(kinds[dir.file("root/sub")] == dstd::fs::FileKind::Directory);

    dstd::Map<dstd::Path, std::size_t> position;
    for (std::size_t at = 0; at < visited.size(); ++at) {
        position[visited[at]] = at;
    }
    for (const dstd::Path& path : visited) {
        const dstd::Path parent(path.view().parent());
        if (position.count(parent) != 0) {
            CHECK(position[parent] < position[path]);
        }
    }
}

TEST_CASE("walk honours SkipDir and Stop") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_walk_actions");
    dir.create_file("root/a.txt", "x");
    dir.create_file("root/sub/b.txt", "x");

    dstd::Vector<dstd::String> visited;
    const auto skipped = dstd::fs::walk(
        in(dir, "root").view(),
        [&](dstd::PathView path, dstd::fs::FileKind kind) {
            visited.emplace_back(path.str());
            const bool is_sub = kind == dstd::fs::FileKind::Directory &&
                                dstd::PathView(path).filename() == "sub";
            return is_sub ? dstd::fs::WalkAction::SkipDir
                          : dstd::fs::WalkAction::Continue;
        });
    REQUIRE(skipped.has_value());
    CHECK(*skipped == 3);
    CHECK(std::find(visited.begin(), visited.end(), dir.file("root/a.txt")) !=
          visited.end());
    CHECK(std::find(visited.begin(), visited.end(),
                    dir.file("root/sub/b.txt")) == visited.end());

    int visits = 0;
    const auto stopped = dstd::fs::walk(
        in(dir, "root").view(), [&](dstd::PathView, dstd::fs::FileKind) {
            ++visits;
            return visits == 2 ? dstd::fs::WalkAction::Stop
                               : dstd::fs::WalkAction::Continue;
        });
    REQUIRE(stopped.has_value());
    CHECK(*stopped == 2);
}

TEST_CASE("walk reports a file and refuses a missing root") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_walk_root");
    dir.create_file("a.txt", "x");

    dstd::Vector<dstd::fs::FileKind> kinds;
    const auto walked = dstd::fs::walk(
        in(dir, "a.txt").view(), [&](dstd::PathView, dstd::fs::FileKind kind) {
            kinds.push_back(kind);
            return dstd::fs::WalkAction::Continue;
        });
    REQUIRE(walked.has_value());
    CHECK(*walked == 1);
    REQUIRE(kinds.size() == 1);
    CHECK(kinds.front() == dstd::fs::FileKind::File);

    const auto missing = dstd::fs::walk(
        in(dir, "nope").view(), [](dstd::PathView, dstd::fs::FileKind) {
            return dstd::fs::WalkAction::Continue;
        });
    dftu_utils_test::expect_condition(missing, dstd::Condition::NotFound);
}

TEST_CASE("walk does not follow a symlinked directory") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_walk_link");
    dir.create_file("root/sub/b.txt", "x");
    REQUIRE(::symlink(dir.file("root/sub").c_str(),
                      dir.file("root/link").c_str()) == 0);

    dstd::Vector<dstd::String> visited;
    const auto walked = dstd::fs::walk(
        in(dir, "root").view(), [&](dstd::PathView path, dstd::fs::FileKind) {
            visited.emplace_back(path.str());
            return dstd::fs::WalkAction::Continue;
        });
    REQUIRE(walked.has_value());
    CHECK(*walked == 4);
    CHECK(std::find(visited.begin(), visited.end(), dir.file("root/link")) !=
          visited.end());
    const auto twice =
        std::count(visited.begin(), visited.end(), dir.file("root/sub/b.txt"));
    CHECK(twice == 1);
}

TEST_CASE("absolute and canonical") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_abs");
    dir.create_file("target.txt", "x");
    REQUIRE(::symlink("target.txt", dir.file("link.txt").c_str()) == 0);

    const dstd::Path expected = dstd::fs::current_path().value() / "child";
    const auto relative_to_cwd = dstd::fs::absolute(dstd::PathView("child"));
    REQUIRE(relative_to_cwd.has_value());
    CHECK(relative_to_cwd->str() == expected.str());

    const auto absolute_path = dstd::fs::absolute(in(dir, "target.txt").view());
    REQUIRE(absolute_path.has_value());
    CHECK(absolute_path->str() == dir.file("target.txt"));

    const auto resolved = dstd::fs::canonical(in(dir, "link.txt").view());
    REQUIRE(resolved.has_value());
    CHECK(resolved->str() ==
          dstd::fs::canonical(dir.file("target.txt")).value().str());

    const auto dot = dstd::fs::canonical(in(dir, ".").view());
    REQUIRE(dot.has_value());
    CHECK(dot->str() == dstd::fs::canonical(dir.path()).value().str());

    const auto missing = dstd::fs::canonical(in(dir, "nope").view());
    dftu_utils_test::expect_condition(missing, dstd::Condition::NotFound);
}

TEST_CASE("space and temp_directory") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_space");

    const auto info = dstd::fs::space(in(dir, ".").view());
    REQUIRE(info.has_value());
    CHECK(info->capacity > 0);
    CHECK(info->free <= info->capacity);
    CHECK(info->available <= info->free);

    const dstd::Path temp = dstd::fs::temp_directory();
    CHECK_FALSE(temp.empty());
    CHECK(temp.view().is_absolute());
    CHECK(dstd::fs::exists(temp.view()).value());
    if (const auto given = common::Env::get("TMPDIR")) {
        CHECK(temp.str() == *given);
    }
}

TEST_CASE("a trailing separator never follows a symlinked directory") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_trailing_sep");
    dir.create_file("victim/keep", "x");
    dir.create_file("victim/sub/deep", "x");
    REQUIRE(::symlink(dir.file("victim").c_str(), dir.file("lnk").c_str()) ==
            0);
    const dstd::Path link(dstd::fmt<"{}/">(dir.file("lnk")));

    dstd::Vector<dstd::String> visited;
    const auto walked = dstd::fs::walk(
        link.view(), [&](dstd::PathView path, dstd::fs::FileKind kind) {
            visited.emplace_back(path.str());
            CHECK(kind == dstd::fs::FileKind::Symlink);
            return dstd::fs::WalkAction::Continue;
        });
    REQUIRE(walked.has_value());
    CHECK(*walked == 1);
    CHECK(visited.size() == 1);

    const auto removed = dstd::fs::remove_all(link.view());
    REQUIRE(removed.has_value());
    CHECK(*removed == 1);
    CHECK(::access(dir.file("lnk").c_str(), F_OK) != 0);
    CHECK(::access(dir.file("victim/keep").c_str(), F_OK) == 0);
    CHECK(::access(dir.file("victim/sub/deep").c_str(), F_OK) == 0);

    REQUIRE(::symlink(dir.file("victim").c_str(), dir.file("lnk2").c_str()) ==
            0);
    dstd::fs::remove(dstd::Path(dstd::fmt<"{}/">(dir.file("lnk2"))).view())
        .discard();
    CHECK(::access(dir.file("victim/keep").c_str(), F_OK) == 0);
}

TEST_CASE("Dir::entries can be listed again and listings do not interfere") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_entries_twice");
    dir.create_file("root/a", "x");
    dir.create_file("root/b", "x");
    dir.create_file("root/c", "x");
    auto handle = dstd::Dir::open(in(dir, "root").view());
    REQUIRE(handle.has_value());

    const auto count = [](dstd::DirEntries& listing) {
        std::size_t seen = 0;
        for (const dstd::DirEntry& entry : listing) {
            (void)entry;
            ++seen;
        }
        return seen;
    };
    auto first = handle->entries();
    REQUIRE(first.has_value());
    CHECK(count(*first) == 3);
    auto second = handle->entries();
    REQUIRE(second.has_value());
    CHECK(count(*second) == 3);

    auto left = handle->entries();
    auto right = handle->entries();
    REQUIRE(left.has_value());
    REQUIRE(right.has_value());
    std::size_t left_seen = 0;
    std::size_t right_seen = 0;
    auto li = left->begin();
    auto ri = right->begin();
    while (li != left->end() || ri != right->end()) {
        if (li != left->end()) {
            ++left_seen;
            ++li;
        }
        if (ri != right->end()) {
            ++right_seen;
            ++ri;
        }
    }
    CHECK(left_seen == 3);
    CHECK(right_seen == 3);
}

TEST_CASE("copy_file refuses to copy a file onto itself") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_copy_self");
    dir.create_file("f", "hello");
    REQUIRE(::symlink(dir.file("f").c_str(), dir.file("sl").c_str()) == 0);
    REQUIRE(::link(dir.file("f").c_str(), dir.file("hard").c_str()) == 0);

    const auto same = copy_in(dir, "f", "f", dstd::fs::CopyMode::Overwrite);
    dftu_utils_test::expect_condition(same, dstd::Condition::InvalidArgument);
    CHECK(read_text(in(dir, "f")) == "hello");

    const auto via_link =
        copy_in(dir, "f", "sl", dstd::fs::CopyMode::Overwrite);
    dftu_utils_test::expect_condition(via_link,
                                      dstd::Condition::InvalidArgument);
    CHECK(read_text(in(dir, "f")) == "hello");

    const auto via_hard =
        copy_in(dir, "hard", "f", dstd::fs::CopyMode::Overwrite);
    dftu_utils_test::expect_condition(via_hard,
                                      dstd::Condition::InvalidArgument);
    CHECK(read_text(in(dir, "f")) == "hello");
}

TEST_CASE("a failed copy leaves no target this call created") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_copy_cleanup");
    dir.create_dir("srcdir");
    const auto failed =
        copy_in(dir, "srcdir", "target", dstd::fs::CopyMode::FailIfExists);
    CHECK_FALSE(failed.has_value());
    CHECK(::access(dir.file("target").c_str(), F_OK) != 0);

    const auto failed_overwrite =
        copy_in(dir, "srcdir", "target2", dstd::fs::CopyMode::Overwrite);
    CHECK_FALSE(failed_overwrite.has_value());
    CHECK(::access(dir.file("target2").c_str(), F_OK) != 0);
}

TEST_CASE("walk and remove_all hold one descriptor per level") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_deep");
    dstd::Path relative("root");
    for (int level = 0; level < 200; ++level) relative /= "d";
    REQUIRE(dstd::fs::create_directories(in(dir, relative.str()).view())
                .has_value());

    struct rlimit saved;
    if (::getrlimit(RLIMIT_NOFILE, &saved) != 0) return;
    struct rlimit lowered = saved;
    lowered.rlim_cur = 256;
    if (::setrlimit(RLIMIT_NOFILE, &lowered) != 0) return;

    const auto walked = dstd::fs::walk(
        in(dir, "root").view(), [](dstd::PathView, dstd::fs::FileKind) {
            return dstd::fs::WalkAction::Continue;
        });
    const auto removed = dstd::fs::remove_all(in(dir, "root").view());
    ::setrlimit(RLIMIT_NOFILE, &saved);

    REQUIRE(walked.has_value());
    CHECK(*walked == 201);
    REQUIRE(removed.has_value());
    CHECK(*removed == 201);
    CHECK(::access(dir.file("root").c_str(), F_OK) != 0);
}

TEST_CASE("is_directory and is_regular_file are false for a missing entry") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_kinds");
    dir.create_file("a.txt", "x");
    dir.create_dir("sub");
    REQUIRE(::symlink("sub", dir.file("dlink").c_str()) == 0);
    REQUIRE(::symlink("a.txt", dir.file("flink").c_str()) == 0);

    CHECK(dstd::fs::is_directory(in(dir, "sub").view()).value());
    CHECK_FALSE(dstd::fs::is_directory(in(dir, "a.txt").view()).value());
    CHECK(dstd::fs::is_directory(in(dir, "dlink").view()).value());
    CHECK_FALSE(dstd::fs::is_directory(in(dir, "nope").view()).value());
    CHECK_FALSE(dstd::fs::is_directory(in(dir, "a.txt/x").view()).value());

    CHECK(dstd::fs::is_regular_file(in(dir, "a.txt").view()).value());
    CHECK(dstd::fs::is_regular_file(in(dir, "flink").view()).value());
    CHECK_FALSE(dstd::fs::is_regular_file(in(dir, "sub").view()).value());
    CHECK_FALSE(dstd::fs::is_regular_file(in(dir, "nope").view()).value());

    if (!running_as_root()) {
        dir.create_dir("locked");
        dir.create_file("locked/inner", "x");
        REQUIRE(::chmod(dir.file("locked").c_str(), 0) == 0);
        const auto denied =
            dstd::fs::is_directory(in(dir, "locked/inner").view());
        ::chmod(dir.file("locked").c_str(), 0700);
        dftu_utils_test::expect_condition(denied, dstd::Condition::Io);
    }
}

TEST_CASE(
    "weakly_canonical resolves the existing prefix and appends the rest") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_weak");
    dir.create_dir("real");
    REQUIRE(::symlink("real", dir.file("link").c_str()) == 0);
    const dstd::Path base = dstd::fs::canonical(dir.path()).value();

    const auto existing = dstd::fs::weakly_canonical(in(dir, "link").view());
    REQUIRE(existing.has_value());
    CHECK(existing->str() == (base / "real").str());

    const auto partial = dstd::fs::weakly_canonical(in(dir, "link/a/b").view());
    REQUIRE(partial.has_value());
    CHECK(partial->str() == (base / "real" / "a" / "b").str());

    const auto dotdot =
        dstd::fs::weakly_canonical(in(dir, "link/a/../b").view());
    REQUIRE(dotdot.has_value());
    CHECK(dotdot->str() == (base / "real" / "b").str());

    const auto trailing = dstd::fs::weakly_canonical(in(dir, "link/a/").view());
    REQUIRE(trailing.has_value());
    CHECK(trailing->str() == (base / "real" / "a").str());

    const auto relative =
        dstd::fs::weakly_canonical(dstd::PathView("no_such_dir/x"));
    REQUIRE(relative.has_value());
    CHECK(relative->str() ==
          (dstd::fs::canonical(".").value() / "no_such_dir" / "x").str());

    const auto empty = dstd::fs::weakly_canonical(dstd::PathView());
    REQUIRE(empty.has_value());
    CHECK(empty->empty());
}

TEST_CASE("copy_tree copies files, directories and symlinks") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_copy_tree");
    dir.create_dir("src");
    dir.create_dir("src/sub");
    dir.create_file("src/a.txt", "alpha");
    dir.create_file("src/sub/b.txt", "beta");
    REQUIRE(::symlink("a.txt", dir.file("src/ln").c_str()) == 0);

    REQUIRE(copy_tree_in(dir, "src", "dst", dstd::fs::CopyMode::FailIfExists)
                .has_value());
    CHECK(read_text(in(dir, "dst/a.txt")) == "alpha");
    CHECK(read_text(in(dir, "dst/sub/b.txt")) == "beta");
    const auto link = dstd::fs::lstat(in(dir, "dst/ln").view());
    REQUIRE(link.has_value());
    CHECK(link->kind == dstd::fs::FileKind::Symlink);
    char target[64] = {};
    const auto got = ::readlink(dir.file("dst/ln").c_str(), target, 63);
    REQUIRE(got > 0);
    CHECK(dstd::String(target, static_cast<std::size_t>(got)) == "a.txt");

    const auto again =
        copy_tree_in(dir, "src", "dst", dstd::fs::CopyMode::FailIfExists);
    CHECK_FALSE(again.has_value());

    dir.create_file("src/a.txt", "changed");
    REQUIRE(copy_tree_in(dir, "src", "dst", dstd::fs::CopyMode::Overwrite)
                .has_value());
    CHECK(read_text(in(dir, "dst/a.txt")) == "changed");
    CHECK(read_text(in(dir, "dst/sub/b.txt")) == "beta");

    REQUIRE(copy_tree_in(dir, "src/a.txt", "single",
                         dstd::fs::CopyMode::FailIfExists)
                .has_value());
    CHECK(read_text(in(dir, "single")) == "changed");

    const auto missing =
        copy_tree_in(dir, "nope", "out", dstd::fs::CopyMode::FailIfExists);
    dftu_utils_test::expect_condition(missing, dstd::Condition::NotFound);
}

TEST_CASE("read_file returns the whole file") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_read_file");
    dir.create_file("a.txt", "hello\nworld\n");
    dir.create_file("empty.txt", "");
    dstd::String big(200000, 'x');
    dir.create_file("big.txt", big);

    const auto text = dstd::fs::read_file(in(dir, "a.txt").view());
    REQUIRE(text.has_value());
    CHECK(*text == "hello\nworld\n");

    const auto empty = dstd::fs::read_file(in(dir, "empty.txt").view());
    REQUIRE(empty.has_value());
    CHECK(empty->empty());

    const auto large = dstd::fs::read_file(in(dir, "big.txt").view());
    REQUIRE(large.has_value());
    CHECK(large->size() == big.size());

    const auto missing = dstd::fs::read_file(in(dir, "nope").view());
    dftu_utils_test::expect_condition(missing, dstd::Condition::NotFound);

    const auto directory = dstd::fs::read_file(in(dir, ".").view());
    CHECK_FALSE(directory.has_value());
}

TEST_CASE("absolute only joins the current directory") {
    char cwd[4096];
    REQUIRE(::getcwd(cwd, sizeof cwd) != nullptr);
    const dstd::Path base(cwd);

    const auto dotted = dstd::fs::absolute(dstd::PathView("a/../b"));
    REQUIRE(dotted.has_value());
    CHECK(dotted->str() == (base / "a" / ".." / "b").str());

    const auto trailing = dstd::fs::absolute(dstd::PathView("x/"));
    REQUIRE(trailing.has_value());
    CHECK(trailing->str() == dstd::fmt<"{}/x/">(base));

    const auto kept = dstd::fs::absolute(dstd::PathView("/p/./q/../r"));
    REQUIRE(kept.has_value());
    CHECK(kept->str() == "/p/./q/../r");
}

TEST_CASE("weakly_canonical ends when the current directory is gone") {
    const pid_t child = ::fork();
    REQUIRE(child >= 0);
    if (child == 0) {
        char templ[] = "/tmp/dstd_fs_gone_XXXXXX";
        if (::mkdtemp(templ) == nullptr) ::_exit(2);
        if (::chdir(templ) != 0) ::_exit(3);
        if (::rmdir(templ) != 0) ::_exit(4);
        const auto result = dstd::fs::weakly_canonical(dstd::PathView("x/y"));
        ::_exit(result.has_value() ? 5 : 0);
    }
    int status = 0;
    bool done = false;
    for (int waited = 0; waited < 50; ++waited) {
        if (::waitpid(child, &status, WNOHANG) == child) {
            done = true;
            break;
        }
        ::usleep(100000);
    }
    if (!done) {
        ::kill(child, SIGKILL);
        ::waitpid(child, &status, 0);
    }
    REQUIRE(done);
    CHECK(WIFEXITED(status));
    CHECK(WEXITSTATUS(status) == 0);
}

TEST_CASE("set_permissions replaces the mode bits it is given") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_permissions");
    dir.create_file("a.txt", "x");
    const dstd::Path file = in(dir, "a.txt");

    REQUIRE(dstd::fs::set_permissions(file.view(), 0600).has_value());
    const auto first = dstd::fs::stat(file.view());
    REQUIRE(first.has_value());
    CHECK((first->mode & 07777) == 0600);

    REQUIRE(dstd::fs::set_permissions(file.view(), 0755).has_value());
    const auto second = dstd::fs::stat(file.view());
    REQUIRE(second.has_value());
    CHECK((second->mode & 07777) == 0755);

    if (!running_as_root()) {
        REQUIRE(dstd::fs::set_permissions(file.view(), 0).has_value());
        const auto denied = dstd::fs::read_file(file.view());
        REQUIRE(dstd::fs::set_permissions(file.view(), 0600).has_value());
        dftu_utils_test::expect_condition(denied, dstd::Condition::Io);
    }

    const auto missing =
        dstd::fs::set_permissions(in(dir, "nope").view(), 0600);
    dftu_utils_test::expect_condition(missing, dstd::Condition::NotFound);

    const auto too_wide = dstd::fs::set_permissions(file.view(), 0100000);
    dftu_utils_test::expect_condition(too_wide,
                                      dstd::Condition::InvalidArgument);
}

TEST_CASE("resize_file truncates and extends a file") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_resize");
    dir.create_file("a.txt", "hello");
    const dstd::Path file = in(dir, "a.txt");

    REQUIRE(dstd::fs::resize_file(file.view(), 2).has_value());
    CHECK(dstd::fs::file_size(file.view()).value() == 2);
    CHECK(read_text(file) == "he");

    REQUIRE(dstd::fs::resize_file(file.view(), 6).has_value());
    CHECK(dstd::fs::file_size(file.view()).value() == 6);
    CHECK(read_text(file) == dstd::String("he\0\0\0\0", 6));

    REQUIRE(dstd::fs::resize_file(file.view(), 0).has_value());
    CHECK(read_text(file).empty());

    const auto missing = dstd::fs::resize_file(in(dir, "nope").view(), 1);
    dftu_utils_test::expect_condition(missing, dstd::Condition::NotFound);

    const auto directory = dstd::fs::resize_file(in(dir, ".").view(), 1);
    dftu_utils_test::expect_condition(directory, dstd::Condition::Io);
}

TEST_CASE("current_path names the working directory") {
    char cwd[4096];
    REQUIRE(::getcwd(cwd, sizeof cwd) != nullptr);
    const dstd::Path base(cwd);

    const auto current = dstd::fs::current_path();
    REQUIRE(current.has_value());
    CHECK(current->str() == base.str());
    CHECK(current->view().is_absolute());
    CHECK(dstd::fs::is_directory(current->view()).value());

    dftu_utils_test::ScopedTestDir dir("dstd_fs_current_path");
    const auto resolved = dstd::fs::canonical(in(dir, ".").view());
    REQUIRE(resolved.has_value());
    REQUIRE(::chdir(dir.path().c_str()) == 0);
    const auto moved = dstd::fs::current_path();
    REQUIRE(::chdir(base.c_str()) == 0);
    REQUIRE(moved.has_value());
    CHECK(moved->str() == resolved->str());
}

TEST_CASE("set_mtime_ns sets the time that mtime_ns reports") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_mtime");
    dir.create_file("a.txt", "x");
    const dstd::Path file = in(dir, "a.txt");
    dir.create_dir("sub");

    struct stat before;
    REQUIRE(::stat(file.c_str(), &before) == 0);
    const std::uint64_t target =
        dstd::fs::mtime_ns(file.view()).value() + 90 * 1000000000ULL;
    REQUIRE(dstd::fs::set_mtime_ns(file.view(), target).has_value());
    CHECK(dstd::fs::mtime_ns(file.view()).value() == target);
    struct stat after;
    REQUIRE(::stat(file.c_str(), &after) == 0);
    CHECK(after.st_atime == before.st_atime);

    REQUIRE(dstd::fs::set_mtime_ns(in(dir, "sub").view(), 123456789ULL)
                .has_value());
    CHECK(dstd::fs::mtime_ns(in(dir, "sub").view()).value() == 123456789ULL);

    const auto missing = dstd::fs::set_mtime_ns(in(dir, "nope").view(), target);
    dftu_utils_test::expect_condition(missing, dstd::Condition::NotFound);
}

TEST_CASE("create_symlink makes a link to a target that need not exist") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_symlink");
    dir.create_file("a.txt", "x");
    const dstd::Path link = in(dir, "link");

    REQUIRE(dstd::fs::create_symlink(dstd::PathView("a.txt"), link.view())
                .has_value());
    const auto info = dstd::fs::lstat(link.view());
    REQUIRE(info.has_value());
    CHECK(info->kind == dstd::fs::FileKind::Symlink);
    CHECK(dstd::fs::file_size(link.view()).value() == 1);
    char text[64] = {};
    const auto got = ::readlink(link.c_str(), text, 63);
    REQUIRE(got > 0);
    CHECK(dstd::String(text, static_cast<std::size_t>(got)) == "a.txt");

    REQUIRE(dstd::fs::create_symlink(dstd::PathView("nope"),
                                     in(dir, "dangling").view())
                .has_value());
    CHECK_FALSE(dstd::fs::exists(in(dir, "dangling").view()).value());
    const auto dangling = dstd::fs::lstat(in(dir, "dangling").view());
    REQUIRE(dangling.has_value());
    CHECK(dangling->kind == dstd::fs::FileKind::Symlink);

    REQUIRE(
        dstd::fs::create_symlink(in(dir, ".").view(), in(dir, "dirlink").view())
            .has_value());
    CHECK(dstd::fs::is_directory(in(dir, "dirlink").view()).value());

    const auto again =
        dstd::fs::create_symlink(dstd::PathView("a.txt"), link.view());
    dftu_utils_test::expect_condition(again, dstd::Condition::Io);
}

TEST_CASE("copy_tree keeps file and directory modes") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_copy_modes");
    dir.create_dir("src");
    dir.create_dir("src/private");
    dir.create_file("src/secret.txt", "s");
    dir.create_file("src/private/inner.txt", "i");
    REQUIRE(::chmod(dir.file("src/secret.txt").c_str(), 0600) == 0);
    REQUIRE(::chmod(dir.file("src/private").c_str(), 0700) == 0);
    REQUIRE(::chmod(dir.file("src/private/inner.txt").c_str(), 0640) == 0);

    REQUIRE(copy_tree_in(dir, "src", "dst", dstd::fs::CopyMode::FailIfExists)
                .has_value());
    const auto mode_of = [&](dstd::StringView name) {
        return dstd::fs::stat(in(dir, name).view())->mode & 07777;
    };
    CHECK(mode_of("dst/secret.txt") == 0600);
    CHECK(mode_of("dst/private") == 0700);
    CHECK(mode_of("dst/private/inner.txt") == 0640);
}

TEST_CASE("match_name") {
    using dstd::fs::match_name;
    CHECK(match_name("*.gz", "a.pfw.gz"));
    CHECK_FALSE(match_name("*.gz", "a.pfw"));
    CHECK_FALSE(match_name("*.gz", "gz"));
    CHECK(match_name("*.gz", ".gz"));
    CHECK(match_name("*", ""));
    CHECK(match_name("", ""));
    CHECK_FALSE(match_name("", "a"));
    CHECK_FALSE(match_name("?", ""));
    CHECK(match_name("?", "a"));
    CHECK(match_name("a?c", "abc"));
    CHECK_FALSE(match_name("a?c", "ac"));
    CHECK(match_name(".dftindex*", ".dftindex"));
    CHECK(match_name(".dftindex*", ".dftindex-cache"));
    CHECK_FALSE(match_name(".dftindex*", "x.dftindex"));
    CHECK(match_name("split", "split"));
    CHECK_FALSE(match_name("split", "splits"));
    CHECK(match_name("a*b*c", "aXbYbZc"));
    CHECK_FALSE(match_name("a*b*c", "aXbYbZ"));
    CHECK(match_name("**", "abc"));
    CHECK_FALSE(match_name("*", "a/b"));
    CHECK_FALSE(match_name("a?b", "a/b"));
    CHECK(match_name("a/b", "a/b"));
    CHECK(match_name("*/b", "/b"));
}

TEST_CASE("glob_match_name classes") {
    using dstd::fs::glob_match_name;
    CHECK(glob_match_name("[abc]", "a"));
    CHECK(glob_match_name("[abc]", "c"));
    CHECK_FALSE(glob_match_name("[abc]", "d"));
    CHECK_FALSE(glob_match_name("[abc]", ""));
    CHECK_FALSE(glob_match_name("[abc]", "ab"));
    CHECK(glob_match_name("t[0-9].gz", "t7.gz"));
    CHECK_FALSE(glob_match_name("t[0-9].gz", "tx.gz"));
    CHECK(glob_match_name("[a-cx-z]", "y"));
    CHECK_FALSE(glob_match_name("[a-cx-z]", "m"));
    CHECK(glob_match_name("[!a-c]", "d"));
    CHECK_FALSE(glob_match_name("[!a-c]", "b"));
    CHECK(glob_match_name("[^a-c]", "d"));
    CHECK_FALSE(glob_match_name("[^a-c]", "b"));
    // A ']' first in the class, and a '-' first or last, are literal.
    CHECK(glob_match_name("[]a]", "]"));
    CHECK(glob_match_name("[]a]", "a"));
    CHECK(glob_match_name("[!]a]", "b"));
    CHECK_FALSE(glob_match_name("[!]a]", "]"));
    CHECK(glob_match_name("[-a]", "-"));
    CHECK(glob_match_name("[a-]", "-"));
    CHECK_FALSE(glob_match_name("[a-]", "b"));
    // An unterminated class is the text '['.
    CHECK(glob_match_name("[abc", "[abc"));
    CHECK_FALSE(glob_match_name("[abc", "a"));
    CHECK(glob_match_name("a[", "a["));
    CHECK(glob_match_name("[]", "[]"));
    // A class is one character, so it never matches '/'.
    CHECK_FALSE(glob_match_name("a[!x]b", "a/b"));
    // Wildcards mix with classes and star runs.
    CHECK(glob_match_name("*[0-9]?.gz", "run3x.gz"));
    CHECK(glob_match_name("**.gz", "a.gz"));
    CHECK(glob_match_name("*", ".hidden"));
    CHECK(glob_match_name("?*", ".hidden"));
    // No escaping: a backslash is itself.
    CHECK(glob_match_name("a\\*", "a\\xyz"));
    CHECK_FALSE(glob_match_name("a\\*", "a*"));
    CHECK(glob_match_name("a\\*", "a\\*"));
}

TEST_CASE("has_glob_chars") {
    using dstd::fs::has_glob_chars;
    CHECK(has_glob_chars("a/*.gz"));
    CHECK(has_glob_chars("a?"));
    CHECK(has_glob_chars("a/[x]"));
    CHECK(has_glob_chars("**"));
    CHECK_FALSE(has_glob_chars("a/b.gz"));
    CHECK_FALSE(has_glob_chars(""));
    CHECK_FALSE(has_glob_chars("a\\b"));
}
