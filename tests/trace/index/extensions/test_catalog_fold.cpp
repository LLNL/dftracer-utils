// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/tuple.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/store/store.h>
#include <dftracer/utils/trace/index/build/chunk_indexer.h>
#include <dftracer/utils/trace/index/build/file_group.h>
#include <dftracer/utils/trace/index/extensions/bloom_fold.h>
#include <dftracer/utils/trace/index/extensions/catalog_fold.h>
#include <dftracer/utils/trace/index/file_charge.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <dftracer/utils/trace/index/record_schema.h>
#include <dftracer/utils/trace/index/store/layout.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/views/coverage.h>
#include <dftracer/utils/trace/views/view.h>
#include <dftracer/utils/trace/views/view_executor.h>
#include <dftracer/utils/trace/views/view_plan.h>
#include <dftracer/utils/trace/views/view_plan_ops.h>
#include <dftracer/utils/trace/views/view_scan.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_runtime.h>
#include <testing_utilities.h>
#include <trace/index/extension_rewrite.h>
#include <trace/views/test_view_common.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <tuple>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::internal;
using namespace dftracer::utils::trace::views;
using namespace dftu_utils_test;
using namespace test_view_common;

namespace {

constexpr int RECORDS = 400;

using Catalog = dstd::Map<dstd::String, dstd::Tuple<int, int, std::uint64_t>>;

dstd::Path write_gz(TestEnvironment& env, dstd::PathView dir,
                    dstd::Span<const dstd::String> lines) {
    const dstd::Path d = env.dir() / dir;
    REQUIRE(dstd::fs::create_directories(d).has_value());
    const dstd::Path plain = d / "t.ndjson";
    {
        dftu_utils_test::FileOut out(plain);
        for (const auto& l : lines) out << l << "\n";
    }
    const dstd::Path gz = dftu_utils_test::with_suffix(plain, ".gz");
    REQUIRE(
        dftu_utils_test::compress_file_to_gzip_multimember(plain, gz, 2048));
    dstd::fs::remove(plain).discard();
    return gz;
}

dstd::Vector<dstd::String> dftracer_lines() {
    dstd::Vector<dstd::String> out;
    for (int i = 0; i < RECORDS; ++i) {
        dstd::String l =
            R"({"ph":1,"name":")" + dstd::String(i % 2 ? "read" : "write") +
            R"(","cat":"POSIX","pid":1,"tid":)" + dstd::to_string(1 + i % 3) +
            R"(,"ts":)" + dstd::to_string(1000 + i * 10) +
            R"(,"dur":5,"args":{"fhash":"f)" + dstd::to_string(i % 4) +
            R"(","size":)" + dstd::to_string(i) + R"(,"opt":)" +
            (i % 5 ? "null" : "1.5") + R"(,"nest":{"a":)" +
            dstd::to_string(i % 7) + R"(,"b":"x"},"arr":[)" +
            dstd::to_string(i) + "," + dstd::to_string(i + 1) +
            R"(],"hhash":"h","e":{},"z":[]}})";
        if (i % 11 == 0)
            l = l.substr(0, l.find(R"("args":)")) + R"("args":{}})";
        out.push_back(std::move(l));
    }
    return out;
}

dstd::Vector<dstd::String> log_lines() {
    dstd::Vector<dstd::String> out;
    for (int i = 0; i < RECORDS; ++i)
        out.push_back(R"({"op":")" + dstd::String(i % 2 ? "read" : "write") +
                      R"(","took":)" + dstd::to_string(i % 7) +
                      R"(.5,"worker":"w)" + dstd::to_string(i % 3) +
                      R"(","status":)" + (i % 11 ? "200" : R"("n/a")") +
                      R"(,"extra":{"k":)" + dstd::to_string(i) + "}}");
    return out;
}

dstd::Vector<dstd::String> genesis_lines() {
    dstd::Vector<dstd::String> out;
    out.push_back(R"({"gtype":"run","run":"ab","app":"laghos","nodes":4})");
    for (int i = 0; i < RECORDS; ++i)
        out.push_back(R"({"gtype":"func","run":"ab","ts":)" +
                      dstd::to_string(i) + R"(,"v":{"p50":)" +
                      dstd::to_string(i / 30) + R"(,"p99":)" +
                      dstd::to_string(i / 30 + 5) + R"(},"count":)" +
                      dstd::to_string(i % 7) + "}");
    return out;
}

void register_log_schema() {
    dftu_utils_test::ok_ref(trace::index::register_schema(
        "id: cf_log\n"
        "fields:\n"
        "  op: {type: string}\n"
        "  took: {type: float, role: duration, unit: s}\n"
        "  worker: {type: string, role: entity}\n"
        "  status: {type: json, optional: true}\n",
        "test_catalog_fold"));
}

bool has_catalog(dstd::PathView gz) {
    const auto snapshot =
        dftu_utils_test::index_snapshot(determine_index_path(gz));
    const auto file = dftu_utils_test::find_indexed_file(snapshot, gz);
    return file &&
           trace::index::extension_current(
               snapshot, *file, trace::index::store::IndexExtension::Catalog);
}

Catalog catalog_of(dstd::PathView gz) {
    const auto snapshot =
        dftu_utils_test::index_snapshot(determine_index_path(gz));
    const auto file = dftu_utils_test::require_indexed_file(snapshot, gz);
    Catalog out;
    for (const auto& [path, stat] :
         dftu_utils_test::index_take(trace::index::catalog(snapshot, file)))
        out[dstd::String(path.data(), path.size())] = {
            static_cast<int>(stat.type), stat.seen, stat.count};
    return out;
}

void build_full(dstd::PathView gz, dstd::StringView schema = "") {
    trace::index::IndexerOptions o;
    o.checkpoint_size = 2048;
    o.schema = schema;
    dftu_utils_test::ok(
        dftu_utils_test::ok(trace::index::Indexer::open(
                                {dstd::String(dstd::StringView(gz))}, o))
            .build());
}

void build_no_bloom(dstd::PathView gz) {
    trace::index::IndexerOptions o;
    o.checkpoint_size = 2048;
    o.bloom = dstd::nullopt;
    dftu_utils_test::ok(
        dftu_utils_test::ok(trace::index::Indexer::open(
                                {dstd::String(dstd::StringView(gz))}, o))
            .build());
}

// Drops the file's copy of `ext`.
void drop_extension(dstd::PathView gz,
                    trace::index::store::IndexExtension ext) {
    const auto opened =
        dftu_utils_test::open_test_index(determine_index_path(gz));
    auto build = dftu_utils_test::rebuild_test_file(opened, gz);
    build.keep_older_copies();
    build.clear(ext);
    dftu_utils_test::commit_test_build(build);
}

// Drops the file's catalog, as an index built before every build wrote one.
void drop_catalog(dstd::PathView gz) {
    drop_extension(gz, trace::index::store::IndexExtension::Catalog);
    REQUIRE_FALSE(has_catalog(gz));
}

// The args columns of the plan's schema.
dstd::Vector<dstd::String> args_of(const View& v) {
    dstd::Vector<dstd::String> out;
    for (const dstd::String& name : v.lazy().schema())
        if (dstd::StringView(name).starts_with("args.")) out.push_back(name);
    return out;
}

// Records whose args hold `a` and, with `with_b`, also `b`; with `with_old`,
// also `old`.
dstd::Vector<dstd::String> ab_lines(int from, bool with_b,
                                    bool with_old = false) {
    dstd::Vector<dstd::String> out;
    for (int i = from; i < from + RECORDS / 2; ++i)
        out.push_back(R"({"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,)"
                      R"("ts":)" +
                      dstd::to_string(1000 + i * 10) +
                      R"(,"dur":5,"args":{"a":)" + dstd::to_string(i) +
                      (with_old ? R"(,"old":1)" : "") +
                      (with_b ? R"(,"b":"x"}})" : "}}"));
    return out;
}

// Path-decoded records whose `sizes` holds [i] and, with `wide`,
// [i, 100000 + i].
dstd::Vector<dstd::String> sizes_lines(int from, bool wide) {
    dstd::Vector<dstd::String> out;
    for (int i = from; i < from + RECORDS / 2; ++i)
        out.push_back(
            R"({"op":"read","sizes":[)" + dstd::to_string(i) +
            (wide ? "," + dstd::to_string(100000 + i) : dstd::String()) + "]}");
    return out;
}

// Metadata records only, which never enter the catalog: a full scan finds no
// catalog path.
dstd::Vector<dstd::String> bare_lines() {
    dstd::Vector<dstd::String> out;
    for (int i = 0; i < RECORDS; ++i)
        out.push_back(R"({"ph":"M","name":"thread_name","pid":1,"tid":)" +
                      dstd::to_string(i) + R"(,"args":{"name":"t"}})");
    return out;
}

// Appends the bytes of `tail` to `gz`, as whole gzip members.
void append_members(dstd::PathView gz, dstd::PathView tail) {
    const auto added = dftu_utils_test::ok(dstd::fs::read_file(tail));
    REQUIRE(dstd::fs::append_file(gz, added).has_value());
}

bool has_rowset(dstd::PathView gz) {
    const auto snapshot =
        dftu_utils_test::index_snapshot(determine_index_path(gz));
    const auto file = dftu_utils_test::find_indexed_file(snapshot, gz);
    return file &&
           trace::index::extension_current(
               snapshot, *file, trace::index::store::IndexExtension::Rowset);
}

// Makes every directory of the index of `gz` read-only while it lives, so no
// writer can start and no catalog write lands. The open stores close first:
// an open writer keeps writing through its open files. `locked` is false
// where permissions do not bind (root).
struct ReadOnlyIndex {
    dstd::Vector<dstd::Path> dirs;
    bool locked = false;
    explicit ReadOnlyIndex(dstd::PathView gz) {
        REQUIRE(store::Store::close_all().has_value());
        const dstd::Path root =
            trace::index::store_of(determine_index_path(gz));
        REQUIRE(dstd::fs::is_directory(root).value_or(false));
        REQUIRE(dstd::fs::walk(root, [&](dstd::PathView path,
                                         dstd::fs::FileKind kind) {
                    if (kind == dstd::fs::FileKind::Directory)
                        dirs.emplace_back(path);
                    return dstd::fs::WalkAction::Continue;
                }).has_value());
        for (auto it = dirs.rbegin(); it != dirs.rend(); ++it)
            REQUIRE(dstd::fs::set_permissions(*it, 0550).has_value());
        const dstd::Path probe = root / "probe";
        locked = !dstd::fs::create_directory(probe).has_value();
        if (!locked) dstd::fs::remove(probe).discard();
    }
    ~ReadOnlyIndex() {
        for (const auto& d : dirs) dstd::fs::set_permissions(d, 0750).discard();
    }
    ReadOnlyIndex(const ReadOnlyIndex&) = delete;
    ReadOnlyIndex& operator=(const ReadOnlyIndex&) = delete;
};

// The chunks the scans of `v` read while `call` runs.
template <class Call>
std::uint64_t scanned_by(const View& v, Call&& call) {
    auto counter = dstd::make_shared<ScanCounter>();
    call(v.count_scans(counter));
    return counter->chunks_scanned.load();
}

// The catalogs the plan of `v` keeps from its scans.
std::size_t scanned_entries(const View& v) {
    const auto held =
        trace::views::detail::scan_plan_of(v)->scanned_catalogs->get();
    return held ? held->size() : 0;
}

// The chunks one full schema scan of `twin` reads: a writable index with no
// catalog, which the scan writes.
std::uint64_t full_scan_chunks(dstd::PathView twin) {
    REQUIRE_FALSE(has_catalog(twin));
    const std::uint64_t chunks = scanned_by(view_of(twin), [](const View& v) {
        (void)dftu_utils_test::ok(v.columns());
    });
    REQUIRE(has_catalog(twin));
    return chunks;
}

bool lists(dstd::Span<const dstd::String> names, dstd::StringView name) {
    return std::find(names.begin(), names.end(), name) != names.end();
}

// A legacy index of `lines`: built with no bloom tier, then its catalog
// dropped, as an index built before every build wrote one.
dstd::Path legacy_gz(TestEnvironment& env, dstd::PathView dir,
                     dstd::Span<const dstd::String> lines) {
    const dstd::Path gz = write_gz(env, dir, lines);
    build_no_bloom(gz);
    drop_catalog(gz);
    return gz;
}

void expect_scan_catalog_equals_build(dstd::Span<const dstd::String> lines,
                                      dstd::StringView schema) {
    TestEnvironment env(10);
    const dstd::Path scanned = write_gz(env, "scanned", lines);
    const dstd::Path built = write_gz(env, "built", lines);
    build_full(built, schema);
    REQUIRE(has_catalog(built));

    (void)view_of(scanned, schema).collect().get();
    REQUIRE(has_catalog(scanned));
    const Catalog want = catalog_of(built);
    CHECK(want.size() >= 5);
    CHECK(catalog_of(scanned) == want);
}

// Rewrites the file's catalog with one more path, as the build wrote it.
void plant_sentinel(dstd::PathView gz) {
    extension_rewrite_helpers::rewrite_extension(
        gz, determine_index_path(gz),
        trace::index::store::IndexExtension::Catalog,
        [](auto& build, const auto& snapshot, const auto& file) {
            for (const auto& [path, stat] : dftu_utils_test::index_take(
                     trace::index::catalog(snapshot, file)))
                trace::index::put_catalog_path(build, path, stat);
            trace::index::put_catalog_path(build, "zz.sentinel",
                                           trace::index::store::PathStat{});
        });
}

bool has_sentinel(dstd::PathView gz) {
    return catalog_of(gz).count("zz.sentinel") == 1;
}

trace::index::SourceStat members_stat(dstd::PathView gz) {
    return dftu_utils_test::require_indexed_file(
               dftu_utils_test::index_snapshot(determine_index_path(gz)), gz)
        .stat();
}

// Publishes a catalog of `path` for `gz`, as a scan of the members of `stat`
// writes it.
void publish_catalog(dstd::PathView gz, const trace::index::SourceStat& stat,
                     dstd::StringView path) {
    const auto opened =
        dftu_utils_test::open_test_index(determine_index_path(gz));
    auto build = dftu_utils_test::index_take(
        opened.build(dftu_utils_test::index_key(gz), stat));
    trace::index::store::PathStat seen;
    trace::index::extensions::observe_catalog_path(
        seen, static_cast<std::uint8_t>(trace::index::store::PathType::Int));
    trace::index::put_catalog_path(build, path, seen);
    build.finish(trace::index::store::IndexExtension::Catalog, 0);
    dftu_utils_test::commit_test_build(build);
}

// Publishes a ready catalog of `path` for `gz` that records no source, as no
// build of this version writes one.
void publish_sourceless_catalog(dstd::PathView gz, dstd::StringView path) {
    auto opened = dftu_utils_test::ok(
        store::Store::open(trace::index::store_of(determine_index_path(gz))));
    const auto ns = dftu_utils_test::ok(opened.ns(
        trace::index::ext_spec(trace::index::store::IndexExtension::Catalog)));
    const dstd::String key = dftu_utils_test::index_key(gz);
    const store::ScopeKey scope = store::ScopeKey::file(key);
    dstd::String record(
        1, static_cast<char>(trace::index::store::layout::catalog_kind::PATH));
    record.append(path);
    trace::index::store::PathStat seen;
    trace::index::extensions::observe_catalog_path(
        seen, static_cast<std::uint8_t>(trace::index::store::PathType::Int));
    const dstd::String body =
        trace::index::store::layout::encode_path_stat(seen);
    store::Batch batch = opened.building_batch(ns, scope);
    batch.put(dstd::ByteView(record), dstd::ByteView(body));
    dftu_utils_test::ok(
        default_runtime().submit(opened.commit(std::move(batch))).get());
    const store::Publish target{&ns, &scope, 0, nullptr};
    dftu_utils_test::ok(default_runtime()
                            .submit(opened.publish(
                                dstd::Span<const store::Publish>(&target, 1)))
                            .get());
}

// The catalog paths of `gz` that start with `prefix`.
int count_prefixed(dstd::PathView gz, dstd::StringView prefix) {
    int n = 0;
    for (const auto& [path, stat] : catalog_of(gz))
        n += dstd::StringView(path).starts_with(prefix) ? 1 : 0;
    return n;
}

#if DFTRACER_UTILS_TEST_PROBES
// Holds each batch of every file but `first` until a unit of `first` sealed,
// so a cancel that comes then finds the other file unfinished.
struct SealHold {
    static inline std::mutex mu;
    static inline std::condition_variable cv;
    static inline dstd::String first;
    static inline bool sealed = false;
    static inline bool other = false;
    static inline std::atomic<int> held{0};

    static void reset(dstd::StringView file) {
        const std::lock_guard<std::mutex> lock(mu);
        first = dstd::String(file);
        sealed = false;
        other = false;
        held = 0;
    }
    static bool first_sealed() {
        const std::lock_guard<std::mutex> lock(mu);
        return sealed;
    }
    static void probe(const trace::views::detail::ScanUnit& unit,
                      bool is_sealed) {
        std::unique_lock<std::mutex> lock(mu);
        if (unit.file_path.str() == first) {
            if (is_sealed) {
                sealed = true;
                cv.notify_all();
            } else if (default_runtime_threads() > 1) {
                // It seals only once the other file is under way.
                cv.wait_for(lock, std::chrono::seconds(30),
                            [] { return other; });
            }
            return;
        }
        if (is_sealed || sealed) return;
        other = true;
        cv.notify_all();
        if (cv.wait_for(lock, std::chrono::seconds(30), [] { return sealed; }))
            ++held;
    }
};
#endif

// Appends `tail` to `gz` and indexes it when the scan it rides finalizes, so
// the folds after it finalize after the append.
class AppendAtFinalize : public trace::views::detail::UnitlessFold {
   public:
    AppendAtFinalize(dstd::Path gz, dstd::Path tail,
                     dstd::SharedPtr<std::atomic<bool>> done)
        : gz_(std::move(gz)), tail_(std::move(tail)), done_(std::move(done)) {}

    bool accepts(const trace::views::detail::ScanShape&) const override {
        return true;
    }
    bool wants_metadata() const override { return false; }
    dstd::UniquePtr<trace::views::detail::Fold> slice() const override {
        return dstd::make_unique<AppendAtFinalize>(gz_, tail_, done_);
    }
    dstd::Result<void> step(const trace::views::detail::FoldBatch&) override {
        return {};
    }
    dstd::Result<void> merge(trace::views::detail::Fold&) override {
        return {};
    }
    coro::CoroTask<dstd::Result<bool>> finalize(
        const trace::views::detail::CoverageSet&) override {
        // The build blocks on the runtime, so it runs off its workers.
        dstd::Thread appender([this] {
            append_members(gz_, tail_);
            build_no_bloom(gz_);
            done_->store(true);
        });
        appender.join();
        co_return false;
    }

   private:
    dstd::Path gz_;
    dstd::Path tail_;
    dstd::SharedPtr<std::atomic<bool>> done_;
};

#if DFTRACER_UTILS_TEST_PROBES
// Appends `tail` to `gz` and indexes it once, right after the bloom fold
// found the members it read still current and before it writes.
struct AppendAtBloomCheck {
    static inline dstd::Path gz;
    static inline dstd::Path tail;
    static inline std::atomic<int> fired{0};

    static void probe(dstd::StringView file) {
        if (file != gz.str() || fired.fetch_add(1) != 0) return;
        // The build blocks on the runtime, so it runs off its workers.
        dstd::Thread appender([] {
            append_members(gz, tail);
            build_no_bloom(gz);
        });
        appender.join();
    }
};

// Builds the index of `gz` with the schema cf_log once, right after the bloom
// fold checked it.
struct BuildAtBloomCheck {
    static inline dstd::Path gz;
    static inline std::atomic<int> fired{0};

    static void probe(dstd::StringView file) {
        if (file != gz.str() || fired.fetch_add(1) != 0) return;
        dstd::Thread builder([] { build_full(gz, "cf_log"); });
        builder.join();
    }
};

// Appends `tail` to `gz` and indexes it once, after the first unit of `gz`
// that a scan sealed.
struct AppendAtSeal {
    static inline dstd::Path gz;
    static inline dstd::Path tail;
    static inline std::atomic<int> fired{0};

    static void probe(const trace::views::detail::ScanUnit& unit, bool sealed) {
        if (!sealed || unit.file_path != gz || fired.fetch_add(1) != 0) return;
        dstd::Thread appender([] {
            append_members(gz, tail);
            build_no_bloom(gz);
        });
        appender.join();
    }
};
#endif

// `lines` with each record's name set to `name`.
dstd::Vector<dstd::String> renamed(dstd::Vector<dstd::String> lines,
                                   dstd::StringView name) {
    const dstd::StringView from = R"("name":"read")";
    for (auto& line : lines) {
        const auto at = line.find(from);
        REQUIRE(at != dstd::String::npos);
        line.replace(at, from.size(), dstd::fmt<"\"name\":\"{}\"">(name));
    }
    return lines;
}

}  // namespace

TEST_SUITE("CatalogFold") {
    TEST_CASE("one collect of a dftracer trace writes the full build catalog") {
        expect_scan_catalog_equals_build(dftracer_lines(), "");
    }

    TEST_CASE("one collect of a path trace writes the full build catalog") {
        register_log_schema();
        expect_scan_catalog_equals_build(log_lines(), "cf_log");
    }

    TEST_CASE("a scan catalog lists the paths of lines a DOM parse refuses") {
        register_log_schema();
        TestEnvironment env(10);
        auto lines = log_lines();
        lines.push_back(
            R"({"op":"x\q","took":1,"worker":"w","extra":{"onlyA":1}})");
        lines.push_back(
            R"({"op":"y","took":1e400,"worker":"w","extra":{"onlyB":1}})");
        lines.push_back(
            dstd::String("{\"op\":\"z\xff\",\"took\":1,\"worker\":\"w\","
                         "\"extra\":{\"onlyC\":1}}"));
        const dstd::Path gz = write_gz(env, "r", lines);
        (void)view_of(gz, "cf_log").duql(R"(op == "read")").collect().get();
        REQUIRE_FALSE(has_catalog(gz));
        (void)view_of(gz, "cf_log").collect().get();
        REQUIRE(has_catalog(gz));
        const Catalog got = catalog_of(gz);
        for (const char* path : {"extra.onlyA", "extra.onlyB", "extra.onlyC"}) {
            CAPTURE(path);
            CHECK(got.count(path) == 1);
        }
    }

    TEST_CASE("a filtered first query writes no catalog until a full scan") {
        TestEnvironment env(10);
        const dstd::Path gz = write_gz(env, "f", dftracer_lines());
        (void)view_of(gz).duql(R"(name == "read")").collect().get();
        CHECK_FALSE(has_catalog(gz));
        (void)view_of(gz).collect().get();
        CHECK(has_catalog(gz));
    }

    TEST_CASE("a second collect leaves the catalog alone") {
        TestEnvironment env(10);
        const dstd::Path gz = write_gz(env, "s", dftracer_lines());
        (void)view_of(gz).collect().get();
        REQUIRE(has_catalog(gz));
        plant_sentinel(gz);
        (void)view_of(gz).collect().get();
        CHECK(catalog_of(gz).count("zz.sentinel") == 1);
    }

    TEST_CASE("columns on a fresh trace list every path and scan once") {
        TestEnvironment env(10);
        const dstd::Path gz = write_gz(env, "c", dftracer_lines());
        {
            // A query-built index holds no catalog.
            (void)view_of(gz).duql(R"(name == "read")").collect().get();
            REQUIRE_FALSE(has_catalog(gz));
        }
        const auto cols = dftu_utils_test::ok(view_of(gz).columns());
        REQUIRE(has_catalog(gz));
        const dstd::Path built = write_gz(env, "cb", dftracer_lines());
        build_full(built);
        CHECK(cols.size() > 7);
        CHECK(cols == dftu_utils_test::ok(view_of(built).columns()));

        // A rewrite would drop the sentinel.
        plant_sentinel(gz);
        CHECK(dftu_utils_test::ok(view_of(gz).columns()) ==
              dftu_utils_test::ok(view_of(gz).columns()));
        CHECK(has_sentinel(gz));
    }

    TEST_CASE("only the file without a catalog is scanned") {
        TestEnvironment env(10);
        const dstd::Path have = write_gz(env, "have", dftracer_lines());
        const dstd::Path fresh = write_gz(env, "fresh", dftracer_lines());
        (void)view_of(have).collect().get();
        REQUIRE(has_catalog(have));
        plant_sentinel(have);
        (void)view_of(fresh).duql(R"(name == "read")").collect().get();
        REQUIRE_FALSE(has_catalog(fresh));

        dstd::Vector<ViewFile> files;
        files.push_back({have, determine_index_path(have)});
        files.push_back({fresh, determine_index_path(fresh)});
        (void)View::from_files(std::move(files)).columns();
        CHECK(has_catalog(fresh));
        CHECK(has_sentinel(have));
    }

    TEST_CASE("a build with no bloom tier writes the full build catalog") {
        TestEnvironment env(10);
        const dstd::Path plain = write_gz(env, "nb", dftracer_lines());
        const dstd::Path full = write_gz(env, "fb", dftracer_lines());
        build_full(full);
        build_no_bloom(plain);
        REQUIRE(has_catalog(plain));
        CHECK(catalog_of(plain) == catalog_of(full));
        // Every schema call reads it: no scan rewrites it.
        plant_sentinel(plain);
        const auto lazy = args_of(view_of(plain));
        CHECK(lazy.size() > 5);
        CHECK(lazy == args_of(view_of(full)));
        CHECK(args_of(view_of(plain).duql(R"(name == "read")")) == lazy);
        CHECK(dftu_utils_test::ok(view_of(plain).column_info()).size() ==
              dftu_utils_test::ok(view_of(plain).columns()).size());
        CHECK(has_sentinel(plain));
    }

    TEST_CASE("every schema call lists the args of an index with no catalog") {
        TestEnvironment env(10);
        const dstd::Path gz = write_gz(env, "old", dftracer_lines());
        const dstd::Path full = write_gz(env, "ob", dftracer_lines());
        build_full(full);
        build_no_bloom(gz);
        drop_catalog(gz);
        // The filtered lazy schema first, before any columns() call: it scans
        // once for the full catalog, never a filtered one.
        const auto lazy = args_of(view_of(gz).duql(R"(name == "read")"));
        REQUIRE(has_catalog(gz));
        CHECK(catalog_of(gz) == catalog_of(full));
        CHECK(lazy == args_of(view_of(full)));
        CHECK(args_of(view_of(gz)) == lazy);
        CHECK(dftu_utils_test::ok(view_of(gz).columns()) ==
              dftu_utils_test::ok(view_of(full).columns()));
        CHECK(dftu_utils_test::ok(view_of(gz).column_info()).size() ==
              dftu_utils_test::ok(view_of(full).column_info()).size());
    }

    TEST_CASE("a no-bloom append folds the new members into the catalog") {
        TestEnvironment env(10);
        // `old` is only in the first members, `b` only in the new ones.
        const dstd::Path gz = write_gz(env, "ap", ab_lines(0, false, true));
        const dstd::Path tail = write_gz(env, "tl", ab_lines(RECORDS, true));
        const dstd::Path whole = write_gz(env, "wh", ab_lines(0, false, true));
        append_members(whole, tail);
        build_no_bloom(gz);
        REQUIRE(has_catalog(gz));
        REQUIRE(catalog_of(gz).count("args.b") == 0);
        append_members(gz, tail);
        build_no_bloom(gz);
        // The build appended the members: a row set needs a rebuild.
        CHECK_FALSE(has_rowset(gz));
        REQUIRE(has_catalog(gz));
        build_no_bloom(whole);
        REQUIRE(has_rowset(whole));
        const Catalog got = catalog_of(gz);
        CHECK(got == catalog_of(whole));
        REQUIRE(got.count("args.a") == 1);
        REQUIRE(got.count("args.b") == 1);
        REQUIRE(got.count("args.old") == 1);
        CHECK(std::get<2>(got.at("args.a")) == std::uint64_t{RECORDS});
        CHECK(std::get<2>(got.at("args.b")) == std::uint64_t{RECORDS / 2});
        CHECK(std::get<2>(got.at("args.old")) == std::uint64_t{RECORDS / 2});
        const dstd::Vector<dstd::String> want{"args.a", "args.b", "args.old"};
        CHECK(args_of(view_of(gz)) == want);
        CHECK(dftu_utils_test::ok(view_of(gz).columns()) ==
              dftu_utils_test::ok(view_of(whole).columns()));
    }

    TEST_CASE("an append to an index with no catalog leaves it to a scan") {
        TestEnvironment env(10);
        const dstd::Path gz = write_gz(env, "an", ab_lines(0, false));
        const dstd::Path tail = write_gz(env, "at", ab_lines(RECORDS, true));
        build_no_bloom(gz);
        drop_catalog(gz);
        append_members(gz, tail);
        build_no_bloom(gz);
        CHECK_FALSE(has_rowset(gz));
        // A catalog of the new members alone would miss the old ones.
        CHECK_FALSE(has_catalog(gz));
        const dstd::Vector<dstd::String> want{"args.a", "args.b"};
        CHECK(args_of(view_of(gz)) == want);
        REQUIRE(has_catalog(gz));
        CHECK(std::get<2>(catalog_of(gz).at("args.a")) ==
              std::uint64_t{RECORDS});
    }

    TEST_CASE("a read-only index with no catalog is scanned once per plan") {
        TestEnvironment env(10);
        const dstd::Path gz = legacy_gz(env, "ro", dftracer_lines());
        const dstd::Path tail = write_gz(env, "rt", ab_lines(RECORDS, true));
        const dstd::Path full = write_gz(env, "rb", dftracer_lines());
        const dstd::Path grown = write_gz(env, "rg", dftracer_lines());
        append_members(grown, tail);
        build_full(full);
        build_full(grown);
        const auto want_cols = dftu_utils_test::ok(view_of(full).columns());
        const auto want_info = dftu_utils_test::ok(view_of(full).column_info());
        const auto want_args = args_of(view_of(full));
        const auto want_grown = dftu_utils_test::ok(view_of(grown).columns());
        REQUIRE(want_args.size() > 5);
        REQUIRE(lists(want_grown, "b"));
        // Writable twins of the same bytes and builds give the chunk count of
        // one full scan, before and after the append.
        const std::uint64_t chunks =
            full_scan_chunks(legacy_gz(env, "rc", dftracer_lines()));
        const dstd::Path grown_twin = legacy_gz(env, "rd", dftracer_lines());
        append_members(grown_twin, tail);
        build_no_bloom(grown_twin);
        const std::uint64_t grown_chunks = full_scan_chunks(grown_twin);
        REQUIRE(chunks > 1);
        REQUIRE(grown_chunks > chunks);
        auto counter = dstd::make_shared<ScanCounter>();
        const View v = view_of(gz).count_scans(counter);
        bool was_locked = false;
        {
            ReadOnlyIndex locked(gz);
            was_locked = locked.locked;
            CHECK(dftu_utils_test::ok(v.columns()) == want_cols);
            CHECK(counter->chunks_scanned.load() == chunks);
            if (locked.locked) {
                CHECK_FALSE(has_catalog(gz));
                CHECK(scanned_entries(v) == 1);
            }
            // The plan scans no more, whatever schema calls follow.
            CHECK(dftu_utils_test::ok(v.column_info()).size() ==
                  want_info.size());
            CHECK(args_of(v) == want_args);
            CHECK(args_of(v.duql(R"(name == "read")")) == want_args);
            CHECK(dftu_utils_test::ok(v.columns()) == want_cols);
            CHECK(counter->chunks_scanned.load() == chunks);
            // A new plan scans once more: the index kept no catalog.
            if (locked.locked)
                CHECK(scanned_by(view_of(gz), [&](const View& w) {
                          CHECK(args_of(w) == want_args);
                      }) == chunks);
        }
        // Where permissions do not bind, the first half wrote the catalog.
        if (!was_locked) return;
        // The file grows: the kept catalog is of the old members only.
        append_members(gz, tail);
        build_no_bloom(gz);
        REQUIRE_FALSE(has_catalog(gz));
        {
            ReadOnlyIndex locked(gz);
            const std::uint64_t before = counter->chunks_scanned.load();
            CHECK(dftu_utils_test::ok(v.columns()) == want_grown);
            CHECK(counter->chunks_scanned.load() - before == grown_chunks);
            if (locked.locked) CHECK(scanned_entries(v) == 1);
        }
    }

    TEST_CASE("a schema call on a writable index keeps no scanned catalog") {
        TestEnvironment env(10);
        const dstd::Path gz = legacy_gz(env, "wr", dftracer_lines());
        const View v = view_of(gz);
        CHECK(lists(dftu_utils_test::ok(v.columns()), "size"));
        REQUIRE(has_catalog(gz));
        // The index holds it: the plan keeps no second copy.
        CHECK(scanned_entries(v) == 0);
    }

    TEST_CASE("a read with another schema keeps the paths of its scan") {
        TestEnvironment env(10);
        register_log_schema();
        const dstd::Path gz = legacy_gz(env, "as", log_lines());
        const View other = view_of(gz, "generic");
        const std::uint64_t chunks = scanned_by(other, [](const View& v) {
            CHECK(lists(dftu_utils_test::ok(v.columns()), "extra.k"));
        });
        CHECK(chunks > 0);
        // The index is of cf_log, so it takes no catalog of this scan.
        CHECK_FALSE(has_catalog(gz));
        CHECK(lists(dftu_utils_test::ok(view_of(gz).columns()), "extra.k"));
        CHECK(has_catalog(gz));
    }

    TEST_CASE("a viewer lists the columns an append added after its scan") {
        TestEnvironment env(10);
        const dstd::Path gz = legacy_gz(env, "sv", ab_lines(0, false));
        const dstd::Path tail = write_gz(env, "st", ab_lines(RECORDS, true));
        const View v = view_of(gz);
        const auto before = dftu_utils_test::ok(v.columns());
        REQUIRE(lists(before, "a"));
        REQUIRE_FALSE(lists(before, "b"));
        REQUIRE(has_catalog(gz));
        append_members(gz, tail);
        build_no_bloom(gz);
        REQUIRE(has_catalog(gz));
        // The same viewer reads the index, which now lists `b` too.
        CHECK(lists(dftu_utils_test::ok(v.columns()), "b"));
        bool info_has_b = false;
        for (const auto& c : dftu_utils_test::ok(v.column_info()))
            info_has_b |= c.name == "b";
        CHECK(info_has_b);
    }

    // The two orders of a schema scan and a no-bloom append of one file, each
    // driven step by step.
    TEST_CASE("an append drops a catalog a scan wrote for the old members") {
        TestEnvironment env(10);
        const dstd::Path gz = legacy_gz(env, "ad", ab_lines(0, false));
        const auto old_snapshot =
            dftu_utils_test::index_snapshot(determine_index_path(gz));
        const auto old_file =
            dftu_utils_test::require_indexed_file(old_snapshot, gz);
        dstd::StringIntern intern;
        trace::index::extensions::CatalogFold append(intern, 0);
        append.continue_file(&old_snapshot, &old_file);
        // The scan publishes after the append took its snapshot.
        {
            auto scan = dftu_utils_test::rebuild_test_file(
                dftu_utils_test::open_test_index(determine_index_path(gz)), gz);
            trace::index::put_catalog_path(scan, "args.a",
                                           trace::index::store::PathStat{});
            scan.finish(trace::index::store::IndexExtension::Catalog, 0);
            dftu_utils_test::commit_test_build(scan);
        }
        REQUIRE(has_catalog(gz));
        auto build = dftu_utils_test::rebuild_test_file(
            dftu_utils_test::open_test_index(determine_index_path(gz)), gz);
        REQUIRE(append.write(build).has_value());
        build.keep_older_copies();
        dftu_utils_test::commit_test_build(build);
        CHECK_FALSE(has_catalog(gz));
    }

    // A list of every path takes more than the file has left, and a step of
    // them does not.
    TEST_CASE("a fresh catalog goes into the build with no list of its paths") {
        constexpr std::uint64_t CAP = std::uint64_t{1} << 30;
        constexpr std::size_t PATHS = 2'000'000;
        // Room for the puts that wait for a stage. A path and its stat take
        // twice a view.
        constexpr std::uint64_t LEFT = PATHS * sizeof(dstd::StringView) * 3 / 2;
        TestEnvironment env(10);
        const dstd::Path gz = legacy_gz(env, "fresh", ab_lines(0, false));
        const memory::PoolHandle pool = memory::detail::current_pool().child(
            "test catalog", memory::PoolKind::Results);
        const auto charge = dstd::make_shared<trace::index::FileCharge>(CAP);
        charge->measure(pool.get());
        {
            const memory::detail::Scope in_pool(*pool);
            dstd::StringIntern intern;
            trace::index::extensions::CatalogFold fold(intern, 0);
            dstd::Vector<trace::views::detail::FoldEvent> events(1);
            for (std::size_t i = 0; i < PATHS; ++i)
                events[0].schema_leaves.push_back(
                    {intern.get_or_insert(dstd::fmt<"args.p{}">(i)), 1});
            events[0].phase = trace::RecordPhase::Complete;
            trace::views::detail::ScanUnit unit;
            unit.file_path = gz;
            dftu_utils_test::ok(
                fold.step(trace::views::detail::FoldBatch{events, unit}));
            auto build = dftu_utils_test::rebuild_test_file(
                dftu_utils_test::open_test_index(determine_index_path(gz)), gz);
            trace::index::charge_to(build, charge);
            trace::index::stage_in(build, pool.get());
            auto other = charge->open(CAP - charge->exact() - LEFT);
            REQUIRE(other);
            dftu_utils_test::ok(
                run_here([&]() -> coro::CoroTask<dstd::Result<void>> {
                    auto held = co_await trace::index::claim(build);
                    co_return co_await fold.write_on_claim(*held, charge.get());
                }()));
            other->end();
            dftu_utils_test::commit_test_build(build);
        }
        charge->measure(nullptr);
        const auto snapshot =
            dftu_utils_test::index_snapshot(determine_index_path(gz));
        std::size_t stored = 0;
        dftu_utils_test::ok(trace::index::for_each_catalog_path(
            snapshot, dftu_utils_test::require_indexed_file(snapshot, gz),
            [&](dstd::StringView path, const trace::index::store::PathStat&) {
                stored += path.starts_with("args.p");
            }));
        CHECK(stored == PATHS);
    }

#if DFTRACER_UTILS_TEST_PROBES
    // The paths of the file sum to four times its budget: a build with no
    // bloom tier puts them a bounded part at a time.
    TEST_CASE("a catalog of long paths stays inside the budget of its file") {
        constexpr std::uint64_t CAP = std::uint64_t{64} << 20;
        constexpr std::size_t PATH_BYTES = std::size_t{64} << 10;
        constexpr std::size_t PATHS = 4096;
        TestEnvironment env(10);
        const dstd::Path gz = legacy_gz(env, "long", ab_lines(0, false));
        dstd::StringIntern intern;
        trace::index::extensions::CatalogFold fold(intern, 0);
        {
            dstd::Vector<trace::views::detail::FoldEvent> events(1);
            for (std::size_t i = 0; i < PATHS; ++i) {
                dstd::String path = dstd::fmt<"{:08}">(i);
                path.resize(PATH_BYTES, 'p');
                events[0].schema_leaves.push_back(
                    {intern.get_or_insert(path), 1});
            }
            events[0].phase = trace::RecordPhase::Complete;
            trace::views::detail::ScanUnit unit;
            unit.file_path = gz;
            dftu_utils_test::ok(
                fold.step(trace::views::detail::FoldBatch{events, unit}));
        }
        const memory::PoolHandle pool = memory::detail::current_pool().child(
            "test catalog", memory::PoolKind::Results);
        const auto charge = dstd::make_shared<trace::index::FileCharge>(CAP);
        charge->measure(pool.get());
        {
            auto build = dftu_utils_test::rebuild_test_file(
                dftu_utils_test::open_test_index(determine_index_path(gz)), gz);
            trace::index::charge_to(build, charge);
            trace::index::stage_in(build, pool.get());
            // Each room that ends reads what the pool then holds.
            trace::index::audit::g_unit_reads.store(true);
            dftu_utils_test::ok(
                run_here([&]() -> coro::CoroTask<dstd::Result<void>> {
                    auto held = co_await trace::index::claim(build);
                    co_return co_await fold.write_on_claim(*held, charge.get());
                }()));
            trace::index::audit::g_unit_reads.store(false);
            CHECK(charge->peak() > 0);
            CHECK(charge->peak() <= CAP + charge->slack());
            dftu_utils_test::commit_test_build(build);
        }
        charge->measure(nullptr);
        MESSAGE("peak ", charge->peak());
        CHECK(has_catalog(gz));
    }
#endif

    TEST_CASE("a scan of the old members writes no catalog after an append") {
        TestEnvironment env(10);
        const dstd::Path gz = legacy_gz(env, "sa", ab_lines(0, false));
        const dstd::Path tail = write_gz(env, "sb", ab_lines(RECORDS, true));
        const dstd::Path index = determine_index_path(gz);
        const auto old_stat = dftu_utils_test::require_indexed_file(
                                  dftu_utils_test::index_snapshot(index), gz)
                                  .stat();
        trace::views::detail::CoverageSet covered;
        covered.add_file(gz);
        dstd::StringIntern intern;
        trace::index::extensions::CatalogFold scan(intern, 0);
        scan.expect_file(gz.str(), index, old_stat);
        // The append publishes after the scan read the old members.
        append_members(gz, tail);
        build_no_bloom(gz);
        REQUIRE_FALSE(has_catalog(gz));
        CHECK_FALSE(dftu_utils_test::ok(
            default_runtime().submit(scan.finalize(covered)).get()));
        CHECK_FALSE(has_catalog(gz));
        CHECK_FALSE(scan.read_whole(gz.str()));
        // A scan of the members the index holds writes it.
        trace::index::extensions::CatalogFold now(intern, 0);
        now.expect_file(gz.str(), index,
                        dftu_utils_test::require_indexed_file(
                            dftu_utils_test::index_snapshot(index), gz)
                            .stat());
        CHECK(dftu_utils_test::ok(
            default_runtime().submit(now.finalize(covered)).get()));
        CHECK(has_catalog(gz));
    }

    TEST_CASE(
        "concurrent schema scans of other files keep the plan's catalogs") {
        TestEnvironment env(10);
        // All picks both files, Indexed only the legacy one: the cold file
        // has no index yet.
        const dstd::Path legacy = legacy_gz(env, "k1", dftracer_lines());
        const dstd::Path cold = write_gz(env, "k2", ab_lines(0, true));
        dstd::Vector<ViewFile> files;
        files.push_back({legacy, determine_index_path(legacy)});
        files.push_back({cold, determine_index_path(cold)});
        auto counter = dstd::make_shared<ScanCounter>();
        const View v = View::from_files(std::move(files)).count_scans(counter);
        const auto plan = trace::views::detail::scan_plan_of(v);
        dftu_utils_test::ok(trace::views::detail::resolve_record_schema(*plan));
        ReadOnlyIndex locked(legacy);
        if (!locked.locked) return;
        dstd::Result<void> all;
        dstd::Result<void> indexed;
        {
            dstd::Vector<dstd::Thread> threads;
            threads.emplace_back([&] {
                all = trace::views::detail::scan::ensure_catalog(
                    plan, trace::views::detail::scan::CatalogFiles::All);
            });
            threads.emplace_back([&] {
                indexed = trace::views::detail::scan::ensure_catalog(
                    plan, trace::views::detail::scan::CatalogFiles::Indexed);
            });
            for (dstd::Thread& thread : threads) thread.join();
        }
        dftu_utils_test::ok(all);
        dftu_utils_test::ok(indexed);
        // The cold file's index took its catalog; the read-only one did not.
        CHECK(has_catalog(cold));
        CHECK_FALSE(has_catalog(legacy));
        CHECK(scanned_entries(v) == 1);
        const std::uint64_t before = counter->chunks_scanned.load();
        const auto cols = dftu_utils_test::ok(v.columns());
        CHECK(lists(cols, "b"));
        CHECK(lists(cols, "size"));
        CHECK(counter->chunks_scanned.load() == before);
    }

    TEST_CASE("a scan replaces a cached catalog of members the index lacks") {
        TestEnvironment env(10);
        const dstd::Path gz = legacy_gz(env, "nw", ab_lines(0, true));
        auto counter = dstd::make_shared<ScanCounter>();
        const View v = view_of(gz).count_scans(counter);
        const auto plan = trace::views::detail::scan_plan_of(v);
        dftu_utils_test::ok(trace::views::detail::resolve_record_schema(*plan));
        const auto now = members_stat(gz);
        auto other = now;
        other.mtime += 1000;
        ReadOnlyIndex locked(gz);
        if (!locked.locked) return;
        auto planted =
            dstd::make_shared<trace::views::detail::ScannedCatalogs>();
        planted->insert_or_assign(
            dstd::String(gz.str()),
            trace::views::detail::ScannedCatalog{other, {}});
        plan->scanned_catalogs->set(planted);
        // The planted entry is for other members, so the call scans and its
        // result replaces the entry.
        dftu_utils_test::ok(trace::views::detail::scan::ensure_catalog(plan));
        const std::uint64_t scanned = counter->chunks_scanned.load();
        CHECK(scanned > 0);
        const auto held = plan->scanned_catalogs->get();
        REQUIRE(held);
        REQUIRE(held->size() == 1);
        CHECK(held->begin()->second.revision.mtime == now.mtime);
        const auto cols = dftu_utils_test::ok(v.columns());
        CHECK(lists(cols, "a"));
        CHECK(lists(cols, "b"));
        CHECK(counter->chunks_scanned.load() == scanned);
        // A result for other members never replaces the current entry.
        trace::views::detail::ScannedCatalogs late;
        late.insert_or_assign(dstd::String(gz.str()),
                              trace::views::detail::ScannedCatalog{other, {}});
        dftu_utils_test::ok(trace::views::detail::scan::keep_scanned_catalogs(
            plan, std::move(late)));
        const auto kept = plan->scanned_catalogs->get();
        REQUIRE(kept);
        CHECK(kept->begin()->second.revision.mtime == now.mtime);
    }

    TEST_CASE("concurrent cache updates of two files keep both entries") {
        constexpr int ROUNDS = 20;
        TestEnvironment env(10);
        const dstd::Path one = legacy_gz(env, "m1", dftracer_lines());
        const dstd::Path two = legacy_gz(env, "m2", ab_lines(0, true));
        dstd::Vector<ViewFile> files;
        files.push_back({one, determine_index_path(one)});
        files.push_back({two, determine_index_path(two)});
        const View v = View::from_files(std::move(files));
        const auto plan = trace::views::detail::scan_plan_of(v);
        const auto entry_of = [](dstd::PathView gz) {
            trace::views::detail::ScannedCatalogs kept;
            kept.insert_or_assign(
                dstd::String(gz.str()),
                trace::views::detail::ScannedCatalog{members_stat(gz), {}});
            return kept;
        };
        for (int round = 0; round < ROUNDS; ++round) {
            CAPTURE(round);
            plan->scanned_catalogs->reset();
            dstd::Result<void> first;
            dstd::Result<void> second;
            {
                dstd::Vector<dstd::Thread> threads;
                threads.emplace_back([&] {
                    first = trace::views::detail::scan::keep_scanned_catalogs(
                        plan, entry_of(one));
                });
                threads.emplace_back([&] {
                    second = trace::views::detail::scan::keep_scanned_catalogs(
                        plan, entry_of(two));
                });
                for (dstd::Thread& thread : threads) thread.join();
            }
            dftu_utils_test::ok(first);
            dftu_utils_test::ok(second);
            const auto held = plan->scanned_catalogs->get();
            REQUIRE(held);
            CHECK(held->size() == 2);
            CHECK(held->count(dstd::String(one.str())) == 1);
            CHECK(held->count(dstd::String(two.str())) == 1);
        }
    }

#if DFTRACER_UTILS_TEST_PROBES
    TEST_CASE("a cancel after one file sealed publishes and keeps nothing") {
        TestEnvironment env(10);
        const auto all = ab_lines(0, true);
        // One unit, so it seals before the other file can finish.
        const dstd::Path one =
            legacy_gz(env, "q1",
                      dstd::Vector<dstd::String>(all.begin(), all.begin() + 5));
        const dstd::Path two = legacy_gz(env, "q2", dftracer_lines());
        dstd::Vector<ViewFile> files;
        files.push_back({one, determine_index_path(one)});
        files.push_back({two, determine_index_path(two)});
        auto fired = dstd::make_shared<std::atomic<bool>>(false);
        // True once, at the first poll after the first file sealed.
        const View v = View::from_files(std::move(files)).cancel_when([fired] {
            return SealHold::first_sealed() && !fired->exchange(true);
        });
        SealHold::reset(one.str());
        trace::views::detail::g_scan_unit_probe.store(&SealHold::probe);
        const auto got = v.columns();
        trace::views::detail::g_scan_unit_probe.store(nullptr);
        REQUIRE(SealHold::first_sealed());
        // One worker reads one file at a time.
        if (default_runtime_threads() > 1) CHECK(SealHold::held.load() > 0);
        CHECK(fired->load());
        REQUIRE_FALSE(got.has_value());
        CHECK(got.error().condition() == dstd::Condition::Cancelled);
        CHECK_FALSE(has_catalog(one));
        CHECK_FALSE(has_catalog(two));
        CHECK(scanned_entries(v) == 0);
    }
#endif

    TEST_CASE(
        "a failed catalog with no scan result leaves the file without one") {
        TestEnvironment env(10);
        const dstd::Path gz = legacy_gz(env, "fl", ab_lines(0, true));
        {
            auto build = dftu_utils_test::rebuild_test_file(
                dftu_utils_test::open_test_index(determine_index_path(gz)), gz);
            build.keep_older_copies();
            trace::index::fail_extension(
                build, trace::index::store::IndexExtension::Catalog, 0);
            dftu_utils_test::commit_test_build(build);
        }
        const auto snapshot =
            dftu_utils_test::index_snapshot(determine_index_path(gz));
        const auto state = trace::index::extension_state(
            snapshot, dftu_utils_test::require_indexed_file(snapshot, gz),
            trace::index::store::IndexExtension::Catalog);
        REQUIRE(state);
        REQUIRE_FALSE(state->ready);
        const auto bare = dftu_utils_test::ok(
            trace::views::detail::scan::file_without_catalog(
                trace::views::detail::scan_plan_of(view_of(gz))));
        REQUIRE(bare.has_value());
        CHECK(bare->str() == gz.str());
    }

    // The scan of the old members commits after the append: its catalog
    // names the old members, so no reader takes it for the new ones.
    TEST_CASE(
        "a scan of the old members that lands after an append is not "
        "current") {
        TestEnvironment env(10);
        const dstd::Path gz = legacy_gz(env, "la", ab_lines(0, false));
        const dstd::Path tail = write_gz(env, "lt", ab_lines(RECORDS, true));
        const auto old_stat = members_stat(gz);
        append_members(gz, tail);
        build_no_bloom(gz);
        CHECK_FALSE(has_rowset(gz));
        REQUIRE_FALSE(has_catalog(gz));
        publish_catalog(gz, old_stat, "args.a");
        CHECK_FALSE(has_catalog(gz));
        const dstd::Vector<dstd::String> want{"args.a", "args.b"};
        CHECK(args_of(view_of(gz)) == want);
        CHECK(has_catalog(gz));
        CHECK(catalog_of(gz).count("args.b") == 1);
    }

    TEST_CASE("a collect that an append overtakes leaves no partial catalog") {
        TestEnvironment env(10);
        const dstd::Path gz = legacy_gz(env, "ca", ab_lines(0, false));
        const dstd::Path tail = write_gz(env, "ct", ab_lines(RECORDS, true));
        const View v = view_of(gz);
        const auto plan = trace::views::detail::scan_plan_of(v);
        dftu_utils_test::ok(trace::views::detail::resolve_record_schema(*plan));
        dstd::StringIntern intern;
        auto appended = dstd::make_shared<std::atomic<bool>>(false);
        AppendAtFinalize hook(gz, tail, appended);
        const dstd::Vector<trace::views::detail::Fold*> folds{&hook};
        // The catalog fold rides along after the hook, so it finalizes after
        // the append.
        dftu_utils_test::ok(
            default_runtime()
                .submit(trace::views::detail::run_folds(*plan, folds, intern))
                .get());
        REQUIRE(appended->load());
        CHECK_FALSE(has_rowset(gz));
        if (has_catalog(gz)) CHECK(catalog_of(gz).count("args.b") == 1);
        const dstd::Vector<dstd::String> want{"args.a", "args.b"};
        CHECK(args_of(view_of(gz)) == want);
    }

    TEST_CASE("a bloom append to an index with no catalog builds it once") {
        TestEnvironment env(10);
        // `old` is only in the first members, `b` only in the new ones.
        const dstd::Path gz = write_gz(env, "bl", ab_lines(0, false, true));
        const dstd::Path tail = write_gz(env, "bt", ab_lines(RECORDS, true));
        build_full(gz);
        REQUIRE(has_rowset(gz));
        drop_catalog(gz);
        append_members(gz, tail);
        build_full(gz);
        // Only a build of the whole file writes a row set.
        CHECK(has_rowset(gz));
        CHECK(has_catalog(gz));
        const dstd::Vector<dstd::String> want{"args.a", "args.b", "args.old"};
        CHECK(args_of(view_of(gz)) == want);

        append_members(gz, tail);
        build_full(gz);
        CHECK_FALSE(has_rowset(gz));
        CHECK(has_catalog(gz));
    }

    TEST_CASE("a schema scan cancelled once publishes and keeps nothing") {
        TestEnvironment env(10);
        const dstd::Path one = legacy_gz(env, "o1", dftracer_lines());
        const dstd::Path two = legacy_gz(env, "o2", ab_lines(0, true));
        // One poll cancels, the first or a later one; the others do not.
        for (const int at : {1, 3}) {
            CAPTURE(at);
            dstd::Vector<ViewFile> files;
            files.push_back({one, determine_index_path(one)});
            files.push_back({two, determine_index_path(two)});
            auto polls = dstd::make_shared<std::atomic<int>>(0);
            const View v =
                View::from_files(std::move(files)).cancel_when([polls, at] {
                    return polls->fetch_add(1) + 1 == at;
                });
            const auto first = v.columns();
            REQUIRE(polls->load() >= at);
            REQUIRE_FALSE(first.has_value());
            CHECK(first.error().condition() == dstd::Condition::Cancelled);
            CHECK_FALSE(has_catalog(one));
            CHECK_FALSE(has_catalog(two));
            CHECK(scanned_entries(v) == 0);
        }
        // On a read-only index the scan keeps nothing either, and a later
        // call scans again.
        const dstd::Path full = write_gz(env, "cf", dftracer_lines());
        build_full(full);
        const auto want_cols = dftu_utils_test::ok(view_of(full).columns());
        auto stop = dstd::make_shared<std::atomic<bool>>(true);
        auto polls = dstd::make_shared<std::atomic<int>>(0);
        const View v = view_of(one).cancel_when(
            [stop, polls] { return stop->load() && ++*polls > 3; });
        ReadOnlyIndex locked(one);
        const auto first = v.columns();
        REQUIRE_FALSE(first.has_value());
        CHECK(first.error().condition() == dstd::Condition::Cancelled);
        CHECK(scanned_entries(v) == 0);
        stop->store(false);
        CHECK(dftu_utils_test::ok(v.columns()) == want_cols);
    }

    TEST_CASE("a catalog fold whose scan was cancelled publishes nothing") {
        TestEnvironment env(10);
        const dstd::Path gz = legacy_gz(env, "cs", ab_lines(0, true));
        trace::views::detail::CoverageSet covered;
        covered.add_file(gz);
        dstd::StringIntern intern;
        trace::index::extensions::CatalogFold scan(intern, 0);
        scan.expect_file(gz.str(), determine_index_path(gz), members_stat(gz));
        // The file was read whole before the cancel came.
        scan.stop_when(
            dstd::make_shared<dstd::Function<bool()>>([] { return true; }));
        CHECK_FALSE(dftu_utils_test::ok(
            default_runtime().submit(scan.finalize(covered)).get()));
        CHECK_FALSE(has_catalog(gz));
        CHECK_FALSE(scan.read_whole(gz.str()));
    }

    TEST_CASE("two builds of one file publish their catalogs one at a time") {
        TestEnvironment env(10);
        const dstd::Path gz = legacy_gz(env, "tw", ab_lines(0, true));
        const auto opened =
            dftu_utils_test::open_test_index(determine_index_path(gz));
        constexpr int PATHS = 64;
        for (int round = 0; round < 32; ++round) {
            CAPTURE(round);
            auto first = dftu_utils_test::rebuild_test_file(opened, gz);
            auto second = dftu_utils_test::rebuild_test_file(opened, gz);
            for (int i = 0; i < PATHS; ++i) {
                trace::index::put_catalog_path(first, dstd::fmt<"one.{}">(i),
                                               trace::index::store::PathStat{});
                trace::index::put_catalog_path(second, dstd::fmt<"two.{}">(i),
                                               trace::index::store::PathStat{});
            }
            first.finish(trace::index::store::IndexExtension::Catalog, 0);
            second.finish(trace::index::store::IndexExtension::Catalog, 0);
            auto a = default_runtime().submit(first.commit());
            auto b = default_runtime().submit(second.commit());
            const auto done_a = a.get();
            const auto done_b = b.get();
            CHECK(done_a.has_value());
            CHECK(done_b.has_value());
            int ones = 0;
            int twos = 0;
            for (const auto& [path, stat] : catalog_of(gz)) {
                ones += dstd::StringView(path).starts_with("one.") ? 1 : 0;
                twos += dstd::StringView(path).starts_with("two.") ? 1 : 0;
            }
            // One build's catalog, whole, never a mix of the two.
            CHECK(
                ((ones == PATHS && twos == 0) || (ones == 0 && twos == PATHS)));
        }
    }

    TEST_CASE("a staged group build and a schema repair each publish whole") {
        TestEnvironment env(10);
        const dstd::Path gz = legacy_gz(env, "sg", ab_lines(0, true));
        const auto opened =
            dftu_utils_test::open_test_index(determine_index_path(gz));
        constexpr int PATHS = 32;
        trace::index::build::FileGroup group;
        auto grouped = dftu_utils_test::rebuild_test_file(opened, gz);
        for (int i = 0; i < PATHS; ++i)
            trace::index::put_catalog_path(grouped, dstd::fmt<"group.{}">(i),
                                           trace::index::store::PathStat{});
        grouped.finish(trace::index::store::IndexExtension::Catalog, 0);
        // The group stages its puts now and publishes them at commit.
        CHECK(dftu_utils_test::ok(
                  default_runtime()
                      .submit(group.add(std::move(grouped), 0,
                                        dftu_utils_test::index_key(gz)))
                      .get())
                  .empty());
        REQUIRE(group.size() == 1);
        auto repair = dftu_utils_test::rebuild_test_file(opened, gz);
        for (int i = 0; i < PATHS; ++i)
            trace::index::put_catalog_path(repair, dstd::fmt<"repair.{}">(i),
                                           trace::index::store::PathStat{});
        repair.finish(trace::index::store::IndexExtension::Catalog, 0);
        dftu_utils_test::commit_test_build(repair);
        CHECK(count_prefixed(gz, "repair.") == PATHS);
        CHECK(count_prefixed(gz, "group.") == 0);
        const auto result =
            dftu_utils_test::ok(default_runtime().submit(group.commit()).get());
        CHECK(result.failures.empty());
        CHECK(result.published == 1);
        CHECK(count_prefixed(gz, "group.") == PATHS);
        CHECK(count_prefixed(gz, "repair.") == 0);
    }

    TEST_CASE("a ready catalog with no recorded source is not current") {
        TestEnvironment env(10);
        const dstd::Path gz = legacy_gz(env, "ns", ab_lines(0, true));
        const dstd::Path tail =
            write_gz(env, "nt", ab_lines(RECORDS, false, true));
        publish_sourceless_catalog(gz, "args.a");
        {
            const auto snapshot =
                dftu_utils_test::index_snapshot(determine_index_path(gz));
            const auto state = trace::index::extension_state(
                snapshot, dftu_utils_test::require_indexed_file(snapshot, gz),
                trace::index::store::IndexExtension::Catalog);
            REQUIRE(state);
            CHECK(state->ready);
            CHECK(snapshot.extension(
                      dftu_utils_test::require_indexed_file(snapshot, gz),
                      trace::index::store::IndexExtension::Catalog,
                      0) != trace::index::Freshness::Current);
        }
        CHECK_FALSE(has_catalog(gz));
        // An append does not take it as the base of the new catalog.
        append_members(gz, tail);
        build_no_bloom(gz);
        CHECK_FALSE(has_catalog(gz));
        const dstd::Vector<dstd::String> want{"args.a", "args.b", "args.old"};
        CHECK(args_of(view_of(gz)) == want);
        CHECK(has_catalog(gz));
    }

    TEST_CASE("any() on positions a stale catalog lacks keeps the chunks") {
        TestEnvironment env(10);
        const dstd::Path gz = write_gz(env, "ay", sizes_lines(0, false));
        const dstd::Path tail = write_gz(env, "at", sizes_lines(RECORDS, true));
        build_full(gz);
        const auto old_stat = members_stat(gz);
        append_members(gz, tail);
        build_full(gz);
        // A scan of the old members lands last: position 1 is not in it.
        publish_catalog(gz, old_stat, "sizes.0");
        REQUIRE_FALSE(has_catalog(gz));
        auto ix = dftu_utils_test::ok(
            trace::index::Indexer::open({dstd::String(gz.str())}));
        // The index rules every chunk out for position 0 alone.
        const auto at_zero =
            dftu_utils_test::ok(ix.explain("sizes.0 == 100450"));
        REQUIRE(at_zero.size() == 1);
        REQUIRE(at_zero[0].read.empty());
        const auto any =
            dftu_utils_test::ok(ix.explain("any(sizes) == 100450"));
        REQUIRE(any.size() == 1);
        CHECK(any[0].read.size() == any[0].chunks);
        CHECK(dftu_utils_test::ok(
                  view_of(gz).duql("any(sizes) == 100450").collect().get())
                  .num_rows() == 1);
    }

    TEST_CASE("a catalog stamped with other members is not read") {
        TestEnvironment env(10);
        // Another mtime, or another source of the same mtime and size, as a
        // replacement that keeps both makes.
        for (const bool by_hash : {false, true}) {
            CAPTURE(by_hash);
            const dstd::Path gz =
                legacy_gz(env, by_hash ? "hs" : "om", ab_lines(0, true));
            auto other = members_stat(gz);
            if (by_hash)
                other.hash ^= 1;
            else
                other.mtime += 1;
            publish_catalog(gz, other, "zz.indexed");
            CHECK_FALSE(has_catalog(gz));
            {
                const auto snapshot =
                    dftu_utils_test::index_snapshot(determine_index_path(gz));
                const auto file =
                    dftu_utils_test::require_indexed_file(snapshot, gz);
                const auto state = trace::index::extension_state(
                    snapshot, file,
                    trace::index::store::IndexExtension::Catalog);
                REQUIRE(state);
                CHECK(state->ready);
                CHECK(snapshot.extension(
                          file, trace::index::store::IndexExtension::Catalog,
                          0) != trace::index::Freshness::Current);
            }
            CHECK(dftu_utils_test::ok(
                      trace::views::detail::scan::file_without_catalog(
                          trace::views::detail::scan_plan_of(view_of(gz))))
                      .has_value());
            // Nor is a catalog a scan of that source kept for the viewer.
            const View v = view_of(gz);
            const auto plan = trace::views::detail::scan_plan_of(v);
            dftu_utils_test::ok(
                trace::views::detail::resolve_record_schema(*plan));
            trace::index::store::PathStat seen;
            trace::index::extensions::observe_catalog_path(
                seen,
                static_cast<std::uint8_t>(trace::index::store::PathType::Int));
            auto planted =
                dstd::make_shared<trace::views::detail::ScannedCatalogs>();
            trace::views::detail::ScannedCatalog cached{other, {}};
            cached.paths.emplace(dstd::String("zz.cached"), seen);
            planted->insert_or_assign(dstd::String(gz.str()),
                                      std::move(cached));
            plan->scanned_catalogs->set(planted);
            const auto tree = dftu_utils_test::ok(
                trace::views::detail::scan::catalog_tree(plan));
            for (const auto& leaf : tree) {
                CHECK(leaf.path != "zz.cached");
                CHECK(leaf.path != "zz.indexed");
            }
            const dstd::Vector<dstd::String> want{"args.a", "args.b"};
            CHECK(args_of(view_of(gz)) == want);
            CHECK(has_catalog(gz));
        }
    }

#if DFTRACER_UTILS_TEST_PROBES
    TEST_CASE("an append before the members check of an export writes none") {
        TestEnvironment env(10);
        const dstd::Path gz = legacy_gz(env, "bb", ab_lines(0, false));
        drop_extension(gz, trace::index::store::IndexExtension::Stats);
        AppendAtSeal::gz = gz;
        AppendAtSeal::tail =
            write_gz(env, "bbt", renamed(ab_lines(RECORDS, false), "write"));
        AppendAtSeal::fired = 0;
        trace::views::detail::g_scan_unit_probe = &AppendAtSeal::probe;
        StringSink out;
        const auto exported =
            view_of(gz).phase(Phase::Any).sink_json(out).get();
        trace::views::detail::g_scan_unit_probe = nullptr;
        dftu_utils_test::ok(exported);
        CHECK(out.lines().size() == RECORDS / 2);
        REQUIRE(AppendAtSeal::fired.load() >= 1);
        // The export found other members at its check, so it adds no copy
        // that a reader would then have to refuse.
        const auto snapshot =
            dftu_utils_test::index_snapshot(determine_index_path(gz));
        const auto file = dftu_utils_test::require_indexed_file(snapshot, gz);
        for (const auto ext : {trace::index::store::IndexExtension::Bloom,
                               trace::index::store::IndexExtension::Catalog}) {
            CAPTURE(static_cast<int>(ext));
            CHECK_FALSE(
                trace::index::extension_state(snapshot, file, ext).has_value());
        }
        CHECK(dftu_utils_test::ok(
                  view_of(gz).duql(R"(name == "write")").collect().get())
                  .num_rows() == RECORDS / 2);
    }

    TEST_CASE("an append after the bloom check of an export prunes no row") {
        TestEnvironment env(10);
        const dstd::Path gz = legacy_gz(env, "bc", ab_lines(0, false));
        // With no stats an export of every record rides a bloom fold along
        // its scan.
        drop_extension(gz, trace::index::store::IndexExtension::Stats);
        AppendAtBloomCheck::gz = gz;
        AppendAtBloomCheck::tail =
            write_gz(env, "bt", renamed(ab_lines(RECORDS, false), "write"));
        AppendAtBloomCheck::fired = 0;
        trace::index::extensions::g_bloom_checked_probe =
            &AppendAtBloomCheck::probe;
        StringSink out;
        const auto exported =
            view_of(gz).phase(Phase::Any).sink_json(out).get();
        trace::index::extensions::g_bloom_checked_probe = nullptr;
        dftu_utils_test::ok(exported);
        CHECK(out.lines().size() == RECORDS / 2);
        // The export ran the bloom fold, and its copy of the old members came
        // after the new members, so it is not written.
        REQUIRE(AppendAtBloomCheck::fired.load() == 1);
        {
            const auto snapshot =
                dftu_utils_test::index_snapshot(determine_index_path(gz));
            const auto file =
                dftu_utils_test::require_indexed_file(snapshot, gz);
            CHECK_FALSE(
                trace::index::extension_state(
                    snapshot, file, trace::index::store::IndexExtension::Bloom)
                    .has_value());
        }
        // A key only the new members hold: the rows of a full scan.
        CHECK(dftu_utils_test::ok(
                  view_of(gz).duql(R"(name == "write")").collect().get())
                  .num_rows() == RECORDS / 2);
        // The export's stats are of the old members too, so an event count
        // finds none and counts the trace.
        const auto snapshot =
            dftu_utils_test::index_snapshot(determine_index_path(gz));
        const auto file = dftu_utils_test::require_indexed_file(snapshot, gz);
        CHECK_FALSE(dftu_utils_test::index_take(
                        trace::index::scalar_stats(snapshot, file))
                        .has_value());
    }

    TEST_CASE("a build after the bloom check of an export keeps its schema") {
        register_log_schema();
        TestEnvironment env(10);
        const dstd::Path gz = legacy_gz(env, "bs", ab_lines(0, false));
        drop_extension(gz, trace::index::store::IndexExtension::Stats);
        drop_extension(gz, trace::index::store::IndexExtension::Profile);
        BuildAtBloomCheck::gz = gz;
        BuildAtBloomCheck::fired = 0;
        trace::index::extensions::g_bloom_checked_probe =
            &BuildAtBloomCheck::probe;
        StringSink out;
        const auto exported =
            view_of(gz).phase(Phase::Any).sink_json(out).get();
        trace::index::extensions::g_bloom_checked_probe = nullptr;
        dftu_utils_test::ok(exported);
        CHECK(out.lines().size() == RECORDS / 2);
        REQUIRE(BuildAtBloomCheck::fired.load() == 1);
        const auto snapshot =
            dftu_utils_test::index_snapshot(determine_index_path(gz));
        const auto file = dftu_utils_test::require_indexed_file(snapshot, gz);
        CHECK(dftu_utils_test::ok(trace::index::schema(snapshot, file)) ==
              "cf_log");
        CHECK(dftu_utils_test::ok(trace::index::made_with(
            snapshot, file,
            *dftu_utils_test::ok(trace::index::get_schema("cf_log")))));
    }
#endif

    TEST_CASE("metadata of older members prunes no metadata record") {
        TestEnvironment env(10);
        const auto with_metadata = [](int from) {
            dstd::Vector<dstd::String> lines;
            for (int i = from; i < from + 4; ++i)
                lines.push_back(
                    R"({"name":"FH","cat":"dftracer","pid":1,"tid":1,"ph":4,)"
                    R"("args":{"name":"/data/f)" +
                    dstd::to_string(i) + R"(","value":"h)" +
                    dstd::to_string(i) + R"("}})");
            for (auto& line : ab_lines(from, false))
                lines.push_back(std::move(line));
            return lines;
        };
        const dstd::Path gz = write_gz(env, "sm", with_metadata(0));
        build_full(gz);
        const dstd::Path idx = determine_index_path(gz);
        trace::index::SourceStat old_stat;
        dstd::HashMap<std::uint64_t, trace::index::store::ChunkMetadata> old;
        std::uint64_t params = 0;
        {
            const auto snapshot = dftu_utils_test::index_snapshot(idx);
            const auto file =
                dftu_utils_test::require_indexed_file(snapshot, gz);
            old_stat = file.stat();
            old = *dftu_utils_test::index_take(
                trace::index::chunk_meta(snapshot, file));
            params = trace::index::extension_state(
                         snapshot, file,
                         trace::index::store::IndexExtension::Metadata)
                         ->params_hash;
        }
        append_members(gz, write_gz(env, "st", with_metadata(RECORDS)));
        build_full(gz);
        const auto metadata_rows = [&] {
            return dftu_utils_test::ok(
                       view_of(gz).phase(Phase::Metadata).collect().get())
                .num_rows();
        };
        const std::size_t full = metadata_rows();
        CHECK(full == 8);

        // A late scan publishes the metadata of the old members.
        {
            const auto opened = dftu_utils_test::open_test_index(idx);
            auto build = dftu_utils_test::index_take(
                opened.build(dftu_utils_test::index_key(gz), old_stat));
            for (const auto& [chunk, metadata] : old)
                trace::index::put_chunk_metadata(build, chunk, metadata);
            build.finish(trace::index::store::IndexExtension::Metadata, params);
            dftu_utils_test::commit_test_build(build);
        }
        {
            const auto snapshot = dftu_utils_test::index_snapshot(idx);
            const auto file =
                dftu_utils_test::require_indexed_file(snapshot, gz);
            REQUIRE_FALSE(trace::index::extension_current(
                snapshot, file, trace::index::store::IndexExtension::Metadata));
        }
        CHECK(metadata_rows() == full);
    }

    TEST_CASE("a bloom of older members with the same settings is rebuilt") {
        TestEnvironment env(10);
        const dstd::Path gz = write_gz(env, "sb", ab_lines(0, false));
        build_full(gz);
        const dstd::Path idx = determine_index_path(gz);
        trace::index::SourceStat old_stat;
        std::uint64_t params = 0;
        {
            const auto snapshot = dftu_utils_test::index_snapshot(idx);
            const auto file =
                dftu_utils_test::require_indexed_file(snapshot, gz);
            old_stat = file.stat();
            params =
                trace::index::extension_state(
                    snapshot, file, trace::index::store::IndexExtension::Bloom)
                    ->params_hash;
        }
        append_members(
            gz,
            write_gz(env, "sbt", renamed(ab_lines(RECORDS, false), "write")));
        build_full(gz);
        // A late scan publishes a bloom of the old members, built with the
        // settings the resolver asks for.
        {
            const auto opened = dftu_utils_test::open_test_index(idx);
            auto build = dftu_utils_test::index_take(
                opened.build(dftu_utils_test::index_key(gz), old_stat));
            const unsigned char bits[8] = {};
            dftu_utils_test::put_chunk_bloom(build, 0, "name", bits, 1);
            build.finish(trace::index::store::IndexExtension::Bloom, params);
            dftu_utils_test::commit_test_build(build);
        }
        const auto bloom_current = [&] {
            const auto snapshot = dftu_utils_test::index_snapshot(idx);
            return trace::index::extension_current(
                snapshot, dftu_utils_test::require_indexed_file(snapshot, gz),
                trace::index::store::IndexExtension::Bloom);
        };
        REQUIRE_FALSE(bloom_current());
        build_full(gz);
        CHECK(bloom_current());
        CHECK(dftu_utils_test::ok(
                  view_of(gz).duql(R"(name == "write")").collect().get())
                  .num_rows() == RECORDS / 2);
    }

    TEST_CASE("a scan of a trace replaced with an earlier mtime is kept") {
        TestEnvironment env(10);
        const dstd::Path gz = legacy_gz(env, "rp", ab_lines(0, false));
        const dstd::Path other = write_gz(env, "ro", ab_lines(0, true));
        auto counter = dstd::make_shared<ScanCounter>();
        const View v = view_of(gz).count_scans(counter);
        {
            ReadOnlyIndex locked(gz);
            if (!locked.locked) return;
            const auto cols = dftu_utils_test::ok(v.columns());
            CHECK(lists(cols, "a"));
            CHECK_FALSE(lists(cols, "b"));
            CHECK(scanned_entries(v) == 1);
        }
        // A replacement with other args and an earlier mtime, as a copy that
        // keeps the source's mtime makes.
        const auto mtime = dftu_utils_test::ok(dstd::fs::mtime_ns(gz));
        REQUIRE(dstd::fs::write_file(
                    gz, dftu_utils_test::ok(dstd::fs::read_file(other)))
                    .has_value());
        REQUIRE(
            dstd::fs::set_mtime_ns(gz, mtime - 10'000'000'000ULL).has_value());
        build_no_bloom(gz);
        drop_catalog(gz);
        {
            ReadOnlyIndex locked(gz);
            const std::uint64_t before = counter->chunks_scanned.load();
            const auto cols = dftu_utils_test::ok(v.columns());
            CHECK(counter->chunks_scanned.load() > before);
            CHECK(lists(cols, "b"));
            const std::uint64_t scanned = counter->chunks_scanned.load();
            CHECK(lists(dftu_utils_test::ok(v.columns()), "b"));
            CHECK(counter->chunks_scanned.load() == scanned);
        }
    }

    TEST_CASE("an append after a scan's catalog landed lists both members") {
        TestEnvironment env(10);
        const dstd::Path gz = legacy_gz(env, "sf", ab_lines(0, false));
        const dstd::Path tail = write_gz(env, "st", ab_lines(RECORDS, true));
        // The scan of the old members lands first.
        CHECK(args_of(view_of(gz)) == dstd::Vector<dstd::String>{"args.a"});
        REQUIRE(has_catalog(gz));
        // New members publish after it.
        append_members(gz, tail);
        build_no_bloom(gz);
        const dstd::Vector<dstd::String> want{"args.a", "args.b"};
        CHECK(scanned_by(view_of(gz), [&](const View& v) {
                  CHECK(args_of(v) == want);
              }) == 0);
        CHECK(has_catalog(gz));
    }

    TEST_CASE("a full scan that finds no path publishes an empty catalog") {
        TestEnvironment env(10);
        const dstd::Path gz = write_gz(env, "e", bare_lines());
        build_no_bloom(gz);
        REQUIRE(has_catalog(gz));
        drop_catalog(gz);
        CHECK(scanned_by(view_of(gz), [](const View& v) {
                  (void)dftu_utils_test::ok(v.columns());
              }) > 0);
        REQUIRE(has_catalog(gz));
        CHECK(catalog_of(gz) == Catalog{});
        CHECK(scanned_by(view_of(gz), [](const View& v) {
                  (void)dftu_utils_test::ok(v.columns());
              }) == 0);
    }

    TEST_CASE("a scan collects no evidence that the index refuses") {
        register_log_schema();
        TestEnvironment env(10);
        const dstd::Path gz = write_gz(env, "rf", ab_lines(0, false));
        build_full(gz);
        drop_extension(gz, trace::index::store::IndexExtension::Stats);
        drop_catalog(gz);
        const auto folds = [&](dstd::StringView schema) {
            const auto plan = trace::views::detail::scan::record_schema(
                trace::views::detail::scan::from_file(gz,
                                                      determine_index_path(gz)),
                schema);
            dftu_utils_test::ok(
                trace::views::detail::resolve_record_schema(*plan));
            const auto vdef =
                dftu_utils_test::ok(trace::views::detail::make_vdef(
                    *plan, /*for_aggregation=*/false));
            dstd::StringIntern intern;
            const auto bloom = dftu_utils_test::ok(
                trace::views::detail::select_index_folds(*plan, vdef, intern));
            const auto catalog = dftu_utils_test::ok(
                trace::views::detail::select_catalog_fold(*plan, vdef, intern));
            return bloom.size() + (catalog ? 1 : 0);
        };
        CHECK(folds("dftracer") >= 1);
        CHECK(folds("cf_log") == 0);
    }

    TEST_CASE("columns on a fresh genesis trace list its paths") {
        TestEnvironment env(10);
        const dstd::Path gz = write_gz(env, "g", genesis_lines());
        const dstd::Path built = write_gz(env, "gb", genesis_lines());
        build_full(built);
        REQUIRE(has_catalog(built));
        const auto cols = dftu_utils_test::ok(view_of(gz).columns());
        REQUIRE(has_catalog(gz));
        for (const char* want : {"v.p50", "v.p99", "count"})
            CHECK(std::find(cols.begin(), cols.end(), want) != cols.end());
        CHECK(cols == dftu_utils_test::ok(view_of(built).columns()));
    }
}
