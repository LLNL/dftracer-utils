// SPDX-License-Identifier: MIT
// One plugin batch is all or nothing: a batch that fails at any step leaves no
// store write, no part of an aggregate and no port publish, the state before it
// survives, and the next good batch counts.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/builders_types.h>
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/dataframe_handle.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/settings.h>
#include <dftracer/utils/plugins/abi.h>
#include <dftracer/utils/plugins/host/fold_adapter.h>
#include <dftracer/utils/plugins/host/state_registry.h>
#include <dftracer/utils/plugins/plugin.h>
#include <dftracer/utils/plugins/plugin/store.h>
#include <dftracer/utils/plugins/result_registry.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/store/c_api.h>
#include <dftracer/utils/store/committer.h>
#include <dftracer/utils/store/snapshot.h>
#include <dftracer/utils/store/writer.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/views/coverage.h>
#include <dftracer/utils/trace/views/fold.h>
#include <doctest/doctest.h>
#include <plugins/fold_harness.h>
#include <store/test_support.h>
#include <sys/resource.h>
#include <testing_utilities.h>

#include <atomic>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <numeric>
#include <utility>
#include <variant>

using namespace dftracer::utils;

namespace {

using plugin_test::make_event;
using plugin_test::num_at;
using plugin_test::result_frame;
using plugin_test::stateless_plugin;
using plugin_test::str_at;
using trace::views::detail::FoldEvent;
using trace::views::detail::FoldPortBus;

constexpr const char* PLUGIN = "toy";
constexpr const char* ACC = "by_name";
constexpr const char* SPACES[] = {"first", "second"};
constexpr const char* PORT = "toy.port";
constexpr dstd::StringView PINNED = "/pinned.pfw";

/// What the plugin sends on PORT.
struct Note {
    char text[8] = {};
    Note() = default;
    explicit Note(dstd::StringView from) {
        std::memcpy(text, from.data(), from.size());
    }
};

using Columns = dstd::Vector<dstd::Pair<dstd::String, dataframe::Series>>;

dstd::ByteView bytes_of(dstd::StringView text) {
    return {text.data(), text.size()};
}

/// The calls of one on_batch, in the order they are made.
struct Batch {
    /// The key that the batch puts, with `value`, in both namespaces; empty
    /// writes no store.
    dstd::String key;
    dstd::String value = "v";
    dstd::String scope = "/a.pfw";
    bool accumulate = true;
    dstd::String publish;
    /// A frame of the test, folded into the accumulator "typed" by its first
    /// column.
    Columns typed;
    /// Runs after every other call; its status is the callback's.
    dstd::Function<dftu_status(const plugins::Host&, const dftu_dataframe*)>
        last;
    /// The same with the C host, before `last`.
    dstd::Function<dftu_status(dftu_ctx*, const dftu_plugin_host*,
                               const dftu_dataframe*)>
        raw;
    /// Runs when the state of row_counter() updates, between the last check of
    /// the batch and its store commit.
    dstd::Function<void()> in_state;
};

thread_local const Batch* t_batch = nullptr;

/// Durable, so that a flush syncs before it writes the record.
dstd::Result<plugins::StoreNamespace> space(const plugins::Store& store,
                                            dstd::StringView name) {
    return store.ns(name, 0, plugins::StoreFold::None, true);
}

dstd::Result<void> commit_both(const plugins::Host& host, const Batch& batch) {
    const plugins::Store store = host.store();
    dstd::Vector<plugins::StoreBatch> group;
    for (const char* name : SPACES) {
        DFTRACER_UTILS_TRY(const auto ns, space(store, name));
        DFTRACER_UTILS_TRY(
            auto made, store.batch(ns, plugins::StoreScope::file(batch.scope)));
        DFTRACER_UTILS_TRY_VOID(
            made.put(bytes_of(batch.key), bytes_of(batch.value)));
        group.push_back(std::move(made));
    }
    return store.commit(
        dstd::Span<plugins::StoreBatch>(group.data(), group.size()));
}

/// Folds a frame of `columns` into `acc`.
dftu_status feed_columns(const dstd::Result<plugins::Agg>& acc,
                         const Columns& columns) {
    dataframe::DataFrame frame;
    for (const auto& [name, column] : columns) {
        frame.names.emplace_back(name);
        frame.columns.push_back(column.share());
    }
    dftu_dataframe* const own =
        dataframe::dataframe_handle_wrap(std::move(frame));
    const dftu_status st = plugin_test::feed_agg(acc, own);
    dftu_dataframe_free(own);
    return st;
}

dftu_status run_batch(dftu_ctx* ctx, void*, const dftu_dataframe* df,
                      const dftu_plugin_host* raw) {
    const plugins::Host host = plugins::detail::host_from_raw(raw, ctx);
    const Batch& batch = *t_batch;
    const auto status = [](const dstd::Result<void>& done) {
        return test_plugin_common::as_status(done);
    };
    if (batch.accumulate) {
        const auto acc = host.agg(
            ACC, {"name"},
            {plugins::agg::count("n"), plugins::agg::sum("dur", "sum_dur")});
        if (const auto st = plugin_test::feed_agg(acc, df); st < 0) return st;
    }
    if (!batch.typed.empty()) {
        const auto acc = host.agg(
            "typed", {"k"},
            {plugins::agg::count("n"), plugins::agg::sum("v", "sum_v")});
        if (const auto st = feed_columns(acc, batch.typed); st < 0) return st;
    }
    if (!batch.publish.empty()) {
        host.publish_port<Note>(PORT).send(Note(batch.publish));
    }
    if (!batch.key.empty()) {
        if (const auto st = status(commit_both(host, batch)); st < 0) return st;
    }
    if (batch.raw) {
        if (const auto st = batch.raw(ctx, raw, df); st < 0) return st;
    }
    return batch.last ? batch.last(host, df) : DFTU_OK;
}

const dftu_svc_store* store_service(const dftu_plugin_host* host) {
    return static_cast<const dftu_svc_store*>(
        host->get_service(host->h, DFTU_SVC_STORE));
}

const std::uint8_t* raw_bytes(dstd::StringView text) {
    return reinterpret_cast<const std::uint8_t*>(text.data());
}

/// A batch of the namespace "first" that puts `key`, as a C plugin makes it.
dftu_store_batch_t* raw_batch(dftu_ctx* ctx, const dftu_plugin_host* host,
                              dstd::StringView key) {
    const dftu_svc_store* const store = store_service(host);
    dftu_store_ns_t* ns = nullptr;
    dftu_store_batch_t* batch = nullptr;
    const char* paths[] = {"/a.pfw"};
    const dftu_store_scope scope{DFTU_STORE_SCOPE_FILE, paths, 1};
    REQUIRE(store->ns(ctx, host->h, SPACES[0], 0, DFTU_STORE_FOLD_NONE, 1, 0,
                      &ns) == DFTU_OK);
    REQUIRE(store->batch(ctx, host->h, ns, &scope, 0, nullptr, 0, &batch) ==
            DFTU_OK);
    REQUIRE(store->put(ctx, batch, raw_bytes(key), key.size(), raw_bytes("v"),
                       1) == DFTU_OK);
    store->ns_free(ns);
    return batch;
}

/// One fold of the plugin over a store directory of its own.
struct Run {
    explicit Run(std::uint64_t budget = memory::NO_SPILL_BUDGET,
                 const plugins::host::StateRegistry* states = nullptr)
        : fold(dstd::make_unique<plugins::host::PluginFold>(
              &plugin, intern, nullptr, &named, PLUGIN, budget, states)) {
        fold->bind_port_bus(&bus);
        // The writer that this handle keeps open holds a copy of the scope with
        // other parameters, so it refuses a batch of the plugin there.
        dftu_error err = DFTU_ERROR_INIT;
        REQUIRE(dftu_store_open(store_dir().c_str(), &store, &err) == DFTU_OK);
        dftu_store_ns_t* ns = nullptr;
        REQUIRE(dftu_store_ns(store, "plugin.toy.second", 0,
                              DFTU_STORE_FOLD_NONE, 1, 0, &ns,
                              &err) == DFTU_OK);
        const char* paths[] = {PINNED.data()};
        dftu_store_scope scope{DFTU_STORE_SCOPE_FILE, paths, 1};
        dftu_store_batch_t* pinned = nullptr;
        REQUIRE(dftu_store_batch(store, ns, &scope, 7, nullptr, 0, &pinned,
                                 &err) == DFTU_OK);
        REQUIRE(dftu_store_batch_put(
                    pinned, reinterpret_cast<const std::uint8_t*>("p"), 1,
                    reinterpret_cast<const std::uint8_t*>("p"), 1,
                    &err) == DFTU_OK);
        REQUIRE(dftu_store_batch_commit(&pinned, 1, &err) == DFTU_OK);
        dftu_store_ns_free(ns);
    }
    ~Run() {
        fold.reset();
        dftu_store_free(store);
    }

    dstd::Path store_dir() const {
        return trace::index::store_of(dir.path().str());
    }

    static dstd::Result<void> step_fold(plugins::host::PluginFold& to,
                                        dstd::StringIntern& intern,
                                        dstd::PathView root, const Batch& batch,
                                        std::uint64_t dur) {
        const dstd::Vector<FoldEvent> events = {
            make_event(intern, "POSIX", "a", 1, 1, 1, dur),
            make_event(intern, "POSIX", "b", 1, 1, 2, dur * 2)};
        trace::views::detail::ScanUnit unit{};
        unit.index_path = dstd::Path(root);
        t_batch = &batch;
        auto stepped = to.step(trace::views::detail::FoldBatch{
            dstd::Span<const FoldEvent>(events.data(), events.size()),
            unit,
            {}});
        t_batch = nullptr;
        return stepped;
    }
    /// Steps one batch of two events, "a" with `dur` and "b" with twice that.
    dstd::Result<void> step(const Batch& batch, std::uint64_t dur) {
        bus.clear();
        return step_fold(*fold, intern, dir.path(), batch, dur);
    }

    /// Writes what is committed, as the end of the scan does.
    void flush() {
        dftu_error err = DFTU_ERROR_INIT;
        REQUIRE(dftu_store_flush(store, &err) == DFTU_OK);
    }
    /// What a reader that opens the files now sees of `key`: its value in both
    /// namespaces, "-" for none and "torn" when they differ.
    dstd::String stored(dstd::StringView key,
                        dstd::StringView scope = "/a.pfw") const {
        const auto snapshot = store::test_support::open_snapshot(store_dir());
        dstd::Vector<dstd::String> seen;
        for (const char* name : SPACES) {
            const auto spec = store::test_support::durable_spec(
                dstd::fmt<"plugin.toy.{}">(name));
            auto found = snapshot->get(
                spec, store::test_support::file_scope(scope), bytes_of(key));
            seen.push_back(found.has_value() && found->has_value()
                               ? store::test_support::to_std((*found)->bytes())
                               : dstd::String("-"));
        }
        return seen[0] == seen[1] ? seen[0] : dstd::String("torn");
    }
    dstd::Result<bool> finalize() {
        return default_runtime().block_on(
            fold->finalize(trace::views::detail::CoverageSet{}));
    }
    /// {rows, sum of dur} of "a" plus those of "b"; -1 for no result.
    dstd::Pair<double, double> totals() {
        dftu_dataframe* const frame = result_frame(named, ACC);
        if (frame == nullptr) return {-1, -1};
        dstd::Pair<double, double> out{0, 0};
        dftu_series* const n = dftu_dataframe_column(frame, "n");
        dftu_series* const sum = dftu_dataframe_column(frame, "sum_dur");
        for (std::int64_t r = 0; r < dftu_series_length(n); ++r) {
            out.first += num_at(n, r);
            out.second += num_at(sum, r);
        }
        dftu_series_free(n);
        dftu_series_free(sum);
        return out;
    }

    dftu_utils_test::ScopedTestDir dir{"plugin_batch_txn"};
    dftu_plugin plugin = stateless_plugin(run_batch);
    dstd::StringIntern intern;
    plugins::NamedResultRegistry named;
    FoldPortBus bus;
    dftu_store_t* store = nullptr;
    dstd::UniquePtr<plugins::host::PluginFold> fold;
};

using Totals = dstd::Pair<double, double>;

Batch full_batch(dstd::StringView key) {
    Batch batch;
    batch.key = dstd::String(key);
    batch.publish = dstd::String(key);
    return batch;
}

dstd::String on_bus(const FoldPortBus& bus) {
    std::uint32_t size = 0;
    const void* const data = bus.consume(dstd::hash::fnv1a_hash(PORT), &size);
    if (data == nullptr) return "-";
    REQUIRE(size == sizeof(Note));
    return static_cast<const Note*>(data)->text;
}

Columns typed_columns(dataframe::Series keys, dataframe::Series values) {
    Columns out;
    out.emplace_back("k", std::move(keys));
    out.emplace_back("v", std::move(values));
    return out;
}

dataframe::Series ints(dstd::Vector<std::int64_t> v) {
    return dataframe::Series::flat(dataframe::TypeId::Int64, v.data(),
                                   static_cast<std::int64_t>(v.size()),
                                   nullptr);
}
dataframe::Series floats(dstd::Vector<double> v) {
    return dataframe::Series::flat(dataframe::TypeId::Float64, v.data(),
                                   static_cast<std::int64_t>(v.size()),
                                   nullptr);
}

/// Bytes that do not compress.
dstd::String noise(std::size_t size) {
    dstd::String out(size, '\0');
    std::uint32_t state = 1;
    for (char& c : out) {
        state = state * 1664525U + 1013904223U;
        c = static_cast<char>(state >> 24);
    }
    return out;
}

/// `name` = `value` in the environment while it lives.
class ScopedEnv {
   public:
    ScopedEnv(dstd::CStringView name, dstd::CStringView value) : name_(name) {
        if (const char* const old = std::getenv(name.c_str())) old_ = old;
        ::setenv(name.c_str(), value.c_str(), 1);
    }
    ~ScopedEnv() {
        if (old_)
            ::setenv(name_.c_str(), old_->c_str(), 1);
        else
            ::unsetenv(name_.c_str());
    }
    ScopedEnv(const ScopedEnv&) = delete;
    ScopedEnv& operator=(const ScopedEnv&) = delete;

   private:
    dstd::CStringView name_;
    dstd::Optional<dstd::String> old_;
};

/// Caps the heap at what it holds now and `room` more bytes while it lives. The
/// cap also keeps back room for each thread heap, which grows with the
/// processors, so that part comes on top.
class ScopedCap {
   public:
    explicit ScopedCap(std::size_t room) {
        memory::detail::trim(memory::detail::Mode::All);
        const std::size_t want =
            memory::detail::Manager::get().stats().reserved + room;
        std::size_t cap = want;
        while (memory::detail::fallible_cap_for(cap) < want)
            cap += want - memory::detail::fallible_cap_for(cap);
        memory::Config capped;
        capped.hard_cap = cap;
        capped.budget = want;
        memory::configure(capped);
    }
    ~ScopedCap() { memory::configure(memory::Config{}); }
    ScopedCap(const ScopedCap&) = delete;
    ScopedCap& operator=(const ScopedCap&) = delete;
};

/// Every file write past `limit` bytes of its file fails while it lives.
class ScopedFileLimit {
   public:
    explicit ScopedFileLimit(std::uint64_t limit) {
        old_handler_ = std::signal(SIGXFSZ, SIG_IGN);
        ::getrlimit(RLIMIT_FSIZE, &old_);
        rlimit now = old_;
        now.rlim_cur = static_cast<rlim_t>(limit);
        ::setrlimit(RLIMIT_FSIZE, &now);
    }
    ~ScopedFileLimit() {
        ::setrlimit(RLIMIT_FSIZE, &old_);
        std::signal(SIGXFSZ, old_handler_);
    }
    ScopedFileLimit(const ScopedFileLimit&) = delete;
    ScopedFileLimit& operator=(const ScopedFileLimit&) = delete;

   private:
    rlimit old_{};
    void (*old_handler_)(int) = SIG_DFL;
};

}  // namespace

TEST_CASE("a batch that fails keeps nothing and the next one counts") {
    Run run;
    REQUIRE(run.step(full_batch("k1"), 10).has_value());
    CHECK(on_bus(run.bus) == "k1");
    run.flush();
    REQUIRE(run.stored("k1") == "v");

    Batch bad = full_batch("k2");
    dstd::StringView expected;
    SUBCASE("the callback fails after its calls") {
        bad.last = [](const plugins::Host&, const dftu_dataframe*) {
            return DFTU_E_INVALID;
        };
        expected = "on_batch";
    }
    SUBCASE("the callback ignores a fold that the host refuses") {
        bad.last = [](const plugins::Host& host, const dftu_dataframe* df) {
            const auto acc = host.agg("texts", {"name"},
                                      {plugins::agg::sum("cat", "sum_cat")});
            CHECK(plugin_test::feed_agg(acc, df) < 0);
            return DFTU_OK;
        };
        expected = "agg 'texts'";
    }
    SUBCASE("the callback ignores a commit that the host refuses") {
        bad.last = [](const plugins::Host& host, const dftu_dataframe*) {
            const plugins::Store store = host.store();
            const auto ns = space(store, "first");
            REQUIRE(ns.has_value());
            auto one = store.batch(*ns, plugins::StoreScope::file("/a.pfw"));
            REQUIRE(one.has_value());
            dstd::Vector<plugins::StoreBatch> group;
            group.push_back(std::move(*one));
            group.emplace_back();
            CHECK_FALSE(store
                            .commit(dstd::Span<plugins::StoreBatch>(
                                group.data(), group.size()))
                            .has_value());
            return DFTU_OK;
        };
        expected = "store commit";
    }
    SUBCASE("the callback ignores a fold of no frame") {
        bad.raw = [](dftu_ctx* ctx, const dftu_plugin_host* host,
                     const dftu_dataframe* df) {
            const auto* const agg = static_cast<const dftu_svc_agg*>(
                host->get_service(host->h, DFTU_SVC_AGG));
            const char* keys[] = {"name"};
            const dftu_agg_col rows{DFTU_AGG_COUNT, nullptr, "n", 0.0, nullptr};
            dftu_agg* acc = nullptr;
            REQUIRE(agg->agg_new(ctx, host->h, "other", keys, 1, &rows, 1,
                                 &acc) == DFTU_OK);
            CHECK(agg->agg_accumulate(ctx, host->h, acc, nullptr) ==
                  DFTU_E_INVALID);
            CHECK(agg->agg_accumulate(ctx, host->h, nullptr, df) ==
                  DFTU_E_INVALID);
            return DFTU_OK;
        };
        expected = "the accumulator and the frame are required";
    }
    SUBCASE("the callback ignores a store write that the host refuses") {
        using Write = dftu_status (*)(const dftu_svc_store*, dftu_ctx*,
                                      dftu_store_batch_t*);
        Write write = nullptr;
        bool no_handle = false;
        bool on_thread = false;
        SUBCASE("a put") {
            write = [](const dftu_svc_store* store, dftu_ctx* ctx,
                       dftu_store_batch_t* batch) {
                return store->put(ctx, batch, raw_bytes("k2"), 2, nullptr, 1);
            };
            SUBCASE("with a batch") {}
            SUBCASE("with no batch") { no_handle = true; }
            SUBCASE("on another thread") { on_thread = true; }
        }
        SUBCASE("a fold") {
            write = [](const dftu_svc_store* store, dftu_ctx* ctx,
                       dftu_store_batch_t* batch) {
                return store->fold(ctx, batch, raw_bytes("k2"), 2, nullptr, 1);
            };
        }
        SUBCASE("an erase") {
            write = [](const dftu_svc_store* store, dftu_ctx* ctx,
                       dftu_store_batch_t* batch) {
                return store->erase(ctx, batch, nullptr, 1);
            };
        }
        SUBCASE("an erase of a range") {
            write = [](const dftu_svc_store* store, dftu_ctx* ctx,
                       dftu_store_batch_t* batch) {
                return store->erase_range(ctx, batch, nullptr, 1, nullptr, 1);
            };
        }
        bad.raw = [=](dftu_ctx* ctx, const dftu_plugin_host* host,
                      const dftu_dataframe*) {
            const dftu_svc_store* const store = store_service(host);
            dftu_store_batch_t* batch =
                no_handle ? nullptr : raw_batch(ctx, host, "k2");
            dftu_status refused = DFTU_OK;
            if (on_thread)
                dstd::Thread([&] {
                    test_plugin_common::Ctx own;
                    refused = write(store, own.get(), batch);
                }).join();
            else
                refused = write(store, ctx, batch);
            CHECK(refused == DFTU_E_INVALID);
            if (batch != nullptr)
                CHECK(store->commit(ctx, host->h, batch) == DFTU_OK);
            return DFTU_OK;
        };
        expected = "a store write of the batch was refused";
    }
    SUBCASE("the store refuses the second namespace") {
        bad.scope = dstd::String(PINNED);
        expected = "stores first, second: the commit failed: ";
    }
    SUBCASE("the store refuses the second commit of the batch") {
        bad.last = [](const plugins::Host& host, const dftu_dataframe*) {
            Batch again = full_batch("k2");
            again.scope = dstd::String(PINNED);
            // The refusal comes at the end of the batch, not here.
            CHECK(commit_both(host, again).has_value());
            return DFTU_OK;
        };
        expected = "stores first, second: the commit failed: ";
    }
    const auto failed = run.step(bad, 1000);
    REQUIRE_FALSE(failed.has_value());
    CHECK_MESSAGE(
        failed.error().message().find(expected) != dstd::StringView::npos,
        failed.error().message());
    CHECK(on_bus(run.bus) == "-");
    run.flush();
    CHECK(run.stored("k1") == "v");
    CHECK(run.stored("k2") == "-");
    CHECK(run.stored("k2", PINNED) == "-");

    REQUIRE(run.step(full_batch("k3"), 100).has_value());
    CHECK(on_bus(run.bus) == "k3");
    REQUIRE(run.finalize().has_value());
    CHECK(run.totals() == Totals{4, 330});
    CHECK(run.stored("k3") == "v");
}

TEST_CASE("a write error in the commit keeps the batch out") {
    Run run;
    REQUIRE(run.step(full_batch("k1"), 10).has_value());
    run.flush();
    Batch bad = full_batch("k2");
    // A big value is written in the commit.
    bad.value = noise(store::engine::BIG_VALUE_BYTES * 2);
    {
        const ScopedFileLimit limit(4096);
        const auto failed = run.step(bad, 1000);
        REQUIRE_FALSE(failed.has_value());
        CHECK_MESSAGE(failed.error().message().find("the commit failed") !=
                          dstd::StringView::npos,
                      failed.error().message());
    }
    CHECK(on_bus(run.bus) == "-");
    // The writer keeps the error, so the next batch is refused as a whole too.
    CHECK_FALSE(run.step(full_batch("k3"), 100).has_value());
    CHECK(on_bus(run.bus) == "-");
    CHECK(run.stored("k1") == "v");
    CHECK(run.stored("k2") == "-");
    CHECK(run.stored("k3") == "-");
    CHECK_FALSE(run.finalize().has_value());
    CHECK(run.totals() == Totals{2, 30});
}

TEST_CASE("a write error after the commit fails the run and shows nothing") {
    store::engine::CommitterTestHook::reset();
    Run run;
    REQUIRE(run.step(full_batch("k1"), 10).has_value());
    run.flush();
    Batch late = full_batch("k2");
    const auto check_failed = [&] {
        CHECK_FALSE(run.finalize().has_value());
        CHECK_FALSE(run.step(full_batch("k3"), 100).has_value());
        CHECK(run.stored("k1") == "v");
        CHECK(run.stored("k2") == "-");
        CHECK(run.stored("k3") == "-");
    };
    SUBCASE("the write of the extents") {
        late.last = [](const plugins::Host& host, const dftu_dataframe*) {
            Batch part = full_batch("");
            part.value = noise(store::engine::BIG_VALUE_BYTES / 2);
            for (int i = 0; i < 24; ++i) {
                part.key = dstd::fmt<"r{}">(i);
                REQUIRE(commit_both(host, part).has_value());
            }
            return DFTU_OK;
        };
        const ScopedFileLimit limit(4096);
        REQUIRE(run.step(late, 1000).has_value());
        check_failed();
        CHECK(run.stored("r0") == "-");
        CHECK(run.stored("r23") == "-");
    }
    SUBCASE("the sync before the record") {
        REQUIRE(run.step(late, 1000).has_value());
        store::engine::CommitterTestHook::fail_next_sync(true);
        check_failed();
    }
    SUBCASE("the write of the record") {
        REQUIRE(run.step(late, 1000).has_value());
        store::engine::CommitterTestHook::fail_next_record(true);
        check_failed();
    }
    store::engine::CommitterTestHook::reset();
}

TEST_CASE("a spill that fails refuses the batch before the store commit") {
    Run run(1);
    REQUIRE(run.step(full_batch("k1"), 10).has_value());
    {
        const ScopedEnv no_dir(common::constants::SPILL_DIR_ENV,
                               "/dev/null/spill");
        for (const bool with_store : {true, false}) {
            Batch bad = full_batch("k2");
            if (!with_store) bad.key.clear();
            const auto failed = run.step(bad, 1000);
            REQUIRE_FALSE(failed.has_value());
            CHECK_MESSAGE(failed.error().message().find("spill") !=
                              dstd::StringView::npos,
                          failed.error().message());
            CHECK(on_bus(run.bus) == "-");
        }
    }
    run.flush();
    CHECK(run.stored("k1") == "v");
    CHECK(run.stored("k2") == "-");
    CHECK(run.fold->agg_spill_runs(ACC) == 0);
    REQUIRE(run.step(full_batch("k3"), 100).has_value());
    CHECK(run.fold->agg_spill_runs(ACC) == 1);
    REQUIRE(run.finalize().has_value());
    CHECK(run.totals() == Totals{4, 330});
    CHECK(run.stored("k3") == "v");
}

TEST_CASE("a batch whose column types the live state refuses is kept out") {
    // Two integers past 2^53 round to one float, so an integer key column with
    // both of them takes no float key.
    constexpr std::int64_t WIDE = std::int64_t{1} << 53;
    for (const bool with_store : {true, false}) {
        CAPTURE(with_store);
        Run run;
        const auto batch = [&](dstd::StringView key, Columns typed) {
            Batch out = full_batch(key);
            if (!with_store) out.key.clear();
            out.typed = std::move(typed);
            return out;
        };
        REQUIRE(run.step(batch("k1", typed_columns(ints({WIDE, WIDE + 1}),
                                                   ints({1, 2}))),
                         10)
                    .has_value());
        const auto failed = run.step(
            batch("k2", typed_columns(floats({0.5}), ints({1000}))), 1000);
        REQUIRE_FALSE(failed.has_value());
        CHECK_MESSAGE(failed.error().message().find("agg 'typed'") !=
                          dstd::StringView::npos,
                      failed.error().message());
        CHECK(on_bus(run.bus) == "-");
        REQUIRE(run.step(batch("k3", typed_columns(ints({WIDE, 7}),
                                                   floats({0.25, 4}))),
                         100)
                    .has_value());
        REQUIRE(run.finalize().has_value());
        CHECK(run.totals() == Totals{4, 330});
        CHECK(run.stored("k2") == "-");
        CHECK(run.stored("k3") == (with_store ? "v" : "-"));
        dftu_dataframe* const frame = result_frame(run.named, "typed");
        REQUIRE(frame != nullptr);
        dftu_series* const sum = dftu_dataframe_column(frame, "sum_v");
        double all = 0;
        for (std::int64_t r = 0; r < dftu_series_length(sum); ++r)
            all += num_at(sum, r);
        CHECK(dftu_series_length(sum) == 3);
        CHECK(all == 7.25);
        dftu_series_free(sum);
    }
}

TEST_CASE("a batch whose values a fold of its types refuses is kept out") {
    Run run;
    Batch first = full_batch("k1");
    Batch bad = full_batch("k2");
    std::size_t room = 0;
    SUBCASE("a nested value that has no text") {
        // A row with no order value is skipped, so the first batch passes.
        const auto pick = [](bool ordered) {
            return [ordered](const plugins::Host& host, const dftu_dataframe*) {
                const std::uint8_t validity = ordered ? 1 : 0;
                const std::int64_t one = 1;
                const std::int32_t offsets[] = {0, 1};
                dataframe::DataFrame frame;
                for (const char* name : {"k", "list", "order"})
                    frame.names.emplace_back(name);
                frame.columns.push_back(ints({1}));
                frame.columns.push_back(
                    dataframe::Series::list(offsets, ints({7})));
                frame.columns.push_back(dataframe::Series::flat(
                    dataframe::TypeId::Int64, &one, 1, &validity));
                dftu_dataframe* const own =
                    dataframe::dataframe_handle_wrap(std::move(frame));
                const auto acc =
                    host.agg("nested", {"k"},
                             {plugins::agg::argmax("list", "top", "order")});
                plugin_test::feed_agg(acc, own);
                dftu_dataframe_free(own);
                return DFTU_OK;
            };
        };
        first.last = pick(false);
        bad.last = pick(true);
    }
    SUBCASE("a float sum that needs memory past the cap") {
        constexpr std::size_t ROWS = std::size_t{1} << 22;
        first.typed = typed_columns(ints({1}), floats({1}));
        bad.typed = typed_columns(ints(dstd::Vector<std::int64_t>(ROWS, 1)),
                                  floats(dstd::Vector<double>(ROWS, 1e305)));
        room = ROWS * sizeof(double) / 2;
    }
    REQUIRE(run.step(first, 10).has_value());
    dstd::Optional<ScopedCap> cap;
    if (room != 0) cap.emplace(room);
    const auto failed = run.step(bad, 1000);
    REQUIRE_FALSE(failed.has_value());
    CHECK_MESSAGE(
        failed.error().message().find("accumulate") != dstd::StringView::npos,
        failed.error().message());
    cap.reset();
    CHECK(on_bus(run.bus) == "-");
    REQUIRE(run.step(full_batch("k3"), 100).has_value());
    REQUIRE(run.finalize().has_value());
    CHECK(run.totals() == Totals{4, 330});
    CHECK(run.stored("k1") == "v");
    CHECK(run.stored("k2") == "-");
    CHECK(run.stored("k3") == "v");
}

TEST_CASE("a batch of other column types joins the live state") {
    for (const bool with_store : {true, false}) {
        CAPTURE(with_store);
        Run run;
        double want = 0;
        for (int i = 0; i < 6; ++i) {
            Batch batch;
            if (with_store) batch.key = dstd::fmt<"k{}">(i);
            // Key and value go from integers to floats and back.
            const double v = i + 1;
            batch.typed = typed_columns(
                i % 3 == 1 ? floats({1.0, 2.5}) : ints({1, 2}),
                i % 2 == 0 ? ints({i + 1, 10}) : floats({v, 10.0}));
            want += v + 10;
            REQUIRE(run.step(batch, 1).has_value());
        }
        REQUIRE(run.finalize().has_value());
        dftu_dataframe* const frame = result_frame(run.named, "typed");
        REQUIRE(frame != nullptr);
        dftu_series* const sum = dftu_dataframe_column(frame, "sum_v");
        double all = 0;
        for (std::int64_t r = 0; r < dftu_series_length(sum); ++r)
            all += num_at(sum, r);
        CHECK(dftu_series_length(sum) == 3);
        CHECK(all == want);
        dftu_series_free(sum);
    }
}

namespace {

constexpr int OP_NAMES = 7;

/// Aggregates over a number, a text and both.
constexpr dftu_agg_col OPS[] = {
    {DFTU_AGG_COUNT, nullptr, "n", 0.0, nullptr},
    {DFTU_AGG_SUM, "dur", "sum", 0.0, nullptr},
    {DFTU_AGG_MIN, "dur", "min", 0.0, nullptr},
    {DFTU_AGG_MAX, "dur", "max", 0.0, nullptr},
    {DFTU_AGG_MEAN, "dur", "mean", 0.0, nullptr},
    {DFTU_AGG_VAR, "dur", "var", 0.0, nullptr},
    {DFTU_AGG_STD, "dur", "std", 0.0, nullptr},
    {DFTU_AGG_FIRST, "dur", "first", 0.0, nullptr},
    {DFTU_AGG_LAST, "dur", "last", 0.0, nullptr},
    {DFTU_AGG_PCT, "dur", "median", 0.5, nullptr},
    {DFTU_AGG_ARGMAX, "cat", "slowest", 0.0, "dur"},
    {DFTU_AGG_ARGMIN, "cat", "fastest", 0.0, "dur"},
};

dftu_status run_ops(dftu_ctx* ctx, void*, const dftu_dataframe* df,
                    const dftu_plugin_host* raw) {
    const dftu_status st =
        plugin_test::accumulate_raw(ctx, raw, ACC, "name", OPS, df);
    if (st < 0 || t_batch->key.empty()) return st;
    return test_plugin_common::as_status(
        commit_both(plugins::detail::host_from_raw(raw, ctx), *t_batch));
}

}  // namespace

TEST_CASE("a batch with a store commit folds to the same aggregate") {
    dstd::Map<dstd::String, dstd::Vector<dstd::String>> rows[2];
    for (const int with_store : {0, 1}) {
        Run run(8192);
        run.plugin.on_batch = run_ops;
        for (int b = 0; b < 40; ++b) {
            dstd::Vector<FoldEvent> events;
            for (int i = 0; i < 50; ++i) {
                const int at = b * 50 + i;
                events.push_back(
                    make_event(run.intern, dstd::fmt<"c{}">(at % 11),
                               dstd::fmt<"n{}">(at % (OP_NAMES * 13)), 1, 1,
                               static_cast<std::uint64_t>(at),
                               static_cast<std::uint64_t>(at * 7919 % 1000)));
            }
            Batch batch;
            if (with_store != 0) batch.key = dstd::fmt<"k{}">(b);
            trace::views::detail::ScanUnit unit{};
            unit.index_path = dstd::Path(run.dir.path());
            t_batch = &batch;
            REQUIRE(run.fold
                        ->step({dstd::Span<const FoldEvent>(events.data(),
                                                            events.size()),
                                unit,
                                {}})
                        .has_value());
            t_batch = nullptr;
        }
        CHECK(run.fold->agg_spill_runs(ACC) > 0);
        REQUIRE(run.finalize().has_value());
        dftu_dataframe* const frame = result_frame(run.named, ACC);
        REQUIRE(frame != nullptr);
        const dataframe::DataFrame& out =
            dataframe::dataframe_handle_view(frame);
        const dataframe::Series key = out.column("name");
        for (std::int64_t r = 0; r < out.num_rows(); ++r) {
            auto& row = rows[with_store][dstd::String(key.string_at(r))];
            for (const dataframe::Series& c : out.columns) {
                if (c.type() == dataframe::TypeId::String) {
                    row.push_back(dstd::String(c.string_at(r)));
                    continue;
                }
                dftu_series* const one = c.share().release();
                row.push_back(dstd::fmt<"{:.6f}">(num_at(one, r)));
                dftu_series_free(one);
            }
        }
    }
    CHECK(rows[0].size() == OP_NAMES * 13);
    CHECK(rows[0] == rows[1]);
}

TEST_CASE("a batch that does not fit the hard cap keeps the store clean") {
    constexpr std::int64_t ROWS = std::int64_t{1} << 18;
    dstd::Vector<std::int64_t> keys(ROWS);
    std::iota(keys.begin(), keys.end(), 0);
    dataframe::Series values;
    dstd::Optional<dataframe::Series> float_keys;
    // Room for the small aggregate and the store group, not for this one.
    std::size_t room = std::size_t{16} << 20;
    SUBCASE("a frame that folds after the commit") {
        values = ints(dstd::Vector<std::int64_t>(ROWS, 1));
    }
    SUBCASE("a delta that merges after the commit") {
        values = floats(dstd::Vector<double>(ROWS, 1e305));
    }
    SUBCASE("a delta that joins a copy") {
        values = ints(dstd::Vector<std::int64_t>(ROWS, 1));
        float_keys = floats(dstd::Vector<double>(keys.begin(), keys.end()));
        // Enough for the delta and its merge, not for the bytes between.
        SUBCASE("with little room") {}
        SUBCASE("with room for a part") { room = std::size_t{96} << 20; }
    }
    Run run;
    Batch first = full_batch("k1");
    first.typed = typed_columns(ints({1}), ints({1}));
    REQUIRE(run.step(first, 10).has_value());
    Batch bad = full_batch("k2");
    bad.typed = typed_columns(float_keys ? std::move(*float_keys) : ints(keys),
                              std::move(values));
    dstd::Optional<ScopedCap> cap;
    bad.last = [&](const plugins::Host&, const dftu_dataframe*) {
        cap.emplace(room);
        return DFTU_OK;
    };
    const auto failed = run.step(bad, 1000);
    cap.reset();
    REQUIRE_FALSE(failed.has_value());
    CHECK_MESSAGE(
        failed.error().message().find("agg 'typed' accumulate: no memory") !=
            dstd::StringView::npos,
        failed.error().message());
    CHECK(on_bus(run.bus) == "-");
    REQUIRE(run.step(full_batch("k3"), 100).has_value());
    REQUIRE(run.finalize().has_value());
    CHECK(run.totals() == Totals{4, 330});
    CHECK(run.stored("k1") == "v");
    CHECK(run.stored("k2") == "-");
    CHECK(run.stored("k3") == "v");
}

namespace {

constexpr std::size_t MIB = std::size_t{1} << 20;
// The live tables are full, and the groups of a large batch pass a power of two
// by one, so every table grows as much as it can.
constexpr std::int64_t LIVE_GROUPS = std::int64_t{1} << 16;
constexpr std::int64_t MANY_ROWS = (std::int64_t{1} << 17) + 1;
constexpr const char* VALUES[] = {"v0", "v1", "v2", "v3",
                                  "v4", "v5", "v6", "v7"};

/// An accumulator over the key "k", the batches it holds and one more that
/// meets it under a hard cap.
struct CapShape {
    dstd::Vector<dftu_agg_col> specs;
    dstd::Vector<Columns> before;
    Columns last;
    std::uint64_t budget = memory::NO_SPILL_BUDGET;
};

dstd::Vector<std::int64_t> counting(std::int64_t rows) {
    dstd::Vector<std::int64_t> out(static_cast<std::size_t>(rows));
    std::iota(out.begin(), out.end(), 0);
    return out;
}

/// The keys 0 to `rows` with `value` in each of `width` value columns.
Columns wide_columns(std::int64_t rows, const dataframe::Series& value,
                     std::size_t width) {
    Columns out;
    out.emplace_back("k", ints(counting(rows)));
    for (std::size_t i = 0; i < width; ++i)
        out.emplace_back(VALUES[i], value.share());
    return out;
}

/// The row count, then a sum of each of `width` value columns.
dstd::Vector<dftu_agg_col> sums(std::size_t width) {
    dstd::Vector<dftu_agg_col> out;
    out.push_back({DFTU_AGG_COUNT, nullptr, "n", 0.0, nullptr});
    for (std::size_t i = 0; i < width; ++i)
        out.push_back({DFTU_AGG_SUM, VALUES[i], VALUES[i], 0.0, nullptr});
    return out;
}

dataframe::Series ones(std::int64_t rows) {
    return ints(dstd::Vector<std::int64_t>(static_cast<std::size_t>(rows), 1));
}
dataframe::Series reals(std::int64_t rows, double value) {
    return floats(dstd::Vector<double>(static_cast<std::size_t>(rows), value));
}
dataframe::Series words(std::int64_t rows) {
    dstd::Vector<dstd::String> out;
    for (std::int64_t i = 0; i < rows; ++i)
        out.push_back(dstd::fmt<"word {}">(i));
    return dataframe::Series::strings(
        dstd::Span<const dstd::String>(out.data(), out.size()));
}

/// Two rows of one in a column of two chunks.
dataframe::Series chunked_ones() {
    dstd::Vector<dstd::SharedPtr<dftu_series>> chunks;
    for (int i = 0; i < 2; ++i)
        chunks.push_back(adopt_series(ones(1).release()));
    return dataframe::Series{dataframe::make_chunked(std::move(chunks))};
}

/// The entries of `values` that `codes` name, as a dictionary column.
dataframe::Series dictionary_ints(dstd::Vector<std::int32_t> codes,
                                  dstd::Vector<std::int64_t> values) {
    dataframe::Series out = dataframe::Series::flat(
        dataframe::TypeId::Int32, codes.data(),
        static_cast<std::int64_t>(codes.size()), nullptr);
    dftu_series* const h = out.handle();
    h->type = dataframe::TypeId::Int64;
    h->encoding = dataframe::Encoding::Dictionary;
    h->set_child(adopt_series(ints(std::move(values)).release()));
    return out;
}

enum class Shape {
    First,
    Delta,
    SetUnion,
    StagedFloat,
    Dictionary,
    Chunked,
    DeltaFloat,
    SmallPlain,
    SecondInt,
    FloatKeys,
    TextKeys,
    AfterSpill,
    WideAfterSpill,
    SplitSum,
    BoundedDelta,
    Count,
};

/// A live state of LIVE_GROUPS groups and sums of `width` integer columns,
/// which it keeps in the short form. The integer keys of `last` go on from
/// its last one.
CapShape light_live(std::size_t width, Columns last) {
    const std::int64_t rows = last[0].second.length();
    dstd::Vector<std::int64_t> keys(static_cast<std::size_t>(rows));
    std::iota(keys.begin(), keys.end(), LIVE_GROUPS);
    last[0].second = ints(std::move(keys));
    CapShape out;
    out.specs = sums(width);
    out.before.push_back(wide_columns(LIVE_GROUPS, ones(LIVE_GROUPS), width));
    out.last = std::move(last);
    return out;
}

CapShape make_shape(Shape shape) {
    const std::size_t width = std::size(VALUES);
    constexpr double HUGE_VALUE = std::numeric_limits<double>::max() / 1.5;
    CapShape out;
    const auto with_words = [&](std::int64_t rows, dataframe::Series value) {
        Columns columns = wide_columns(rows, value, 1);
        columns.emplace_back("s", words(rows));
        return columns;
    };
    const dftu_agg_col texts{DFTU_AGG_SET_UNION, "s", "texts", 0.0, nullptr};
    switch (shape) {
        case Shape::First:
            out.specs = sums(1);
            out.last = wide_columns(MANY_ROWS, ones(MANY_ROWS), 1);
            break;
        case Shape::Delta:
            out.specs = sums(1);
            out.before.push_back(wide_columns(1, ones(1), 1));
            out.last = wide_columns(MANY_ROWS, words(MANY_ROWS), 1);
            out.specs[1] = {DFTU_AGG_LAST, VALUES[0], "last", 0.0, nullptr};
            break;
        case Shape::SetUnion:
            out.specs = sums(1);
            out.specs.push_back(texts);
            out.before.push_back(with_words(1, ones(1)));
            out.last = with_words(MANY_ROWS, ones(MANY_ROWS));
            break;
        case Shape::StagedFloat:
            return light_live(width, wide_columns(1, reals(1, 0.5), width));
        case Shape::Dictionary:
            return light_live(
                width, wide_columns(2, dictionary_ints({0, 0}, {1}), width));
        case Shape::Chunked:
            return light_live(width, wide_columns(2, chunked_ones(), width));
        case Shape::DeltaFloat:
            return light_live(width,
                              wide_columns(2, reals(2, HUGE_VALUE), width));
        case Shape::SmallPlain:
            return light_live(width, wide_columns(2, ones(2), width));
        case Shape::SecondInt: {
            // Most of this delta is stats, which the merge reads back whole
            // when the live columns are wider.
            constexpr std::int64_t ROWS = (std::int64_t{1} << 15) + 1;
            const auto batch = [&](std::int64_t rows, dataframe::Series value) {
                Columns columns = wide_columns(rows, value, width);
                const dstd::Vector<dstd::String> word(
                    static_cast<std::size_t>(rows), "a");
                columns.emplace_back("s", dataframe::Series::strings(
                                              dstd::Span<const dstd::String>(
                                                  word.data(), word.size())));
                return columns;
            };
            out.specs = sums(width);
            out.specs.push_back(texts);
            out.before.push_back(batch(1, ones(1)));
            out.before.push_back(batch(1, reals(1, 0.5)));
            out.last = batch(ROWS, ones(ROWS));
            break;
        }
        case Shape::FloatKeys:
            out = light_live(width, wide_columns(2, ones(2), width));
            out.last[0].second = floats({0.5, 1.0});
            break;
        case Shape::TextKeys:
            out = light_live(width, wide_columns(2, ones(2), width));
            out.last[0].second = words(2);
            break;
        case Shape::AfterSpill:
            out = light_live(1, wide_columns(MANY_ROWS, ones(MANY_ROWS), 1));
            out.budget = MIB;
            break;
        case Shape::WideAfterSpill:
            out = light_live(width, wide_columns(1, ones(1), width));
            out.budget = MIB;
            break;
        case Shape::SplitSum:
            out.specs = sums(1);
            out.before.push_back(wide_columns(1, reals(1, 1.0), 1));
            out.last = wide_columns(MANY_ROWS, reals(MANY_ROWS, 1e305), 1);
            break;
        case Shape::BoundedDelta:
            out.specs = sums(1);
            out.specs.push_back(texts);
            out.before.push_back(with_words(2, reals(2, HUGE_VALUE)));
            out.last = with_words(MANY_ROWS, reals(MANY_ROWS, 0.5));
            break;
        case Shape::Count:
            break;
    }
    return out;
}

/// Whether the last batch of `shape` commits with `room` more bytes under a
/// hard cap that is there before the batch starts. A refused one must leave
/// nothing.
bool fits(const CapShape& shape, std::size_t room) {
    Run run(shape.budget);
    double rows = 0;
    const auto feed = [&](const Columns& columns, dstd::StringView key) {
        Batch batch = full_batch(key);
        batch.accumulate = false;
        batch.raw = [&](dftu_ctx* ctx, const dftu_plugin_host* host,
                        const dftu_dataframe*) {
            dataframe::DataFrame frame;
            for (const auto& [name, column] : columns) {
                frame.names.emplace_back(name);
                frame.columns.push_back(column.share());
            }
            dftu_dataframe* const own =
                dataframe::dataframe_handle_wrap(std::move(frame));
            const dftu_status st = plugin_test::accumulate_raw(
                ctx, host, "capped", "k",
                dstd::Span<const dftu_agg_col>(shape.specs.data(),
                                               shape.specs.size()),
                own);
            dftu_dataframe_free(own);
            return st;
        };
        const auto stepped = run.step(batch, 1);
        if (stepped) rows += static_cast<double>(columns[0].second.length());
        return stepped;
    };
    for (const Columns& columns : shape.before)
        REQUIRE(feed(columns, "before").has_value());
    dstd::Optional<ScopedCap> cap(std::in_place, room);
    const auto stepped = feed(shape.last, "last");
    cap.reset();
    CHECK(on_bus(run.bus) == (stepped ? "last" : "-"));
    if (!stepped) {
        // The aggregate refuses with the first text, the store with the second.
        const dstd::StringView why = stepped.error().message();
        CHECK_MESSAGE((why.find("no memory") != dstd::StringView::npos ||
                       why.find("hard memory cap") != dstd::StringView::npos),
                      why);
    }
    REQUIRE(run.finalize().has_value());
    CHECK(run.stored("last") == (stepped ? "v" : "-"));
    if (dftu_dataframe* const frame = result_frame(run.named, "capped")) {
        dftu_series* const n = dftu_dataframe_column(frame, "n");
        double all = 0;
        for (std::int64_t r = 0; r < dftu_series_length(n); ++r)
            all += num_at(n, r);
        CHECK(all == rows);
        dftu_series_free(n);
    }
    return stepped.has_value();
}

}  // namespace

namespace {

/// Steps `shape` under `sizes` caps from 1 MiB to `enough` MiB. No size may end
/// the process, and the last one must take the batch.
void commits_with(Shape shape, std::size_t enough, std::size_t sizes = 16) {
    const CapShape made = make_shape(shape);
    for (std::size_t i = 0; i < sizes; ++i) {
        const std::size_t room = 1 + enough * i / sizes;
        CAPTURE(room);
        (void)fits(made, room * MIB);
    }
    CHECK(fits(made, enough * MIB));
}

}  // namespace

TEST_CASE("a first batch asks for its room") { commits_with(Shape::First, 56); }

TEST_CASE("a batch that folds into a delta asks for its room") {
    commits_with(Shape::Delta, 320);
}

TEST_CASE("a batch of value sets asks for its room") {
    commits_with(Shape::SetUnion, 272);
}

TEST_CASE("a batch after a spill asks for its room") {
    commits_with(Shape::AfterSpill, 52);
}

TEST_CASE("a wide batch after a spill asks for its room") {
    commits_with(Shape::WideAfterSpill, 128);
}

TEST_CASE("a batch that ends the short form of a state asks for its room") {
    commits_with(Shape::StagedFloat, 268);
    commits_with(Shape::Dictionary, 32);
    commits_with(Shape::Chunked, 268);
    commits_with(Shape::DeltaFloat, 268);
}

TEST_CASE("a batch that keeps the short form of a state fits a small room") {
    commits_with(Shape::SmallPlain, 32);
}

TEST_CASE("the batch after a type change asks for its room") {
    commits_with(Shape::SecondInt, 344, 86);
}

TEST_CASE("a batch of other key types asks for its room") {
    commits_with(Shape::FloatKeys, 280);
    commits_with(Shape::TextKeys, 280);
}

TEST_CASE("a float sum in parts asks for its room once") {
    commits_with(Shape::SplitSum, 208);
    commits_with(Shape::BoundedDelta, 272);
}

TEST_CASE("under a hard cap the port bus grows before the store commit") {
    constexpr int PUBLISHES = 17;
    const dstd::String sent = noise(MIB);
    Batch batch = full_batch("k1");
    batch.raw = [&](dftu_ctx*, const dftu_plugin_host* host,
                    const dftu_dataframe*) {
        const auto* const ports = static_cast<const dftu_svc_ports*>(
            host->get_service(host->h, DFTU_SVC_PORTS));
        for (int i = 0; i < PUBLISHES; ++i)
            ports->publish(host->h, dstd::hash::fnv1a_hash("toy.large"),
                           sent.data(), static_cast<std::uint32_t>(MIB));
        return DFTU_OK;
    };
    bool fitted = false;
    for (const std::size_t room : {8, 24, 40, 56, 64, 72, 88, 104}) {
        CAPTURE(room);
        Run run;
        dstd::Optional<ScopedCap> cap(std::in_place, room * MIB);
        const auto stepped = run.step(batch, 1);
        cap.reset();
        fitted = stepped.has_value();
        if (!fitted)
            CHECK(stepped.error().condition() == dstd::Condition::OutOfMemory);
        CHECK(run.bus.size_bytes() ==
              (fitted ? PUBLISHES * MIB + sizeof(Note) : 0));
        REQUIRE(run.finalize().has_value());
        CHECK(run.stored("k1") == (fitted ? "v" : "-"));
    }
    CHECK(fitted);
}

TEST_CASE("a publish that outgrows the port buffers asks for its room") {
    const dstd::String sent = noise(32 * MIB + 1);
    dstd::Vector<std::size_t> before;
    dstd::Vector<std::size_t> last;
    SUBCASE("sizes that double the capacity twice") {
        last = {16 * MIB, 1, 16 * MIB};
    }
    SUBCASE("more than the batch before left room for") {
        before = {32 * MIB};
        last = {32 * MIB + 1};
    }
    dstd::Vector<std::size_t> now;
    const auto publish = [&](dftu_ctx*, const dftu_plugin_host* host,
                             const dftu_dataframe*) {
        const auto* const ports = static_cast<const dftu_svc_ports*>(
            host->get_service(host->h, DFTU_SVC_PORTS));
        for (const std::size_t len : now)
            ports->publish(host->h, dstd::hash::fnv1a_hash("toy.large"),
                           sent.data(), static_cast<std::uint32_t>(len));
        return DFTU_OK;
    };
    bool fitted = false;
    for (std::size_t room = 8; room <= 200; room += 12) {
        CAPTURE(room);
        Run run;
        if (!before.empty()) {
            now = before;
            Batch batch = full_batch("k0");
            batch.raw = publish;
            REQUIRE(run.step(batch, 1).has_value());
            run.bus.clear();
        }
        now = last;
        Batch batch = full_batch("k1");
        batch.raw = publish;
        dstd::Optional<ScopedCap> cap(std::in_place, room * MIB);
        const auto stepped = run.step(batch, 1);
        cap.reset();
        fitted = stepped.has_value();
        if (!fitted)
            CHECK(stepped.error().condition() == dstd::Condition::OutOfMemory);
        REQUIRE(run.finalize().has_value());
        CHECK(run.stored("k1") == (fitted ? "v" : "-"));
    }
    CHECK(fitted);
}

TEST_CASE("under a hard cap the spill counts what the batch can add") {
    constexpr std::int64_t ROWS = std::int64_t{1} << 18;
    dstd::Vector<std::int64_t> keys(ROWS);
    std::iota(keys.begin(), keys.end(), 0);
    for (const bool capped : {false, true}) {
        CAPTURE(capped);
        Run run(std::uint64_t{8} << 20);
        Batch batch = full_batch("k1");
        batch.typed = typed_columns(ints({1}), ints({1}));
        REQUIRE(run.step(batch, 1).has_value());
        dstd::Optional<ScopedCap> cap;
        if (capped) cap.emplace(std::size_t{1} << 30);
        batch.typed = typed_columns(ints(keys),
                                    ints(dstd::Vector<std::int64_t>(ROWS, 1)));
        REQUIRE(run.step(batch, 1).has_value());
        CHECK(run.fold->agg_spill_runs("typed") == (capped ? 1 : 0));
        cap.reset();
        REQUIRE(run.finalize().has_value());
        dftu_dataframe* const frame = result_frame(run.named, "typed");
        REQUIRE(frame != nullptr);
        CHECK(dftu_dataframe_num_rows(frame) == ROWS);
    }
}

TEST_CASE("a type change copies the live state once") {
    const auto texts = [](dstd::Vector<dstd::StringView> v) {
        return dataframe::Series::strings(
            dstd::Span<const dstd::StringView>(v.data(), v.size()));
    };
    constexpr int BATCHES = 24;
    // The columns of a batch before the change, at the change and after it.
    dstd::Vector<Columns> kinds;
    std::int64_t groups = 3;
    std::size_t copies = 1;
    std::uint64_t budget = memory::NO_SPILL_BUDGET;
    bool texts_kept = false;
    SUBCASE("float keys from the change on") {
        kinds.push_back(typed_columns(ints({1, 2}), ints({1, 2})));
        kinds.push_back(typed_columns(floats({1, 2.5}), ints({1, 2})));
        kinds.push_back(typed_columns(floats({1, 2.5}), ints({1, 2})));
    }
    SUBCASE("float keys once") {
        kinds.push_back(typed_columns(ints({1, 2}), ints({1, 2})));
        kinds.push_back(typed_columns(floats({1, 2.5}), ints({1, 2})));
        kinds.push_back(typed_columns(ints({1, 2}), floats({1, 2})));
    }
    SUBCASE("text keys from the change on") {
        kinds.push_back(typed_columns(ints({1, 2}), ints({1, 2})));
        kinds.push_back(typed_columns(texts({"a"}), ints({1})));
        kinds.push_back(typed_columns(texts({"a"}), ints({1})));
    }
    SUBCASE("text values from the change on") {
        texts_kept = true;
        groups = 2;
        kinds.push_back(typed_columns(ints({1, 2}), ints({1, 2})));
        kinds.push_back(typed_columns(ints({1, 2}), texts({"a", "b"})));
        kinds.push_back(typed_columns(ints({1, 2}), texts({"a", "b"})));
    }
    SUBCASE("a state past its budget spills in place of a copy") {
        budget = 1;
        copies = 0;
        kinds.push_back(typed_columns(ints({1, 2}), ints({1, 2})));
        kinds.push_back(typed_columns(floats({1, 2.5}), ints({1, 2})));
        kinds.push_back(typed_columns(floats({1, 2.5}), ints({1, 2})));
    }
    Run run(budget);
    std::int64_t rows = 0;
    for (int i = 0; i < BATCHES; ++i) {
        const Columns& now = kinds[i < 3 ? 0 : i == 3 ? 1 : 2];
        rows += now[0].second.length();
        Batch batch = full_batch(dstd::fmt<"k{}">(i));
        batch.last = [&](const plugins::Host& host, const dftu_dataframe*) {
            const auto acc = texts_kept
                                 ? host.agg("changed", {"k"},
                                            {plugins::agg::count("n"),
                                             plugins::agg::last("v", "last_v")})
                                 : host.agg("changed", {"k"},
                                            {plugins::agg::count("n"),
                                             plugins::agg::sum("v", "sum_v")});
            return feed_columns(acc, now);
        };
        REQUIRE(run.step(batch, 1).has_value());
    }
    CHECK(run.fold->agg_state_copies("changed") == copies);
    REQUIRE(run.finalize().has_value());
    dftu_dataframe* const frame = result_frame(run.named, "changed");
    REQUIRE(frame != nullptr);
    CHECK(dftu_dataframe_num_rows(frame) == groups);
    dftu_series* const n = dftu_dataframe_column(frame, "n");
    double all = 0;
    for (std::int64_t r = 0; r < dftu_series_length(n); ++r)
        all += num_at(n, r);
    CHECK(all == static_cast<double>(rows));
    dftu_series_free(n);
}

TEST_CASE("numbers in a dictionary fold as the values they name") {
    Run run;
    Batch batch = full_batch("k1");
    // The first batch folds into a delta and the second into the live state.
    for (int i = 0; i < 2; ++i) {
        batch.typed = typed_columns(dictionary_ints({0, 1, 0}, {5, 7}),
                                    dictionary_ints({1, 1, 0}, {100, 30}));
        REQUIRE(run.step(batch, 1).has_value());
    }
    REQUIRE(run.finalize().has_value());
    dftu_dataframe* const frame = result_frame(run.named, "typed");
    REQUIRE(frame != nullptr);
    REQUIRE(dftu_dataframe_num_rows(frame) == 2);
    dftu_series* const k = dftu_dataframe_column(frame, "k");
    dftu_series* const sum = dftu_dataframe_column(frame, "sum_v");
    for (std::int64_t r = 0; r < 2; ++r)
        CHECK(num_at(sum, r) == (num_at(k, r) == 5 ? 260 : 60));
    dftu_series_free(k);
    dftu_series_free(sum);
}

TEST_CASE("values of a fixed width copy the live state only at a new width") {
    const dstd::Vector<dstd::String> narrow = {"aaaa", "bbbb"};
    const dstd::Vector<dstd::String> wide = {"aaaabbbb", "bbbbcccc"};
    Run run;
    for (int i = 0; i < 6; ++i) {
        const auto& values = i < 3 ? narrow : wide;
        Batch batch = full_batch(dstd::fmt<"k{}">(i));
        batch.last = [&](const plugins::Host& host, const dftu_dataframe*) {
            return feed_columns(
                host.agg("fixed", {"k"}, {plugins::agg::last("v", "last_v")}),
                typed_columns(
                    ints({1, 2}),
                    dataframe::test_types::make_fixed_size_binary(
                        dstd::Span<const dstd::String>(values.data(), 2),
                        static_cast<std::int32_t>(values[0].size()))));
        };
        REQUIRE(run.step(batch, 1).has_value());
        CHECK(run.fold->agg_state_copies("fixed") == (i < 3 ? 0 : 1));
    }
    REQUIRE(run.finalize().has_value());
}

TEST_CASE("a plugin reads its own publish of no bytes") {
    Run run;
    const std::uint64_t key = dstd::hash::fnv1a_hash(PORT);
    Batch batch;
    batch.raw = [&](dftu_ctx*, const dftu_plugin_host* host,
                    const dftu_dataframe*) {
        const auto* const ports = static_cast<const dftu_svc_ports*>(
            host->get_service(host->h, DFTU_SVC_PORTS));
        // What an earlier plugin of the batch sent.
        run.bus.publish(key, "old", 3);
        std::uint32_t size = 0;
        CHECK(ports->consume(host->h, key, &size) != nullptr);
        CHECK(size == 3);
        ports->publish(host->h, key, nullptr, 0);
        CHECK(ports->consume(host->h, key, &size) != nullptr);
        CHECK(size == 0);
        return DFTU_OK;
    };
    REQUIRE(run.step(batch, 1).has_value());
}

TEST_CASE("a batch handle works once") {
    Run run;
    Batch bad;
    dstd::StringView expected = "a store commit of the batch was refused";
    SUBCASE("two commits") {
        bad.raw = [](dftu_ctx* ctx, const dftu_plugin_host* host,
                     const dftu_dataframe*) {
            const dftu_svc_store* const store = store_service(host);
            dftu_store_batch_t* batch = raw_batch(ctx, host, "k1");
            CHECK(store->commit(ctx, host->h, batch) == DFTU_OK);
            CHECK(store->commit(ctx, host->h, batch) == DFTU_E_INVALID);
            return DFTU_OK;
        };
    }
    SUBCASE("one group that names it twice") {
        bad.raw = [](dftu_ctx* ctx, const dftu_plugin_host* host,
                     const dftu_dataframe*) {
            dftu_store_batch_t* const batch = raw_batch(ctx, host, "k1");
            dftu_store_batch_t* const twice[] = {batch, batch};
            CHECK(store_service(host)->commit_group(ctx, host->h, twice, 2) ==
                  DFTU_E_INVALID);
            return DFTU_OK;
        };
    }
    SUBCASE("a commit after a free") {
        bad.raw = [](dftu_ctx* ctx, const dftu_plugin_host* host,
                     const dftu_dataframe*) {
            const dftu_svc_store* const store = store_service(host);
            dftu_store_batch_t* const batch = raw_batch(ctx, host, "k1");
            store->batch_free(batch);
            CHECK(store->commit(ctx, host->h, batch) == DFTU_E_INVALID);
            return DFTU_OK;
        };
    }
    SUBCASE("a free after a commit") {
        bad.raw = [](dftu_ctx* ctx, const dftu_plugin_host* host,
                     const dftu_dataframe*) {
            const dftu_svc_store* const store = store_service(host);
            dftu_store_batch_t* const batch = raw_batch(ctx, host, "k1");
            CHECK(store->commit(ctx, host->h, batch) == DFTU_OK);
            store->batch_free(batch);
            return DFTU_OK;
        };
        expected = "a batch handle was freed twice or after its commit";
    }
    SUBCASE("a commit that names no host") {
        bad.raw = [](dftu_ctx* ctx, const dftu_plugin_host* host,
                     const dftu_dataframe*) {
            const dftu_svc_store* const store = store_service(host);
            dftu_store_batch_t* const batch = raw_batch(ctx, host, "k1");
            CHECK(store->commit(ctx, nullptr, batch) == DFTU_E_INVALID);
            return DFTU_OK;
        };
    }
    SUBCASE("a commit that names no host on another thread") {
        bad.raw = [](dftu_ctx* ctx, const dftu_plugin_host* host,
                     const dftu_dataframe*) {
            dftu_store_batch_t* const batch = raw_batch(ctx, host, "k1");
            dstd::Thread other([&] {
                test_plugin_common::Ctx own;
                CHECK(store_service(host)->commit(own.get(), nullptr, batch) ==
                      DFTU_E_INVALID);
            });
            other.join();
            return DFTU_OK;
        };
    }
    SUBCASE("a commit that names no host, then a free") {
        bad.raw = [](dftu_ctx* ctx, const dftu_plugin_host* host,
                     const dftu_dataframe*) {
            const dftu_svc_store* const store = store_service(host);
            dftu_store_batch_t* const batch = raw_batch(ctx, host, "k1");
            CHECK(store->commit(ctx, nullptr, batch) == DFTU_E_INVALID);
            store->batch_free(batch);
            return DFTU_OK;
        };
    }
    SUBCASE("a commit that names no batch") {
        bad.raw = [](dftu_ctx* ctx, const dftu_plugin_host* host,
                     const dftu_dataframe*) {
            CHECK(store_service(host)->commit_group(ctx, host->h, nullptr, 1) ==
                  DFTU_E_INVALID);
            return DFTU_OK;
        };
    }
    SUBCASE("a write after a commit") {
        bad.raw = [](dftu_ctx* ctx, const dftu_plugin_host* host,
                     const dftu_dataframe*) {
            const dftu_svc_store* const store = store_service(host);
            dftu_store_batch_t* const batch = raw_batch(ctx, host, "k1");
            CHECK(store->commit(ctx, host->h, batch) == DFTU_OK);
            CHECK(store->put(ctx, batch, raw_bytes("k1"), 2, raw_bytes("w"),
                             1) == DFTU_E_INVALID);
            return DFTU_OK;
        };
        expected = "a store write of the batch was refused";
    }
    const auto failed = run.step(bad, 1);
    REQUIRE_FALSE(failed.has_value());
    CHECK_MESSAGE(
        failed.error().message().find(expected) != dstd::StringView::npos,
        failed.error().message());
    REQUIRE(run.step(full_batch("k3"), 1).has_value());
    REQUIRE(run.finalize().has_value());
    CHECK(run.stored("k1") == "-");
    CHECK(run.stored("k3") == "v");
}

TEST_CASE("two threads that commit one handle take it once") {
    constexpr int THREADS = 4;
    Run run;
    for (int i = 0; i < 50; ++i) {
        std::atomic<int> taken{0};
        Batch bad;
        bad.raw = [&](dftu_ctx* ctx, const dftu_plugin_host* host,
                      const dftu_dataframe*) {
            dftu_store_batch_t* const batch = raw_batch(ctx, host, "k1");
            std::atomic<int> ready{0};
            dstd::Vector<dstd::Thread> threads;
            for (int t = 0; t < THREADS; ++t)
                threads.emplace_back([&] {
                    test_plugin_common::Ctx own;
                    ready.fetch_add(1);
                    while (ready.load() != THREADS) {
                    }
                    if (store_service(host)->commit(own.get(), host->h,
                                                    batch) == DFTU_OK)
                        taken.fetch_add(1);
                });
            for (dstd::Thread& thread : threads) thread.join();
            return DFTU_OK;
        };
        CHECK_FALSE(run.step(bad, 1).has_value());
        CHECK(taken.load() == 1);
    }
    REQUIRE(run.step(full_batch("k3"), 1).has_value());
    REQUIRE(run.finalize().has_value());
    CHECK(run.stored("k1") == "-");
}

TEST_CASE("threads of a batch that reach the store first share one") {
    constexpr int THREADS = 4;
    for (int i = 0; i < 20; ++i) {
        Run run;
        Batch batch;
        std::atomic<int> committed{0};
        batch.raw = [&](dftu_ctx*, const dftu_plugin_host* host,
                        const dftu_dataframe*) {
            std::atomic<int> ready{0};
            dstd::Vector<dstd::Thread> threads;
            for (int t = 0; t < THREADS; ++t)
                threads.emplace_back([&, t] {
                    test_plugin_common::Ctx own;
                    const plugins::Host mine =
                        plugins::detail::host_from_raw(host, own.get());
                    ready.fetch_add(1);
                    while (ready.load() != THREADS) {
                    }
                    if (commit_both(mine, full_batch(dstd::fmt<"k{}">(t)))
                            .has_value())
                        committed.fetch_add(1);
                });
            for (dstd::Thread& thread : threads) thread.join();
            return DFTU_OK;
        };
        REQUIRE(run.step(batch, 1).has_value());
        CHECK(committed.load() == THREADS);
        REQUIRE(run.finalize().has_value());
        for (int t = 0; t < THREADS; ++t)
            CHECK(run.stored(dstd::fmt<"k{}">(t)) == "v");
    }
}

TEST_CASE("a plugin reads its own publish before the batch commits") {
    Run run;
    Batch batch = full_batch("k1");
    batch.last = [&](const plugins::Host& host, const dftu_dataframe*) {
        const auto own = host.consume_port<Note>(PORT);
        REQUIRE(own.recv().has_value());
        CHECK(dstd::StringView(own.recv()->text) == "k1");
        // No other plugin of the batch reads it yet.
        CHECK(on_bus(run.bus) == "-");
        host.publish_port<Note>(PORT).send(Note("later"));
        CHECK(dstd::StringView(own.recv()->text) == "later");
        return DFTU_OK;
    };
    REQUIRE(run.step(batch, 1).has_value());
    CHECK(on_bus(run.bus) == "later");
}

TEST_CASE("a rewritten batch reaches the later plugins only with its commit") {
    Run run;
    run.plugin.on_batch = nullptr;
    run.plugin.transform =
        [](dftu_ctx* ctx, void* slice, const dftu_dataframe* df,
           const dftu_plugin_host* host, dftu_dataframe** out) -> dftu_status {
        const dftu_status st = run_batch(ctx, slice, df, host);
        if (st >= 0) {
            dataframe::DataFrame frame;
            frame.names.emplace_back("one");
            frame.columns.push_back(ints({1}));
            *out = dataframe::dataframe_handle_wrap(std::move(frame));
        }
        return st;
    };
    Batch bad = full_batch("k1");
    bad.scope = dstd::String(PINNED);
    REQUIRE_FALSE(run.step(bad, 1).has_value());
    CHECK_FALSE(run.bus.frame.has_value());
    REQUIRE(run.step(full_batch("k2"), 1).has_value());
    CHECK(run.bus.frame.has_value());
}

namespace {

/// A state that counts rows.
dftu_state_desc row_counter() {
    dftu_state_desc desc{};
    desc.struct_size = sizeof(desc);
    desc.name = "rows";
    desc.init = [](dftu_ctx*, void*, void** out) -> dftu_status {
        *out = new std::int64_t{0};
        return DFTU_OK;
    };
    desc.update = [](dftu_ctx*, void* state,
                     const dftu_dataframe* df) -> dftu_status {
        *static_cast<std::int64_t*>(state) += dftu_dataframe_num_rows(df);
        if (t_batch->in_state) t_batch->in_state();
        return DFTU_OK;
    };
    desc.merge = [](dftu_ctx*, void* to, void* from) -> dftu_status {
        *static_cast<std::int64_t*>(to) += *static_cast<std::int64_t*>(from);
        return DFTU_OK;
    };
    desc.finalize = [](dftu_ctx*, void* state,
                       dftu_result_value* out) -> dftu_status {
        out->kind = DFTU_RESULT_KIND_BYTES;
        out->u.bytes.data = state;
        out->u.bytes.len = sizeof(std::int64_t);
        return DFTU_OK;
    };
    desc.destroy = [](void* state) {
        delete static_cast<std::int64_t*>(state);
    };
    return desc;
}

/// What the state gave; -1 for no result.
std::int64_t counted_rows(Run& run) {
    const auto rows = run.named.results().find("rows");
    if (rows == run.named.results().end()) return -1;
    const auto& bytes = std::get<dstd::Vector<std::byte>>(rows->second);
    std::int64_t count = 0;
    REQUIRE(bytes.size() == sizeof(count));
    std::memcpy(&count, bytes.data(), sizeof(count));
    return count;
}

bool names_refused_state(const dstd::Error& error) {
    const dstd::StringView text = error.message();
    return text.find("plugin 'toy' state 'rows' refused") !=
               dstd::StringView::npos &&
           text.find("the commit failed") != dstd::StringView::npos;
}

}  // namespace

TEST_CASE("a float sum that can need two parts folds before the commit") {
    constexpr std::size_t ROWS = std::size_t{1} << 22;
    const plugins::host::StateRegistry registry{
        plugins::host::RegisteredState{"rows", row_counter(), nullptr}};
    Run run(memory::NO_SPILL_BUDGET, &registry);
    Batch batch = full_batch("k1");
    batch.typed = typed_columns(ints({1}), floats({1}));
    REQUIRE(run.step(batch, 10).has_value());
    batch = full_batch("k2");
    batch.typed = typed_columns(ints(dstd::Vector<std::int64_t>(ROWS, 1)),
                                floats(dstd::Vector<double>(ROWS, 1e305)));
    dstd::Optional<ScopedCap> cap;
    batch.in_state = [&] { cap.emplace(ROWS * sizeof(double) / 2); };
    const auto stepped = run.step(batch, 100);
    cap.reset();
    REQUIRE(stepped.has_value());
    REQUIRE(run.finalize().has_value());
    CHECK(run.totals() == Totals{4, 330});
    CHECK(run.stored("k2") == "v");
}

TEST_CASE("a registered state that met a failed batch gives no result") {
    const plugins::host::StateRegistry registry{
        plugins::host::RegisteredState{"rows", row_counter(), nullptr}};
    Run run(memory::NO_SPILL_BUDGET, &registry);
    REQUIRE(run.step(full_batch("k1"), 1).has_value());
    Batch bad = full_batch("k2");
    std::int64_t want = 2;
    SUBCASE("the batch fails before the state updates") {
        SUBCASE("the callback fails") {
            bad.last = [](const plugins::Host&, const dftu_dataframe*) {
                return DFTU_E_INVALID;
            };
        }
        SUBCASE("the callback ignores a fold that the host refuses") {
            bad.last = [](const plugins::Host& host, const dftu_dataframe* df) {
                const auto acc = host.agg(
                    "texts", {"name"}, {plugins::agg::sum("cat", "sum_cat")});
                CHECK(plugin_test::feed_agg(acc, df) < 0);
                return DFTU_OK;
            };
        }
        SUBCASE("the live aggregate refuses the types of the batch") {
            Batch wide = full_batch("k1");
            constexpr std::int64_t WIDE = std::int64_t{1} << 53;
            wide.typed = typed_columns(ints({WIDE, WIDE + 1}), ints({1, 2}));
            REQUIRE(run.step(wide, 1).has_value());
            want = 4;
            bad.typed = typed_columns(floats({0.5}), ints({1}));
        }
        REQUIRE_FALSE(run.step(bad, 1).has_value());
        REQUIRE(run.finalize().has_value());
        CHECK(counted_rows(run) == want);
    }
    SUBCASE("the store refuses, after the state updated") {
        bad.scope = dstd::String(PINNED);
        REQUIRE_FALSE(run.step(bad, 1).has_value());
        const auto finalized = run.finalize();
        REQUIRE_FALSE(finalized.has_value());
        CHECK_MESSAGE(names_refused_state(finalized.error()),
                      finalized.error().message());
        CHECK(counted_rows(run) == -1);
    }
    SUBCASE("the store refuses the batch of a slice") {
        bad.scope = dstd::String(PINNED);
        const auto slice = run.fold->slice();
        auto& worker = static_cast<plugins::host::PluginFold&>(*slice);
        REQUIRE(Run::step_fold(worker, run.intern, run.dir.path(),
                               full_batch("k3"), 1)
                    .has_value());
        REQUIRE_FALSE(Run::step_fold(worker, run.intern, run.dir.path(), bad, 1)
                          .has_value());
        CHECK_FALSE(run.fold->merge(worker).has_value());
        const auto finalized = run.finalize();
        REQUIRE_FALSE(finalized.has_value());
        CHECK_MESSAGE(names_refused_state(finalized.error()),
                      finalized.error().message());
        CHECK(counted_rows(run) == -1);
    }
}

TEST_CASE("batches of two threads fail apart from each other") {
    Run run;
    constexpr int BATCHES = 60;
    dstd::Vector<dstd::UniquePtr<trace::views::detail::Fold>> slices;
    dstd::Vector<dstd::Thread> threads;
    std::atomic<int> wrong{0};
    for (int t = 0; t < 2; ++t) {
        slices.push_back(run.fold->slice());
        auto* const slice =
            static_cast<plugins::host::PluginFold*>(slices.back().get());
        threads.emplace_back([&, slice, t] {
            for (int i = 0; i < BATCHES; ++i) {
                Batch batch = full_batch(dstd::fmt<"t{}.{}">(t, i));
                const bool fails = (i + t) % 3 == 0;
                if (fails && i % 2 == 0) batch.scope = dstd::String(PINNED);
                if (fails && i % 2 != 0)
                    batch.last = [](const plugins::Host&,
                                    const dftu_dataframe*) {
                        return DFTU_E_INVALID;
                    };
                if (Run::step_fold(*slice, run.intern, run.dir.path(), batch, 1)
                        .has_value() == fails)
                    wrong.fetch_add(1);
            }
        });
    }
    for (dstd::Thread& thread : threads) thread.join();
    CHECK(wrong.load() == 0);
    for (auto& slice : slices) REQUIRE(run.fold->merge(*slice).has_value());
    REQUIRE(run.finalize().has_value());
    double good = 0;
    for (int t = 0; t < 2; ++t) {
        for (int i = 0; i < BATCHES; ++i) {
            const bool fails = (i + t) % 3 == 0;
            good += fails ? 0 : 1;
            const dstd::String key = dstd::fmt<"t{}.{}">(t, i);
            CHECK(run.stored(key) == (fails ? "-" : "v"));
            CHECK(run.stored(key, PINNED) == "-");
        }
    }
    CHECK(run.totals() == Totals{good * 2, good * 3});
}
