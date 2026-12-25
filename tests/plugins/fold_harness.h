// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_PLUGINS_FOLD_HARNESS_H
#define DFTRACER_UTILS_TESTS_PLUGINS_FOLD_HARNESS_H
// Drives a plugin through host folds by hand and reads the accumulator results.

#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/plugins/host/fold_adapter.h>
#include <dftracer/utils/plugins/plugin.h>
#include <dftracer/utils/plugins/result_registry.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/schema.h>
#include <dftracer/utils/trace/views/fold.h>
#include <dftracer/utils/trace/views/fold_event.h>
#include <dftracer/utils/trace/views/view_scan.h>
#include <doctest/doctest.h>
#include <plugins/slice_callbacks.h>
#include <plugins/test_abi_ctx.h>
#include <task_result.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <variant>

namespace dftracer::utils::plugin_test {

using OnBatch = decltype(dftu_plugin::on_batch);
using OnFinalize = decltype(dftu_plugin::on_finalize);

inline trace::views::detail::FoldEvent make_event(
    dstd::StringIntern& intern, dstd::StringView cat, dstd::StringView name,
    std::uint64_t pid, std::uint64_t tid, std::uint64_t ts, std::uint64_t dur) {
    trace::views::detail::FoldEvent fe;
    fe.cat_id = intern.get_or_insert(cat);
    fe.name_id = intern.get_or_insert(name);
    fe.phase = trace::RecordPhase::Complete;
    fe.pid = pid;
    fe.tid = tid;
    fe.ts = ts;
    fe.dur = dur;
    fe.has_dur = true;
    return fe;
}

// Builds one accumulator of the raw `specs` grouped by `key` and folds `df`
// into it; without the aggregation service it does nothing.
inline dftu_status accumulate_raw(dftu_ctx* ctx, const dftu_plugin_host* host,
                                  dstd::CStringView name, dstd::CStringView key,
                                  dstd::Span<const dftu_agg_col> specs,
                                  const dftu_dataframe* df) {
    const auto* ext = static_cast<const dftu_svc_agg*>(
        host->get_service(host->h, DFTU_SVC_AGG));
    if (!ext) return DFTU_OK;
    const char* keys[] = {key.c_str()};
    dftu_agg* a = nullptr;
    const dftu_status st =
        ext->agg_new(ctx, host->h, name.c_str(), keys, 1, specs.data(),
                     static_cast<std::uint32_t>(specs.size()), &a);
    if (st < 0) return st;
    return ext->agg_accumulate(ctx, host->h, a, df);
}

// Folds `df` into the accumulator `acc` and gives the callback's status.
inline dftu_status feed_agg(const dstd::Result<plugins::Agg>& acc,
                            const dftu_dataframe* df) {
    if (!acc.has_value()) return plugins::status_of(acc.error());
    return test_plugin_common::as_status(
        acc->accumulate(dataframe::FrameView{df}));
}

// A plugin record whose slices hold no state (the accumulators live in the
// host's fold), so one non-null sentinel is every slice.
inline dftu_plugin stateless_plugin(OnBatch on_batch,
                                    OnFinalize on_finalize = no_finalize) {
    dftu_plugin p{};
    p.struct_size = sizeof(p);
    p.plan_duql = [](void*) -> const char* { return nullptr; };
    p.make_slice = [](dftu_ctx*, void*, void** out) -> dftu_status {
        static int sentinel;
        *out = &sentinel;
        return DFTU_OK;
    };
    p.merge = [](dftu_ctx*, void*, void*) -> dftu_status { return DFTU_OK; };
    p.on_finalize = on_finalize;
    p.destroy_slice = [](void*) {};
    p.destroy = [](void*) {};
    p.on_batch = on_batch;
    return p;
}

// Steps one slice fold per entry of `slices`, `batch` events at a time (0 = all
// at once), and merges each into `master`.
inline void run_slices(
    plugins::host::PluginFold& master,
    dstd::Span<const dstd::Vector<trace::views::detail::FoldEvent>> slices,
    std::size_t batch = 0) {
    for (const auto& evs : slices) {
        auto slice = master.slice();
        auto* pf = static_cast<plugins::host::PluginFold*>(slice.get());
        trace::views::detail::ScanUnit unit{};
        std::size_t at = 0;
        do {
            const std::size_t n =
                batch ? std::min<std::size_t>(batch, evs.size() - at)
                      : evs.size();
            dftu_utils_test::ok(pf->step(trace::views::detail::FoldBatch{
                dstd::Span<const trace::views::detail::FoldEvent>(
                    evs.data() + at, n),
                unit,
                {}}));
            at += n;
        } while (at < evs.size());
        dftu_utils_test::ok(master.merge(*pf));
    }
}

inline dstd::Result<bool> try_finalize(plugins::host::PluginFold& f) {
    Runtime rt(1);
    dstd::Result<bool> out = false;
    dftu_utils_test::ok(
        rt.submit(coro::with_scope([&](coro::Scope&) -> coro::CoroTask<void> {
                      const trace::views::detail::CoverageSet covered{};
                      auto finalized = co_await f.finalize(covered);
                      out = std::move(finalized);
                  }),
                  "fin")
            .wait());
    rt.shutdown();
    return out;
}

inline void finalize_now(plugins::host::PluginFold& f) {
    CHECK(try_finalize(f).has_value());
}

// The finalized frame a plugin's accumulator was emitted under, or null.
inline dftu_dataframe* result_frame(plugins::NamedResultRegistry& named,
                                    dstd::StringView name) {
    auto it = named.results().find(name);
    if (it == named.results().end()) return nullptr;
    if (!std::holds_alternative<plugins::OwnedDataFrame>(it->second))
        return nullptr;
    return std::get<plugins::OwnedDataFrame>(it->second).get();
}

// A plugin and its fold bound to `bus`, torn down fold first.
struct PortHolder {
    dftu_plugin* plugin;
    dstd::UniquePtr<plugins::host::PluginFold> fold;
    PortHolder(dftu_plugin* p, dstd::StringIntern& intern,
               trace::views::detail::FoldPortBus* bus)
        : plugin(p),
          fold(dstd::make_unique<plugins::host::PluginFold>(p, intern)) {
        fold->bind_port_bus(bus);
    }
    ~PortHolder() {
        fold.reset();
        if (plugin && plugin->destroy) plugin->destroy(plugin->self);
    }
};

// result_frame, failing the test case unless the result is a frame.
inline dftu_dataframe* require_frame(plugins::NamedResultRegistry& named,
                                     dstd::StringView name) {
    INFO("result " << name);
    auto it = named.results().find(name);
    REQUIRE(it != named.results().end());
    REQUIRE(std::holds_alternative<plugins::OwnedDataFrame>(it->second));
    dftu_dataframe* out = std::get<plugins::OwnedDataFrame>(it->second).get();
    REQUIRE(out != nullptr);
    return out;
}

// One flat numeric cell as a double (Int64/UInt64/Float64 result columns).
inline double num_at(const dftu_series* col, std::int64_t r) {
    dftu_series* flat = dftu_series_materialize(col);
    const void* d = dftu_series_data(flat);
    double out = 0.0;
    switch (dftu_series_type(flat)) {
        case DFTU_TYPE_INT64:
            out = static_cast<double>(static_cast<const std::int64_t*>(d)[r]);
            break;
        case DFTU_TYPE_UINT64:
            out = static_cast<double>(static_cast<const std::uint64_t*>(d)[r]);
            break;
        case DFTU_TYPE_FLOAT64:
            out = static_cast<const double*>(d)[r];
            break;
        default:
            break;
    }
    dftu_series_free(flat);
    return out;
}

inline dstd::String str_at(const dftu_series* col, std::int64_t r) {
    dftu_series* flat = dftu_series_materialize(col);
    const std::int32_t* off = dftu_series_offsets(flat);
    const char* data = static_cast<const char*>(dftu_series_data(flat));
    dstd::String out(data + off[r],
                     static_cast<std::size_t>(off[r + 1] - off[r]));
    dftu_series_free(flat);
    return out;
}

// The elements of row `r` of a list<string> column: the list offsets index the
// flattened child column.
inline dstd::Vector<dstd::String> list_at(const dftu_series* col,
                                          std::int64_t r) {
    dstd::Vector<dstd::String> out;
    const std::int32_t* lo = dftu_series_offsets(col);
    dftu_series* vals = dftu_series_child(col, 0);
    if (!lo || !vals) {
        if (vals) dftu_series_free(vals);
        return out;
    }
    dftu_series* flat = dftu_series_materialize(vals);
    const std::int32_t* off = dftu_series_offsets(flat);
    const char* data = static_cast<const char*>(dftu_series_data(flat));
    for (std::int32_t i = lo[r]; i < lo[r + 1]; ++i)
        out.emplace_back(data + off[i],
                         static_cast<std::size_t>(off[i + 1] - off[i]));
    dftu_series_free(flat);
    dftu_series_free(vals);
    return out;
}

}  // namespace dftracer::utils::plugin_test

#endif  // DFTRACER_UTILS_TESTS_PLUGINS_FOLD_HARNESS_H
