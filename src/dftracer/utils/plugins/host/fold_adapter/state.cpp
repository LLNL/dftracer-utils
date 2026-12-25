// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/common/spill_dir.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/plugins/abi_context.h>
#include <dftracer/utils/plugins/host/fold_adapter.h>
#include <dftracer/utils/plugins/host/fold_adapter/state.h>
#include <dftracer/utils/plugins/host/host_status.h>
#include <unistd.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <utility>

// Tier-2 mergeable state: a plugin registers a dftu_state_desc from its
// factory and the host drives it exactly as it drives a dftu_agg accumulator -
// one instance per worker slice, folded batch by batch, merged at the fan-in,
// spilled past the scan's memory budget, finalized once. Nothing here is a
// second execution path: PluginFold::step/merge/finalize call in.
namespace dftracer::utils::plugins::host {

dstd::Result<dstd::PathView> SpillDir::path() {
    if (!dir_) {
        auto made =
            dftracer::utils::common::ScopedSpillSubdir::create("dftu_state");
        if (!made) return made.error();
        dir_.emplace(std::move(*made));
    }
    return dir_->path().view();
}

void SpillDir::charge(std::uint64_t bytes) noexcept {
    if (dir_) dir_->charge().add(bytes);
}

dstd::Result<void> StateAccum::write_run(dstd::StringView blob) {
    if (!dir_) dir_ = dstd::make_shared<SpillDir>();
    const auto dir = dir_->path();
    if (!dir) return dir.error();
    dstd::Path path = *dir / dstd::fmt<"run_{}.bin">(runs_.size());
    const auto wrote = dstd::fs::write_file(path, blob);
    if (!wrote)
        return common::spill_error("write a file in", *dir, wrote.error());
    dir_->charge(blob.size());
    runs_.push_back({std::move(path), blob.size()});
    return {};
}

dstd::Error StateAccum::error_of(const plugins::AbiContext& ctx,
                                 dftu_status status,
                                 dstd::StringView callback) const {
    return callback_error(plugin_,
                          dstd::fmt<"state '{}' {}">(reg_->name, callback),
                          status, ctx.message());
}

dstd::Error StateAccum::run_error(const dstd::Error& cause) const {
    return dstd::Error::from_format<"plugin '{}' state '{}': {}">(
        cause.condition(), plugin_, reg_->name, cause.message());
}

StateAccum::StateAccum(const RegisteredState& reg, std::uint64_t budget,
                       dstd::StringView plugin)
    : reg_(&reg),
      plugin_(plugin),
      budget_(dftracer::utils::memory::resolve_spill_budget(budget)) {
    if (auto started = init_state(); !started) error_ = started.error();
}

StateAccum::~StateAccum() {
    if (state_) reg_->desc.destroy(state_);
}

dstd::Result<void> StateAccum::init_state() {
    plugins::AbiContext ctx;
    void* fresh = nullptr;
    const dftu_status status = reg_->desc.init(ctx.get(), reg_->self, &fresh);
    if (status < 0) return error_of(ctx, status, "init");
    if (fresh == nullptr) {
        return common::make_error<
            "plugin '{}' state '{}' init: it returned "
            "no state">(common::ErrorCode::InvalidArgument, plugin_,
                        reg_->name);
    }
    state_ = fresh;
    return {};
}

dstd::Result<void> StateAccum::update(const ::dftu_dataframe* df) {
    if (error_) return *error_;
    if (!state_ || !df) return {};
    plugins::AbiContext ctx;
    const dftu_status status = reg_->desc.update(ctx.get(), state_, df);
    if (status < 0) return error_of(ctx, status, "update");
    return maybe_spill();
}

dstd::Result<void> StateAccum::maybe_spill() {
    if (!state_ || budget_ == dftracer::utils::memory::NO_SPILL_BUDGET)
        return {};
    // Without a size hook the host has no measure of the state at all, so it
    // cannot claim the state is over budget, let alone bound it.
    if (!reg_->desc.bytes) return {};
    if (reg_->desc.bytes(state_) <= budget_) return {};

    if (!reg_->desc.serialize) {
        if (!spill_refused_) {
            spill_refused_ = true;
            DFTRACER_UTILS_LOG_ERROR(
                "Plugin state '{}' ran past the {} byte memory budget but "
                "declares no serialize/deserialize pair, so the host cannot "
                "spill it; it stays in memory and the budget is not honoured",
                reg_->name, static_cast<unsigned long long>(budget_));
        }
        return {};
    }

    ::dftu_bytes out{};
    plugins::AbiContext ctx;
    const dftu_status status = reg_->desc.serialize(ctx.get(), state_, &out);
    if (status < 0 || !out.data) {
        if (out.free_fn) out.free_fn(const_cast<void*>(out.data), out.ud);
        if (status < 0) return error_of(ctx, status, "serialize");
        return common::make_error<
            "plugin '{}' state '{}' serialize: it gave "
            "no bytes">(common::ErrorCode::InvalidArgument, plugin_,
                        reg_->name);
    }

    const auto written = write_run({static_cast<const char*>(out.data),
                                    static_cast<std::size_t>(out.len)});
    if (out.free_fn) out.free_fn(const_cast<void*>(out.data), out.ud);
    if (!written) return run_error(written.error());

    DFTRACER_UTILS_LOG_DEBUG(
        "Plugin state '{}' spilled run {} past the {} byte budget", reg_->name,
        runs_.size() - 1, static_cast<unsigned long long>(budget_));
    reg_->desc.destroy(state_);
    state_ = nullptr;
    return init_state();
}

void StateAccum::fail(const dstd::Error& cause) {
    if (error_) return;
    error_ = dstd::Error::from_format<
        "plugin '{}' state '{}' refused after a failed batch: {}">(
        cause.condition(), plugin_, reg_->name, cause.message());
}

dstd::Result<void> StateAccum::merge(StateAccum& other) {
    if (!error_) error_ = other.error_;
    if (error_) return *error_;
    if (!state_ || !other.state_) return {};
    plugins::AbiContext ctx;
    const dftu_status status =
        reg_->desc.merge(ctx.get(), state_, other.state_);
    if (status < 0) return error_of(ctx, status, "merge");
    spill_refused_ = spill_refused_ || other.spill_refused_;
    adopt_runs(other);
    return maybe_spill();
}

void StateAccum::adopt_runs(StateAccum& other) {
    if (other.runs_.empty()) return;
    // The worker's spilled runs are part of its state, so the master takes
    // them over along with the in-memory half; the worker's temp directory has
    // to outlive the worker, hence the shared handle.
    if (other.dir_) adopted_dirs_.push_back(other.dir_);
    for (common::RunFile& r : other.runs_) runs_.push_back(std::move(r));
    other.runs_.clear();
}

dstd::Result<void> StateAccum::drain_runs() {
    if (!state_ || runs_.empty() || !reg_->desc.deserialize) return {};
    for (const common::RunFile& run : runs_) {
        const auto read = dstd::fs::read_file(run.path.view());
        if (!read)
            return run_error(common::spill_error("read a file in",
                                                 run.path.view().parent(),
                                                 read.error())
                                 .error());
        const dstd::String& buf = *read;
        const auto whole =
            common::check_spill_size(run.path, run.bytes, buf.size());
        if (!whole) return run_error(whole.error());
        ::dftu_bytes in{buf.data(), static_cast<std::uint64_t>(buf.size()),
                        nullptr, nullptr};
        plugins::AbiContext ctx;
        void* run_state = nullptr;
        const dftu_status loaded =
            reg_->desc.deserialize(ctx.get(), reg_->self, in, &run_state);
        if (loaded < 0) return error_of(ctx, loaded, "deserialize");
        if (run_state == nullptr) {
            return common::make_error<
                "plugin '{}' state '{}' deserialize: it gave no state">(
                common::ErrorCode::InvalidArgument, plugin_, reg_->name);
        }
        const dftu_status merged =
            reg_->desc.merge(ctx.get(), state_, run_state);
        reg_->desc.destroy(run_state);
        if (merged < 0) return error_of(ctx, merged, "merge of a spill run");
    }
    runs_.clear();
    return {};
}

dstd::Result<bool> StateAccum::finalize(::dftu_result_value* out) {
    if (error_) return *error_;
    if (!state_ || !out) return false;
    if (auto drained = drain_runs(); !drained) return drained.error();
    plugins::AbiContext ctx;
    const dftu_status status = reg_->desc.finalize(ctx.get(), state_, out);
    if (status < 0) return error_of(ctx, status, "finalize");
    return true;
}

dstd::Result<void> PluginFold::states_update(const ::dftu_dataframe* df) {
    for (dstd::UniquePtr<StateAccum>& s : state_accums_) {
        auto updated = s->update(df);
        if (!updated) return updated.error();
    }
    return {};
}

void PluginFold::states_fail(const dstd::Error& error) {
    for (dstd::UniquePtr<StateAccum>& s : state_accums_) s->fail(error);
}

dstd::Result<void> PluginFold::states_merge(PluginFold& other) {
    const std::size_t n =
        std::min(state_accums_.size(), other.state_accums_.size());
    // Past an error too, so each refused state refuses its target.
    dstd::Result<void> all;
    for (std::size_t i = 0; i < n; ++i) {
        auto merged = state_accums_[i]->merge(*other.state_accums_[i]);
        if (!merged && all) all = std::move(merged);
    }
    return all;
}

dstd::Result<void> PluginFold::states_finalize() {
    for (dstd::UniquePtr<StateAccum>& s : state_accums_) {
        ::dftu_result_value v{};
        auto produced = s->finalize(&v);
        if (!produced.has_value()) return produced.error();
        if (!*produced) continue;
        auto emitted = emit_result(s->name(), &v);
        if (!emitted) return emitted.error();
    }
    return {};
}

std::size_t PluginFold::state_spill_runs(dstd::StringView name) const {
    for (const dstd::UniquePtr<StateAccum>& s : state_accums_)
        if (s->name() == name) return s->runs();
    return 0;
}

bool PluginFold::state_spill_refused(dstd::StringView name) const {
    for (const dstd::UniquePtr<StateAccum>& s : state_accums_)
        if (s->name() == name) return s->spill_refused();
    return false;
}

}  // namespace dftracer::utils::plugins::host
