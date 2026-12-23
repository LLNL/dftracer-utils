// SPDX-License-Identifier: MIT
#include <dftracer/utils/coro/named.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/store/transaction.h>
#include <dftracer/utils/trace/index/index.h>
#include <dftracer/utils/trace/index/index_internal.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/agg_store.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/index/tables.h>

#include <algorithm>
#include <utility>

namespace dftracer::utils::trace::index {

namespace {

using dftracer::utils::store::ScopeKey;
using dftracer::utils::store::internal::ScopeCopy;
using dftracer::utils::store::internal::ScopeRow;

/// Another process may change `into` between the look and the publish or the
/// move, and each such change costs one more round.
constexpr int ADOPT_ROUNDS = 4;

/// A file whose chunks the shard numbers anew, and the namespaces the shard
/// holds for it.
struct ReplacedFile {
    ScopeKey scope;
    dstd::Vector<dstd::String> written;
};

using ReplacedFiles = dstd::Vector<ReplacedFile>;

/// The copies of a replaced file that the shard lacks describe chunks that are
/// gone, so they go in the record that replaces the file.
dstd::Expected<void, dstd::Error> pick_stale(
    void* context, dftracer::utils::store::Store& into,
    const dftracer::utils::store::Snapshot& fenced, FencedDrops& drops) {
    for (const ReplacedFile& file : *static_cast<ReplacedFiles*>(context)) {
        auto held = held_copies(into, fenced, file.scope);
        if (!held) return dstd::Unexpected<dstd::Error>(held.error());
        for (const dftracer::utils::store::Namespace& ns : *held) {
            if (std::find(file.written.begin(), file.written.end(),
                          ns.spec.name) == file.written.end())
                drops.add(ns, file.scope);
        }
    }
    return {};
}

/// Writes every scope of `from` that `into` holds with other content into
/// `into`, in one record, and adds them to `settled`, which the move takes.
/// Only reads `from`.
coro::CoroTask<dstd::Expected<void, dstd::Error>> copy_clashes(
    const Index& from, const Index& into, dstd::Vector<ScopeCopy>& settled) {
    using Failure = dstd::Unexpected<dstd::Error>;
    auto shard = IndexAccess::find_store(from);
    if (!shard) co_return Failure(shard.error());
    // Another call adopted the shard.
    if (!*shard) co_return dstd::Expected<void, dstd::Error>{};
    auto root = IndexAccess::open_store(into);
    if (!root) co_return Failure(root.error());
    if (auto fresh = root->refresh(); !fresh) co_return fresh;
    if (auto fresh = (*shard)->refresh(); !fresh) co_return fresh;
    auto taken = (*shard)->snapshot();
    if (!taken) co_return Failure(taken.error());
    auto seen = root->snapshot();
    if (!seen) co_return Failure(seen.error());
    auto clashes = dftracer::utils::store::internal::clashing_scopes(
        *taken, *seen, settled);
    if (!clashes) co_return Failure(clashes.error());

    const dstd::String members = ext_spec(store::IndexExtension::Members).name;
    // Each replaced file and its place in `files`.
    dstd::Map<ScopeKey, std::size_t> replaced;
    for (const ScopeCopy& clash : *clashes)
        if (clash.spec.name == members)
            replaced.emplace(clash.scope, replaced.size());
    dstd::Vector<ScopeCopy> copies;
    ReplacedFiles files;
    files.resize(replaced.size());
    for (const auto& [scope, at] : replaced) {
        auto held = held_copies(*root, *taken, scope);
        if (!held) co_return Failure(held.error());
        ReplacedFile& file = files[at];
        file.scope = scope;
        for (const dftracer::utils::store::Namespace& ns : *held) {
            copies.push_back({ns.spec, scope, false});
            file.written.push_back(ns.spec.name);
        }
    }
    for (ScopeCopy& clash : *clashes) {
        const bool indexed =
            dftracer::utils::store::internal::owns_stamp(clash.spec);
        const auto file = indexed ? replaced.find(clash.scope) : replaced.end();
        if (file != replaced.end()) {
            // held_copies() leaves out what the shard dropped.
            auto& written = files[file->second].written;
            if (std::find(written.begin(), written.end(), clash.spec.name) !=
                written.end())
                continue;
            written.push_back(clash.spec.name);
        }
        // An extension stands for its whole file, as a build of it does.
        clash.keeps_keys = clash.keeps_keys && !indexed;
        copies.push_back(std::move(clash));
    }
    if (copies.empty()) co_return dstd::Expected<void, dstd::Error>{};

    // Bounds of another aggregation config are replaced, else both are kept.
    using schemas::dft::agg::tier::TIME_BOUNDS_NAME;
    auto joined = schemas::dft::agg::tier::joined_time_bounds(
        IndexAccess::make_snapshot(*taken), IndexAccess::make_snapshot(*seen));
    if (!joined) co_return Failure(joined.error());
    dstd::Vector<ScopeRow> bounds;
    if (*joined) {
        bounds.push_back({agg_meta_key(TIME_BOUNDS_NAME), std::move(**joined)});
        const dstd::String name = agg_meta_spec(TIME_BOUNDS_NAME).name;
        for (ScopeCopy& copy : copies)
            if (copy.spec.name == name) copy.rows = &bounds;
    }

    DropRun stale;
    stale.store = &*root;
    stale.pick = &pick_stale;
    stale.context = &files;
    auto copied = co_await dftracer::utils::store::internal::copy_scopes(
        *root, *taken, *seen,
        dstd::Span<const ScopeCopy>(copies.data(), copies.size()),
        &resolve_picked, &stale);
    if (!copied) co_return copied;
    for (ScopeCopy& copy : copies) {
        copy.rows = nullptr;
        settled.push_back(std::move(copy));
    }
    co_return dstd::Expected<void, dstd::Error>{};
}

/// copy_clashes() of two roots. Neither store closes: the shard has no writer
/// here, and another build may have staged rows in the writer of `into`.
coro::CoroTask<dstd::Expected<void, dstd::Error>> settle_clashes(
    dstd::Path from, dstd::Path into, dstd::Vector<ScopeCopy>& settled) {
    auto shard = Index::open(from);
    if (!shard) co_return dstd::Unexpected<dstd::Error>(shard.error());
    auto root = Index::open(into);
    if (!root) co_return dstd::Unexpected<dstd::Error>(root.error());
    auto copied = co_await copy_clashes(*shard, *root, settled);
    release_root(from);
    co_return copied;
}

}  // namespace

dstd::Expected<std::size_t, dstd::Error> adopt_root(dstd::PathView from,
                                                    dstd::PathView into) {
    const dstd::Path source = store_dir(from);
    const dstd::Path target = store_dir(into);
    dstd::Vector<ScopeCopy> settled;
    dstd::Optional<dstd::Error> conflict;
    for (int round = 1;; ++round) {
        auto moved = dftracer::utils::store::internal::adopt_retire(
            source, target, settled);
        if (moved ||
            !dftracer::utils::store::internal::is_scope_clash(moved.error()))
            return moved;
        if (round == ADOPT_ROUNDS) {
            if (conflict) return dstd::Unexpected<dstd::Error>(*conflict);
            return moved;
        }
        conflict.reset();
        auto done = default_runtime().block_on(coro::named(
            "index adopt",
            settle_clashes(dstd::Path(from), dstd::Path(into), settled)));
        if (done) continue;
        if (!dftracer::utils::store::internal::is_conflict(done.error()))
            return dstd::Unexpected<dstd::Error>(done.error());
        conflict.emplace(done.error());
    }
}

}  // namespace dftracer::utils::trace::index
