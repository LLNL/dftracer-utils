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
    /// The destination covers more of the file, so its copies stay.
    bool keeps_own = false;
};

using ReplacedFiles = dstd::Vector<ReplacedFile>;

/// The copies of a replaced file that the shard lacks describe chunks that are
/// gone, so they go in the record that replaces the file.
dstd::Expected<void, dstd::Error> pick_stale(
    void* context, dftracer::utils::store::Store& into,
    const dftracer::utils::store::Snapshot& fenced, FencedDrops& drops) {
    for (const ReplacedFile& file : *static_cast<ReplacedFiles*>(context)) {
        if (file.keeps_own) continue;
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

/// Whether `into` covers more of the file `path` than `from` does.
bool keeps_longer(const Snapshot& from, const Snapshot& into,
                  dstd::StringView path) {
    const auto own = from.file(path);
    const auto live = into.file(path);
    return own && live && is_older_part(path, own->stat(), live->stat());
}

/// Whether the index-wide aggregation records of `into` stay as they are: it
/// has files and no file of `from` wins, or the longer index of a file stays
/// there and was aggregated with another config.
dstd::Expected<bool, dstd::Error> keeps_meta(const Snapshot& from,
                                             const Snapshot& into) {
    using schemas::dft::agg::tier::read_config;
    using Failure = dstd::Unexpected<dstd::Error>;
    const auto files = from.files();
    if (!files) return Failure(files.error());
    if (files->empty()) {
        const auto held = into.files();
        if (!held) return Failure(held.error());
        return !held->empty();
    }
    const auto is_kept = [&](const FileRef& file) {
        return keeps_longer(from, into, file.path());
    };
    if (std::none_of(files->begin(), files->end(), is_kept)) return false;
    if (std::all_of(files->begin(), files->end(), is_kept)) return true;
    const auto theirs = read_config(from);
    if (!theirs) return Failure(theirs.error());
    const auto own = read_config(into);
    if (!own) return Failure(own.error());
    return *theirs && *own && (*theirs)->params_hash != (*own)->params_hash;
}

/// Writes every scope of `from` that `into` holds with other content into
/// `into`, in one record, and adds them to `settled`, which the move takes. A
/// file of which `into` holds the longer index keeps the copies of `into`, and
/// none that only `from` has. Only reads `from`.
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
    const Snapshot theirs = IndexAccess::make_snapshot(*taken);
    const Snapshot own = IndexAccess::make_snapshot(*seen);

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
        file.keeps_own = keeps_longer(theirs, own, scope.paths[0]);
        for (const dftracer::utils::store::Namespace& ns : *held) {
            copies.push_back({ns.spec, scope, false, nullptr, file.keeps_own});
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
            clash.keeps_own = files[file->second].keeps_own;
        }
        // An extension stands for its whole file, as a build of it does.
        clash.keeps_keys = clash.keeps_keys && !indexed;
        copies.push_back(std::move(clash));
    }
    if (copies.empty()) co_return dstd::Expected<void, dstd::Error>{};

    // Bounds of another aggregation config are replaced, else both are kept.
    using schemas::dft::agg::tier::TIME_BOUNDS_NAME;
    const auto is_kept = keeps_meta(theirs, own);
    if (!is_kept.has_value()) co_return Failure(is_kept.error());
    auto joined = schemas::dft::agg::tier::joined_time_bounds(theirs, own);
    if (!joined) co_return Failure(joined.error());
    dstd::Vector<ScopeRow> bounds;
    const auto meta_copy = [&](dstd::StringView name) {
        const dstd::String space = agg_meta_spec(name).name;
        return std::find_if(
            copies.begin(), copies.end(),
            [&](const ScopeCopy& one) { return one.spec.name == space; });
    };
    const auto config = meta_copy(schemas::dft::agg::tier::CONFIG_NAME);
    const auto held_config =
        agg_meta(theirs, schemas::dft::agg::tier::CONFIG_NAME);
    if (!held_config) co_return Failure(held_config.error());
    // The bounds count buckets of the config, so the two go together. A config
    // that the shard dropped never replaces one.
    if (*is_kept || (config != copies.end() && !*held_config)) {
        for (const dstd::StringView name :
             schemas::dft::agg::tier::META_NAMES) {
            const auto held = agg_meta(theirs, name);
            if (!held) co_return Failure(held.error());
            const auto copy = meta_copy(name);
            if (copy != copies.end()) {
                copy->keeps_own = true;
            } else if (*held) {
                // `into` lacks it, and the move would make it live.
                copies.push_back({agg_meta_spec(name), ScopeKey::root(), false,
                                  nullptr, true});
            }
        }
    } else if (*joined) {
        bounds.push_back({agg_meta_key(TIME_BOUNDS_NAME), std::move(**joined)});
        const auto copy = meta_copy(TIME_BOUNDS_NAME);
        if (copy != copies.end()) copy->rows = &bounds;
    } else {
        // One side has no bounds, or the shard brings another config.
        using schemas::dft::agg::tier::read_config;
        const auto brought = read_config(theirs);
        if (!brought) co_return Failure(brought.error());
        const auto live = read_config(own);
        if (!live) co_return Failure(live.error());
        const bool is_same = *brought && *live &&
                             (*brought)->params_hash == (*live)->params_hash;
        const auto held = agg_meta(theirs, TIME_BOUNDS_NAME);
        if (!held) co_return Failure(held.error());
        const auto copy = meta_copy(TIME_BOUNDS_NAME);
        if (is_same && !*held && copy != copies.end()) {
            copy->keeps_own = true;
        } else if (*brought && !is_same && copy == copies.end()) {
            // The shard never wrote bounds, so its copy is a drop.
            copies.push_back({agg_meta_spec(TIME_BOUNDS_NAME), ScopeKey::root(),
                              false, nullptr, false});
        }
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
