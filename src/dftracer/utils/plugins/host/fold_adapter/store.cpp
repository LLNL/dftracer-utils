// SPDX-License-Identifier: MIT
// dftu.svc.store: the index root's store of the scan's trace folder, lent to
// the plugin in namespaces the host names `plugin.<plugin name>.<name>`. Every
// call forwards one function of the store C ABI and turns its error into the
// callback's ctx message.
#include <dftracer/utils/common/c_api_error.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/plugins/abi.h>
#include <dftracer/utils/plugins/abi_context.h>
#include <dftracer/utils/plugins/host/fold_adapter.h>
#include <dftracer/utils/plugins/host/fold_adapter/ext.h>
#include <dftracer/utils/plugins/host/host_status.h>
#include <dftracer/utils/store/c_api.h>
#include <dftracer/utils/trace/index/store/root_layout.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <utility>

namespace dftracer::utils::plugins::host {

namespace {

// The prefix of every namespace name a plugin reaches: its own.
constexpr dstd::StringView PLUGIN_PREFIX = "plugin.";

// The names the host keeps for itself; a plugin may not name a namespace so.
constexpr dstd::StringView HOST_NAMES[] = {"dftu.", "server."};

// Why `name` is not a namespace name a plugin may pass, or null.
const char* bad_name_byte(dstd::StringView name) {
    for (const char c : name) {
        const bool allowed = (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') ||
                             c == '_' || c == '.' || c == '-';
        if (!allowed) return "holds a byte outside a-z, 0-9, '_', '.' and '-'";
    }
    return nullptr;
}

dftu_status name_refused(dftu_ctx* ctx, dstd::StringView name,
                         dstd::StringView why) {
    return host_fail(ctx, DFTU_E_INVALID,
                     dstd::fmt<"dftu.svc.store: namespace '{}' {}">(name, why));
}

// The full name the store registers for the plugin's `name`: plugin.<plugin
// name>.<name>. Refuses an escape out of the plugin's own namespaces.
dftu_status namespace_name(dftu_ctx* ctx, dstd::StringView plugin,
                           dstd::StringView name, dstd::String* out) {
    out->clear();
    if (name.empty())
        return host_fail(ctx, DFTU_E_INVALID,
                         "dftu.svc.store: the namespace name is empty");
    if (const char* why = bad_name_byte(name); why != nullptr)
        return name_refused(ctx, name, why);
    if (name.find("..") != dstd::StringView::npos)
        return name_refused(ctx, name, "contains '..'");
    if (name.front() == '.') return name_refused(ctx, name, "starts with '.'");
    for (const dstd::StringView kept : HOST_NAMES) {
        if (name.starts_with(kept))
            return name_refused(ctx, name,
                                "starts with a name the host keeps for itself");
    }
    for (const char c : plugin) {
        const bool allowed = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
                             (c >= '0' && c <= '9') || c == '_' || c == '-';
        if (!allowed)
            return host_fail(
                ctx, DFTU_E_INVALID,
                dstd::String("dftu.svc.store: the plugin name '") +
                    dstd::String(plugin.data(), plugin.size()) +
                    "' holds a byte outside a-z, A-Z, 0-9, '_' and "
                    "'-'");
    }
    *out = dstd::String(PLUGIN_PREFIX);
    *out += dstd::String(plugin.data(), plugin.size());
    *out += '.';
    *out += name;
    return DFTU_OK;
}

// The status of a store C ABI call, with its error moved onto the ctx.
dftu_status reported(dftu_ctx* ctx, dftu_status status, dftu_error& err) {
    dftu_status out = status;
    if (status < 0) {
        out = host_fail(ctx, status,
                        err.message != nullptr
                            ? dstd::StringView(err.message)
                            : dstd::StringView("the store refused the call"));
    }
    dftu_error_release(&err);
    return out;
}

template <class Fn>
dftu_status call(dftu_ctx* ctx, Fn&& fn) {
    dftu_error err = DFTU_ERROR_INIT;
    return reported(ctx, fn(&err), err);
}

PluginFold* fold_of(void* h) { return static_cast<PluginFold*>(h); }

// The fold's store handle, opened on the first call and never reopened.
dftu_status fold_store(dftu_ctx* ctx, void* h, dftu_store_t** out) {
    if (out == nullptr)
        return host_fail(ctx, DFTU_E_INVALID, "dftu.svc.store: out is NULL");
    *out = nullptr;
    if (h == nullptr)
        return host_fail(ctx, DFTU_E_INVALID, "dftu.svc.store: h is NULL");
    return fold_of(h)->store_for(ctx, out);
}

// The test-only count of store flushes that fail on purpose.
std::atomic<int> g_flush_failures_for_test{0};

// The plugin sees only the address of an Owned. Its directory names the
// store, since every fold over one index root opens the same per-directory
// state.
template <class T>
T* own(dstd::PathView store, T* inner) {
    return reinterpret_cast<T*>(new Owned(store, static_cast<void*>(inner)));
}

dstd::PathView owner_of(const void* handle) {
    return static_cast<const Owned*>(handle)->store;
}

void name_namespace(void* handle, dstd::StringView ns) {
    static_cast<Owned*>(handle)->ns = dstd::String(ns);
}

template <class T>
T* inner_of(const void* handle) {
    return static_cast<T*>(static_cast<const Owned*>(handle)->inner.load(
        std::memory_order_acquire));
}

void free_owned(void* handle) { delete static_cast<Owned*>(handle); }

// The error for a NULL handle of `what`.
dftu_status handle_null(dftu_ctx* ctx, dstd::StringView what) {
    return host_fail(ctx, DFTU_E_INVALID,
                     dstd::fmt<"dftu.svc.store: the {} handle is NULL">(what));
}

// The handle inside a host-made handle. Every call that takes a namespace,
// batch, snapshot or cursor goes through it, so a NULL never reaches the store
// C ABI through a null struct.
template <class T>
dftu_status handle_inner(dftu_ctx* ctx, const void* handle,
                         dstd::StringView what, T** out) {
    *out = nullptr;
    if (handle == nullptr) return handle_null(ctx, what);
    *out = inner_of<T>(handle);
    return DFTU_OK;
}

// The store of `h`, plus the check that `handle` is one this store made.
dftu_status checked_store(dftu_ctx* ctx, void* h, const void* handle,
                          dstd::StringView what, dftu_store_t** out) {
    if (const dftu_status st = fold_store(ctx, h, out); st < 0) return st;
    if (handle == nullptr) return handle_null(ctx, what);
    if (owner_of(handle).str() != fold_of(h)->store_identity().str())
        return host_fail(
            ctx, DFTU_E_INVALID,
            dstd::fmt<"dftu.svc.store: the {} handle was made by another "
                      "host's store">(what));
    return DFTU_OK;
}

// A snapshot and a namespace handle of one store: get and the scans take no
// host, so the snapshot's owner is the store they must agree on.
dftu_status checked_pair(dftu_ctx* ctx, const dftu_store_snapshot_t* snapshot,
                         const dftu_store_ns_t* ns) {
    if (snapshot == nullptr)
        return host_fail(ctx, DFTU_E_INVALID,
                         "dftu.svc.store: the snapshot handle is NULL");
    if (ns == nullptr) return handle_null(ctx, "namespace");
    if (owner_of(snapshot).str() != owner_of(ns).str())
        return host_fail(ctx, DFTU_E_INVALID,
                         "dftu.svc.store: the namespace handle was made by "
                         "another host's store");
    return DFTU_OK;
}

template <class T>
dftu_status clear_out(dftu_ctx* ctx, T** out, dstd::StringView what) {
    if (out == nullptr)
        return host_fail(ctx, DFTU_E_INVALID,
                         dstd::fmt<"dftu.svc.store: {} out is NULL">(what));
    *out = nullptr;
    return DFTU_OK;
}

// Calls `make(&inner, err)` and hands the plugin the result in a handle that
// names this fold's store.
template <class T, class Make>
dftu_status hand_out(dftu_ctx* ctx, void* h, T** out, Make&& make) {
    T* made = nullptr;
    const dftu_status status =
        call(ctx, [&](dftu_error* err) { return make(&made, err); });
    if (status < 0) return status;
    *out = own(fold_of(h)->store_identity(), made);
    return DFTU_OK;
}

template <class T, class Free>
void release_handle(T* handle, Free&& free_inner) {
    if (handle == nullptr) return;
    free_inner(inner_of<T>(handle));
    free_owned(handle);
}

// Fails the batch that a refused call without a host belongs to: the one this
// thread steps and the one of `handle`, a batch handle or NULL.
void fail_batch_of(const Owned* handle, dftu_status status,
                   dstd::StringView why) {
    const dstd::Error error(common::to_condition(status), why);
    BatchTxn* const here = BatchTxnScope::current();
    if (here != nullptr) here->fail(error);
    if (handle != nullptr && handle->txn != nullptr &&
        handle->txn.get() != here)
        handle->txn->fail(error);
}

// Leaves a used handle to its own transaction.
void retire(dstd::UniquePtr<Owned> handle) {
    // Freeing the handle can drop the last share of the transaction.
    const dstd::SharedPtr<BatchTxn> txn = handle->txn;
    txn->retire(std::move(handle));
}

// Each on_* forwards `ctx` and the host handles to the store C ABI function
// `fn` as `fn(inner..., args..., err)`.
template <class Fn, class... Args>
dftu_status on_batch(dftu_ctx* ctx, dftu_store_batch_t* batch, Fn fn,
                     Args... args) {
    // A NULL or a used handle reads as NULL, which the store refuses.
    dftu_store_batch_t* const inner =
        batch != nullptr ? inner_of<dftu_store_batch_t>(batch) : nullptr;
    dftu_error err = DFTU_ERROR_INIT;
    const dftu_status status = fn(inner, args..., &err);
    if (status < 0)
        fail_batch_of(
            reinterpret_cast<const Owned*>(batch), status,
            dstd::fmt<"a store write of the batch was refused: {}">(
                dstd::StringView(err.message != nullptr ? err.message : "")));
    return reported(ctx, status, err);
}

template <class Fn, class... Args>
dftu_status on_snapshot(dftu_ctx* ctx, const dftu_store_snapshot_t* snapshot,
                        const dftu_store_ns_t* ns, Fn fn, Args... args) {
    if (const dftu_status st = checked_pair(ctx, snapshot, ns); st < 0)
        return st;
    return call(ctx, [&](dftu_error* err) {
        return fn(inner_of<dftu_store_snapshot_t>(snapshot),
                  inner_of<dftu_store_ns_t>(ns), args..., err);
    });
}

template <class Fn, class... Args>
dftu_status on_cursor(dftu_ctx* ctx, dftu_store_cursor_t* cursor, Fn fn,
                      Args... args) {
    if (cursor == nullptr) return handle_null(ctx, "cursor");
    return call(ctx, [&](dftu_error* err) { return fn(cursor, args..., err); });
}

dftu_status store_ns(dftu_ctx* ctx, void* h, const char* name,
                     std::uint32_t format_version, dftu_store_fold_kind fold,
                     std::int32_t durable, std::int32_t shared,
                     dftu_store_ns_t** out) {
    if (const dftu_status st = clear_out(ctx, out, "ns"); st < 0) return st;
    dftu_store_t* store = nullptr;
    if (const dftu_status st = fold_store(ctx, h, &store); st < 0) return st;
    dstd::String full;
    if (const dftu_status st = namespace_name(
            ctx, fold_of(h)->plugin_name(),
            name != nullptr ? dstd::StringView(name) : dstd::StringView(),
            &full);
        st < 0)
        return st;
    const dftu_status made =
        hand_out(ctx, h, out, [&](dftu_store_ns_t** inner, dftu_error* err) {
            return ::dftu_store_ns(store, full.c_str(), format_version, fold,
                                   durable, shared, inner, err);
        });
    if (made >= 0) name_namespace(*out, name);
    return made;
}

void store_ns_free(::dftu_store_ns_t* ns) {
    release_handle(ns, ::dftu_store_ns_free);
}

dftu_status store_batch(dftu_ctx* ctx, void* h, const dftu_store_ns_t* ns,
                        const dftu_store_scope* scope,
                        std::uint64_t params_hash,
                        const dftu_store_source_stat* sources,
                        std::uint64_t source_count, dftu_store_batch_t** out) {
    if (const dftu_status st = clear_out(ctx, out, "batch"); st < 0) return st;
    dftu_store_t* store = nullptr;
    if (const dftu_status st = checked_store(ctx, h, ns, "namespace", &store);
        st < 0)
        return st;
    const dftu_status made =
        hand_out(ctx, h, out, [&](dftu_store_batch_t** inner, dftu_error* err) {
            return ::dftu_store_batch(store, inner_of<dftu_store_ns_t>(ns),
                                      scope, params_hash, sources, source_count,
                                      inner, err);
        });
    if (made >= 0) {
        name_namespace(*out, reinterpret_cast<const Owned*>(ns)->ns);
        reinterpret_cast<Owned*>(*out)->txn = fold_of(h)->shared_txn();
    }
    return made;
}

void store_batch_free(::dftu_store_batch_t* batch) {
    if (batch == nullptr) return;
    auto* const handle = reinterpret_cast<Owned*>(batch);
    void* const inner = handle->take();
    if (inner == nullptr) {
        fail_batch_of(handle, DFTU_E_INVALID,
                      "a batch handle was freed twice or after its commit");
        return;
    }
    ::dftu_store_batch_free(static_cast<dftu_store_batch_t*>(inner));
    retire(dstd::UniquePtr<Owned>(handle));
}

dftu_status store_put(dftu_ctx* ctx, dftu_store_batch_t* batch,
                      const std::uint8_t* key, std::uint64_t key_size,
                      const std::uint8_t* value, std::uint64_t value_size) {
    return on_batch(ctx, batch, ::dftu_store_batch_put, key, key_size, value,
                    value_size);
}

dftu_status store_fold(dftu_ctx* ctx, dftu_store_batch_t* batch,
                       const std::uint8_t* key, std::uint64_t key_size,
                       const std::uint8_t* value, std::uint64_t value_size) {
    return on_batch(ctx, batch, ::dftu_store_batch_fold, key, key_size, value,
                    value_size);
}

dftu_status store_erase(dftu_ctx* ctx, dftu_store_batch_t* batch,
                        const std::uint8_t* key, std::uint64_t key_size) {
    return on_batch(ctx, batch, ::dftu_store_batch_erase, key, key_size);
}

dftu_status store_erase_range(dftu_ctx* ctx, dftu_store_batch_t* batch,
                              const std::uint8_t* begin,
                              std::uint64_t begin_size, const std::uint8_t* end,
                              std::uint64_t end_size) {
    return on_batch(ctx, batch, ::dftu_store_batch_erase_range, begin,
                    begin_size, end, end_size);
}

// Takes every handle of `batches`, or refuses the group and frees them all.
dftu_status take_batches(dftu_ctx* ctx, void* h,
                         dftu_store_batch_t* const* batches,
                         std::uint64_t count,
                         dstd::Vector<StagedStoreBatch>* out) {
    constexpr dstd::StringView WHY =
        "a store commit of the batch was refused for its handles";
    const auto refuse = [&](dftu_status status) {
        if (h != nullptr)
            fold_of(h)->txn().fail(
                dstd::Error(common::to_condition(status), WHY));
        else
            fail_batch_of(nullptr, status, WHY);
        return status;
    };
    if (batches == nullptr) return refuse(handle_null(ctx, "batch"));
    dstd::Vector<dstd::UniquePtr<Owned>> handles;
    if (count > handles.max_size() || count > out->max_size()) {
        return refuse(host_fail(ctx, DFTU_E_INVALID,
                                "dftu.svc.store: the batch count is too "
                                "large"));
    }
    // Before the first handle is taken, so a failed allocation loses none.
    const auto size = static_cast<std::size_t>(count);
    handles.reserve(size);
    out->reserve(size);
    dftu_status status = DFTU_OK;
    for (std::size_t i = 0; i < size; ++i) {
        dftu_store_batch_t* const batch = batches[i];
        dftu_store_t* store = nullptr;
        if (status >= 0) status = checked_store(ctx, h, batch, "batch", &store);
        if (batch == nullptr) continue;
        auto* const handle = reinterpret_cast<Owned*>(batch);
        void* const inner = handle->take();
        if (inner == nullptr) {
            if (status >= 0)
                status = host_fail(ctx, DFTU_E_INVALID,
                                   "dftu.svc.store: a batch handle is in the "
                                   "group twice, or was committed or freed "
                                   "before");
            continue;
        }
        out->emplace_back(static_cast<dftu_store_batch_t*>(inner),
                          std::move(handle->ns));
        handles.emplace_back(handle);
    }
    if (status < 0) {
        refuse(status);
        // Each handle also names a batch, which loses what it wrote there.
        for (std::size_t i = 0; i < size; ++i)
            if (batches[i] != nullptr)
                fail_batch_of(reinterpret_cast<const Owned*>(batches[i]),
                              status, WHY);
    }
    for (dstd::UniquePtr<Owned>& handle : handles) retire(std::move(handle));
    return status;
}

// Commit only. The plugin has no flush of its own, so the host flushes its one
// writer once, from the fold's finalize, whichever fold of the plugin
// committed; a reader in another process sees the batch from then on, or
// earlier once the batch's extent fills. A group is synced when one of its
// namespaces is durable, so nothing here promises a machine crash keeps
// another. Inside a batch the group waits for the end of the callback.
dftu_status store_commit_group(dftu_ctx* ctx, void* h,
                               dftu_store_batch_t* const* batches,
                               std::uint64_t count) {
    if (count == 0) return DFTU_OK;
    dstd::Vector<StagedStoreBatch> group;
    if (const dftu_status status = take_batches(ctx, h, batches, count, &group);
        status < 0)
        return status;
    if (fold_of(h)->txn().stage(group)) return DFTU_OK;
    auto committed = fold_of(h)->commit_store(std::move(group));
    if (!committed) return host_fail(ctx, committed.error());
    return DFTU_OK;
}

dftu_status store_commit(dftu_ctx* ctx, void* h, dftu_store_batch_t* batch) {
    return store_commit_group(ctx, h, &batch, 1);
}

dftu_status store_snapshot(dftu_ctx* ctx, void* h,
                           dftu_store_snapshot_t** out) {
    if (const dftu_status st = clear_out(ctx, out, "snapshot"); st < 0)
        return st;
    dftu_store_t* store = nullptr;
    if (const dftu_status st = fold_store(ctx, h, &store); st < 0) return st;
    return hand_out(ctx, h, out,
                    [&](dftu_store_snapshot_t** made, dftu_error* err) {
                        return ::dftu_store_snapshot(store, made, err);
                    });
}

void store_snapshot_free(::dftu_store_snapshot_t* snapshot) {
    release_handle(snapshot, ::dftu_store_snapshot_free);
}

dftu_status store_get(dftu_ctx* ctx, const dftu_store_snapshot_t* snapshot,
                      const dftu_store_ns_t* ns, const dftu_store_scope* scope,
                      const std::uint8_t* key, std::uint64_t key_size,
                      dftu_store_value_t** out) {
    return on_snapshot(ctx, snapshot, ns, ::dftu_store_snapshot_get, scope, key,
                       key_size, out);
}

dftu_status store_multi_get(dftu_ctx* ctx,
                            const dftu_store_snapshot_t* snapshot,
                            const dftu_store_ns_t* ns,
                            const dftu_store_scope* scope,
                            const dftu_store_bytes* keys, std::uint64_t n,
                            dftu_store_value_list_t** out) {
    return on_snapshot(ctx, snapshot, ns, ::dftu_store_snapshot_multi_get,
                       scope, keys, n, out);
}

dftu_status store_scan_prefix(dftu_ctx* ctx,
                              const dftu_store_snapshot_t* snapshot,
                              const dftu_store_ns_t* ns,
                              const dftu_store_scope* scope,
                              const std::uint8_t* prefix,
                              std::uint64_t prefix_size,
                              dftu_store_cursor_t** out) {
    return on_snapshot(ctx, snapshot, ns, ::dftu_store_snapshot_scan_prefix,
                       scope, prefix, prefix_size, out);
}

dftu_status store_scan_range(dftu_ctx* ctx,
                             const dftu_store_snapshot_t* snapshot,
                             const dftu_store_ns_t* ns,
                             const dftu_store_scope* scope,
                             const std::uint8_t* begin,
                             std::uint64_t begin_size, const std::uint8_t* end,
                             std::uint64_t end_size,
                             dftu_store_cursor_t** out) {
    return on_snapshot(ctx, snapshot, ns, ::dftu_store_snapshot_scan_range,
                       scope, begin, begin_size, end, end_size, out);
}

// A cursor comes from a snapshot and is the store's own pointer, so it carries
// no owner: the store refuses it by its directory, through its snapshot.
dftu_status store_cursor_next(dftu_ctx* ctx, dftu_store_cursor_t* cursor) {
    return on_cursor(ctx, cursor, ::dftu_store_cursor_next);
}

dftu_status store_cursor_value(dftu_ctx* ctx, dftu_store_cursor_t* cursor,
                               dftu_store_bytes* out) {
    return on_cursor(ctx, cursor, ::dftu_store_cursor_value, out);
}

const dftu_svc_store STORE_VTABLE = {
    .struct_size = sizeof(dftu_svc_store),
    .ns = store_ns,
    .ns_free = store_ns_free,
    .batch = store_batch,
    .put = store_put,
    .fold = store_fold,
    .erase = store_erase,
    .erase_range = store_erase_range,
    .commit = store_commit,
    .batch_free = store_batch_free,
    .snapshot = store_snapshot,
    .snapshot_free = store_snapshot_free,
    .get = store_get,
    .multi_get = store_multi_get,
    .scan_prefix = store_scan_prefix,
    .scan_range = store_scan_range,
    .cursor_next = store_cursor_next,
    .cursor_key = ::dftu_store_cursor_key,
    .cursor_value = store_cursor_value,
    .cursor_free = ::dftu_store_cursor_free,
    .value_bytes = ::dftu_store_value_bytes,
    .value_free = ::dftu_store_value_free,
    .value_list_count = ::dftu_store_value_list_count,
    .value_list_at = ::dftu_store_value_list_at,
    .value_list_free = ::dftu_store_value_list_free,
    .commit_group = store_commit_group,
};

}  // namespace

dftu_status PluginFold::store_for(::dftu_ctx* ctx, ::dftu_store_t** out) {
    *out = nullptr;
    const StoreRoot& root = store_root();
    if (!root.second.empty())
        return host_fail(
            ctx, DFTU_E_INVALID,
            dstd::String("dftu.svc.store: the scan covers two index roots ('") +
                dstd::String(root.index_path.str()) + "' and '" +
                dstd::String(root.second.str()) +
                "'); one store cannot serve both");
    if (root.dir.empty())
        return host_fail(
            ctx, DFTU_E_INVALID,
            "dftu.svc.store: the scan has named no trace file yet, so there "
            "is no index root; call it from a fold step or later");
    *out = store_.load(std::memory_order_acquire);
    if (*out != nullptr) return DFTU_OK;
    std::lock_guard<std::mutex> lock(store_mutex_);
    *out = store_.load(std::memory_order_relaxed);
    if (*out != nullptr) return DFTU_OK;
    // A slice that hands the store out writes to the shared writer of the
    // directory, so the master has to flush it from finalize.
    store_used_.store(true, std::memory_order_relaxed);
    ::dftu_store_t* store = nullptr;
    dftu_error err = DFTU_ERROR_INIT;
    const dftu_status opened =
        ::dftu_store_open(root.dir.c_str(), &store, &err);
    if (const dftu_status st = reported(ctx, opened, err); st < 0) return st;
    store_.store(store, std::memory_order_release);
    *out = store;
    return DFTU_OK;
}

dstd::Result<void> PluginFold::commit_store(
    dstd::Vector<StagedStoreBatch> batches) {
    dstd::Vector<dftu_store_batch_t*> group;
    group.reserve(batches.size());
    for (StagedStoreBatch& staged : batches) group.push_back(staged.release());
    dftu_error err = DFTU_ERROR_INIT;
    const dftu_status status = ::dftu_store_batch_commit(
        group.data(), static_cast<std::uint64_t>(group.size()), &err);
    if (status >= 0) {
        dftu_error_release(&err);
        return {};
    }
    dstd::String names;
    std::size_t count = 0;
    for (std::size_t i = 0; i < batches.size(); ++i) {
        const auto same = [&](const StagedStoreBatch& b) {
            return b.ns() == batches[i].ns();
        };
        if (std::any_of(batches.begin(), batches.begin() + i, same)) continue;
        if (count++ != 0) names += ", ";
        names += batches[i].ns();
    }
    const dstd::Error error =
        dstd::Error::from_format<"store{} {}: the commit failed: {}">(
            common::to_condition(status), count == 1 ? "" : "s", names,
            err.message != nullptr ? dstd::StringView(err.message)
                                   : dstd::StringView("the store refused it"));
    dftu_error_release(&err);
    return error;
}

dstd::Result<void> PluginFold::store_flush() {
    // A slice wrote through its own handle, so the master's is still closed; it
    // opens the same per-directory state to flush what the slices committed.
    ::dftu_store_t* store = store_.load(std::memory_order_acquire);
    if (store == nullptr && store_used_.load(std::memory_order_relaxed) &&
        !store_root().dir.empty()) {
        AbiContext ctx;
        if (const ::dftu_status st = store_for(ctx.get(), &store); st < 0)
            return callback_error(plugin_label(), "store flush", st,
                                  ctx.message());
    }
    if (store == nullptr) return {};
    if (g_flush_failures_for_test.load(std::memory_order_relaxed) > 0 &&
        g_flush_failures_for_test.fetch_sub(1) > 0) {
        return dstd::Unexpected<dstd::Error>(
            callback_error(plugin_label(), "store flush", DFTU_E_IO,
                           "the store flush failed"));
    }
    dftu_error err = DFTU_ERROR_INIT;
    const dftu_status flushed = ::dftu_store_flush(store, &err);
    if (flushed >= 0) {
        dftu_error_release(&err);
        return {};
    }
    const dstd::Error error = callback_error(
        plugin_label(), "store flush", flushed,
        err.message != nullptr ? dstd::StringView(err.message)
                               : dstd::StringView("the store flush failed"));
    dftu_error_release(&err);
    return dstd::Unexpected<dstd::Error>(error);
}

void detail::fail_next_store_flush_for_test() {
    g_flush_failures_for_test.fetch_add(1);
}

const void* detail::store_ext_vtable() { return &STORE_VTABLE; }

}  // namespace dftracer::utils::plugins::host
