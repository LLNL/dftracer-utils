// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_PLUGINS_HOST_FOLD_ADAPTER_EXT_H
#define DFTRACER_UTILS_PLUGINS_HOST_FOLD_ADAPTER_EXT_H

#include <dftracer/utils/dataframe/agg.h>
#include <dftracer/utils/dataframe/agg_spill.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/pool.h>
#include <dftracer/utils/plugins/abi.h>
#include <dftracer/utils/plugins/host/host_status.h>
#include <dftracer/utils/plugins/host/plugin_library.h>
#include <dftracer/utils/plugins/host/plugin_memory.h>
#include <dftracer/utils/plugins/host/reserved_names.h>

#include <cstdint>
#include <string>
#include <vector>

// Private seam shared by the fold_adapter extension translation units
// (fold_adapter.cpp core plus fold_adapter/{agg,result,ops}.cpp). Each ext TU
// defines its own file-static g_* vtable and exposes it through the detail::
// accessor below; host_get_service in the core TU calls the accessors. The
// remaining declarations are the free helpers referenced across more than one
// of those TUs.
namespace dftracer::utils::plugins::host {

/// The columns of one accumulate call: the keys, then the values. They share
/// the buffers of the plugin's frame.
struct AggFrame {
    dstd::Vector<dataframe::Series> columns;
    std::int64_t rows = 0;
    /// A column has another type than the live state, which the fold can widen.
    bool other_types = false;
};

// Per-slice engine-backed aggregation accumulator (dft.ext.agg). value_names
// are the distinct value/by columns the specs reference, ordered so each spec's
// value_col/by_col indexes into it. `spiller` bounds the live group map to the
// scan's memory budget, so a high-cardinality key does not grow `state`
// without limit; it holds the spilled runs and drains them at finalize.
// `state` holds finished batches only: the open batch is in `staged` or `delta`
// until it commits.
struct AggAccum {
    dstd::String name;
    dstd::Vector<dstd::String> key_names;
    dstd::Vector<dstd::String> value_names;
    dataframe::AggStatePtr state;
    dataframe::AggSpiller spiller;
    /// The resolved budget of `state` and `delta` together, in bytes.
    std::uint64_t budget = 0;
    /// The types that the columns of `state` hold, keys first. A batch of the
    /// same types folds into a `state` with groups and cannot fail. Unset
    /// before the first batch and after a merge of two accumulators.
    dstd::Optional<dstd::Vector<dataframe::DataType>> types;
    /// An aggregate whose fold can fail on a value and not only on a type.
    bool value_errors = false;
    /// The value columns that a float sum or mean reads.
    dstd::Vector<std::int32_t> summed;

    /// Frames whose fold into `state` cannot fail.
    dstd::Vector<AggFrame> staged;
    /// Holds the batch instead when a fold can fail.
    dataframe::AggStatePtr delta;
    /// What `types` becomes with `delta` or `next`.
    dstd::Vector<dataframe::DataType> delta_types;
    /// `state` merged with a `delta` of other column types, which replaces
    /// `state` when the batch commits.
    dataframe::AggStatePtr next;
    /// The `next` states made.
    std::size_t copies = 0;
    /// Under a hard cap, what the batch adds to `state` once the store took
    /// it. Asked before the store commit and given back right before the fold.
    memory::Reservation room;
    bool touched = false;
};

inline dstd::StringView resolve_id(dftracer::utils::dstd::StringIntern& intern,
                                   dftu_str id) {
    if (id == DFTU_STR_NONE ||
        id >= dftracer::utils::dstd::StringIntern::FAST_CAPACITY)
        return {};
    return intern.resolve(id);
}

/// The failure of a register call a plugin makes at scan time, which the host
/// refuses for every kind of entry: it must register in its factory.
inline dftu_status refuse_scan_time_register(::dftu_ctx* ctx,
                                             dstd::StringView kind,
                                             dstd::StringView name) {
    return host_fail(
        ctx, DFTU_E_UNSUPPORTED,
        dstd::fmt<"{} '{}' refused: register from the plugin factory, which "
                  "runs before the scan; the scan-time host does not register "
                  "{}s">(kind, name.data() ? name : dstd::StringView("(null)"),
                         kind));
}

/// The failure of a registry that refused `name`.
inline dftu_status refuse_registration(::dftu_ctx* ctx, dstd::StringView kind,
                                       dstd::StringView name,
                                       const dstd::Error& error) {
    return host_fail(
        ctx, common::to_status(error.condition()),
        dstd::fmt<"{} '{}' refused: {}">(kind, name, error.message()));
}

/// Calls `add()` when `name` is in the namespace of `plugin`, and gives the
/// failure of either step to the plugin.
template <class Add>
dftu_status register_in_plugin_namespace(::dftu_ctx* ctx, dstd::StringView kind,
                                         dstd::StringView plugin,
                                         dstd::StringView name, Add add) {
    if (!name_in_plugin_namespace(name, plugin)) {
        return host_fail(
            ctx, DFTU_E_INVALID,
            dstd::fmt<"{} '{}' refused: a {} name must be '{}' or "
                      "'{}.<name>'; the bare and 'dftu.' namespaces belong to "
                      "the host">(kind, name, kind, plugin, plugin));
    }
    auto registered = add();
    if (!registered)
        return refuse_registration(ctx, kind, name, registered.error());
    return DFTU_OK;
}

namespace detail {

// Each returns its extension's stateless host vtable, owned file-static by the
// TU that implements that extension's trampolines.
const void* agg_ext_vtable();
const void* result_ext_vtable();
const void* ops_ext_vtable();
const void* providers_ext_vtable();
const void* file_formats_ext_vtable();
const void* nodes_ext_vtable();
const void* index_ext_vtable();
/// The hash fields of dftu_svc_index, shared by the scan-time and the
/// build-phase tables.
std::uint32_t index_hash_version();
std::uint64_t index_hash_value(const ::dftu_value* v);
dftu_status index_hash_series(const ::dftu_series* column, std::uint64_t* out,
                              std::uint64_t n);
const void* task_ext_vtable();
/// The dftu.svc.ports table of a fold's host.
const void* ports_ext_vtable();
const void* fs_ext_vtable();
const void* fileio_ext_vtable();
const void* json_ext_vtable();
const void* yaml_ext_vtable();
const void* memory_ext_vtable();
/// The dftu.svc.store table: the index root's store of the scan's trace
/// folder, in the plugin's own namespaces.
const void* store_ext_vtable();
/// Test only: makes the next store flush a fold runs fail, so a test can prove
/// the error reaches the run's result.
void fail_next_store_flush_for_test();
/// The dftu.svc.memory table for the host of a provider or node cursor.
const void* cursor_memory_ext_vtable();

/// The table of a service that keeps no state in a fold (io, sketch, ops,
/// providers, nodes, index, fs, json, yaml and file formats), shared by the
/// host of a fold and the host of a cursor; null for any other id.
const void* stateless_service(dstd::StringView ext_id);

/// Logs a plugin's line at `level` (a dftu_log_level) tagged with its name.
void log_plugin_line(dstd::StringView plugin, std::uint8_t level,
                     dstd::StringView msg);

/// dftu_svc_ops::register_op with the plugin-name gate applied. Shared with
/// the build-phase host, whose op registration is the same call. The record
/// keeps `library` alive, so a plan that holds the op keeps the plugin loaded.
dftu_status register_plugin_op(::dftu_ctx* ctx, const ::dftu_op_desc* desc,
                               dstd::SharedPtr<PluginLibrary> library);

/// dftu_svc_ops::register_udf. The record keeps `library` alive, so a plan
/// that holds the call keeps the plugin loaded.
dftu_status register_plugin_udf(::dftu_ctx* ctx, const ::dftu_udf_desc* desc,
                                void* self,
                                dstd::SharedPtr<PluginLibrary> library);

/// dftu_svc_ops::register_udaf. The record keeps `library` alive, so a plan
/// that holds the call keeps the plugin loaded.
dftu_status register_plugin_udaf(::dftu_ctx* ctx, const ::dftu_udaf_desc* desc,
                                 void* self,
                                 dstd::SharedPtr<PluginLibrary> library);

/// dftu_svc_task::run, which uses no host state, so the build-phase host
/// serves it too.
dftu_status task_run(::dftu_ctx* ctx, void* h, ::dftu_task* t);

/// dftu_svc_task::test, cancel, retain and release; they use no host state
/// either.
dftu_status task_test(void* h, const ::dftu_task* t);
void task_cancel(void* h, ::dftu_task* t);
void task_retain(void* h, ::dftu_task* t);
void task_release(void* h, ::dftu_task* t);

/// dftu_svc_providers::register_provider behind the plugin-namespace gate
/// (name_in_plugin_namespace), forwarding into the process-lifetime
/// provider_registry. Shared with the build-phase host, whose provider
/// registration is the same call. `plugin` is the name the plugin declares in
/// its dftu_plugin_info.
dftu_status register_plugin_provider(::dftu_ctx* ctx, dstd::StringView plugin,
                                     dstd::StringView name,
                                     const ::dftu_source_vt* vt, void* self,
                                     dstd::SharedPtr<PluginLibrary> library,
                                     dstd::SharedPtr<PluginMemory> memory);

/// dftu_svc_nodes::register_node with the same plugin-name gate, forwarding
/// into the process-lifetime node registry.
dftu_status register_plugin_node(::dftu_ctx* ctx, dstd::StringView name,
                                 const ::dftu_node_vt* vt, void* self,
                                 dstd::SharedPtr<PluginLibrary> library,
                                 dstd::SharedPtr<PluginMemory> memory);

/// dftu_svc_index::register_extension with the same plugin-name gate,
/// forwarding into the process index extension registry.
dftu_status register_plugin_index_extension(
    ::dftu_ctx* ctx, dstd::StringView name, const ::dftu_index_extension* vt,
    void* self, dstd::SharedPtr<PluginLibrary> library);

/// dftu_svc_file_formats::register_format behind the plugin-namespace gate,
/// forwarding into the process-lifetime file format registry. The format keeps
/// `library` alive, so a plan over a file it opened keeps the plugin mapped.
dftu_status register_plugin_file_format(::dftu_ctx* ctx,
                                        dstd::StringView plugin,
                                        dstd::StringView name,
                                        const ::dftu_file_format_vt* vt,
                                        void* self,
                                        dstd::SharedPtr<PluginLibrary> library,
                                        dstd::SharedPtr<PluginMemory> memory);

/// dftu_svc_file_formats::register_sink behind the plugin-namespace gate,
/// forwarding into the process-lifetime sink registry.
dftu_status register_plugin_sink(::dftu_ctx* ctx, dstd::StringView plugin,
                                 dstd::StringView name,
                                 const ::dftu_sink_vt* vt, void* self,
                                 dstd::SharedPtr<PluginLibrary> library);

}  // namespace detail

}  // namespace dftracer::utils::plugins::host

#endif  // DFTRACER_UTILS_PLUGINS_HOST_FOLD_ADAPTER_EXT_H
