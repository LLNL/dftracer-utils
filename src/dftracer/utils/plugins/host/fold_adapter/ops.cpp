// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/c_api_error.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/internal/validate.h>
#include <dftracer/utils/dataframe/op.h>
#include <dftracer/utils/dataframe/udaf_registry.h>
#include <dftracer/utils/dataframe/udf_registry.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/duql/lower.h>
#include <dftracer/utils/plugins/host/fold_adapter/ext.h>
#include <dftracer/utils/plugins/host/plugin_abi.h>
#include <dftracer/utils/plugins/host/reserved_names.h>

#include <cstdint>
#include <utility>

namespace dftracer::utils::plugins::host {
namespace {

dftu_status find_op(::dftu_ctx* ctx, dstd::CStringView name,
                    const ::dftu_op_desc** op) {
    *op = ::dftu_op_find(name.c_str());
    if (*op != nullptr) return DFTU_OK;
    return host_fail(ctx, DFTU_E_NOT_FOUND,
                     dstd::fmt<"no op named '{}'">(name.view()));
}

dftu_status unnamed_op(::dftu_ctx* ctx) {
    return host_fail(ctx, DFTU_E_NOT_FOUND, "no op named '(null)'");
}

dftu_status rejected(::dftu_ctx* ctx, dstd::StringView name,
                     bool may_be_checked = false) {
    // A plugin op whose result failed the check named its own reason; report
    // that instead of the shape mismatch that same null result would mean.
    // Only series and frame runs check, so only they may read the reason.
    if (const dstd::StringView why = dataframe::op_check_error();
        may_be_checked && !why.empty()) {
        const dftu_status status = host_fail(ctx, DFTU_E_INVALID, why);
        dataframe::record_op_check_error({});
        return status;
    }
    return host_fail(
        ctx, DFTU_E_INVALID,
        dstd::fmt<"op '{}' rejected: kind/arity/shape mismatch">(name));
}

// The checks every run entry makes before it runs the op.
dftu_status resolve_op(::dftu_ctx* ctx, dstd::StringView what, const void* out,
                       dstd::StringView name, const ::dftu_op_desc** op) {
    if (out == nullptr)
        return host_fail(ctx, DFTU_E_INVALID,
                         dstd::fmt<"{}: out is NULL">(what));
    if (name.data() == nullptr) return unnamed_op(ctx);
    return find_op(ctx, dstd::CStringView::unchecked(name), op);
}

// `run(op)` gives the result handle, or null when the op rejected its input.
template <class Out, class Run>
dftu_status run_op(::dftu_ctx* ctx, dstd::StringView what,
                   dstd::StringView name, Out** out, bool may_be_checked,
                   Run run) {
    const ::dftu_op_desc* op = nullptr;
    if (const dftu_status found = resolve_op(ctx, what, out, name, &op);
        found < 0)
        return found;
    Out* result = run(op);
    if (result == nullptr) return rejected(ctx, name, may_be_checked);
    *out = result;
    return DFTU_OK;
}

dftu_status host_ops_run(::dftu_ctx* ctx, void*, const char* name,
                         const ::dftu_series* const* in, std::uint32_t n_in,
                         const ::dftu_op_arg* args, ::dftu_series** out) {
    return run_op(ctx, "run", view_of(name), out, true,
                  [&](const ::dftu_op_desc* op) {
                      return ::dftu_op_run(op, in, n_in, args);
                  });
}

dftu_status host_ops_run_aggregate(::dftu_ctx* ctx, void*, const char* name,
                                   const ::dftu_series* const* in,
                                   std::uint32_t n_in,
                                   const ::dftu_op_arg* args,
                                   ::dftu_scalar* out) {
    const ::dftu_op_desc* op = nullptr;
    if (const dftu_status found =
            resolve_op(ctx, "run_aggregate", out, view_of(name), &op);
        found < 0)
        return found;
    if (n_in != 1) return rejected(ctx, name);
    int run_ok = 0;
    const ::dftu_scalar result =
        ::dftu_op_run_aggregate(op, in[0], args, &run_ok);
    if (!run_ok) return rejected(ctx, name);
    *out = result;
    return DFTU_OK;
}

dftu_status host_ops_run_frame(::dftu_ctx* ctx, void*, const char* name,
                               const ::dftu_dataframe* const* frames,
                               std::uint32_t n_in, const ::dftu_op_arg* args,
                               ::dftu_dataframe** out) {
    return run_op(ctx, "run_frame", view_of(name), out, true,
                  [&](const ::dftu_op_desc* op) {
                      return ::dftu_op_run_frame(op, frames, n_in, args);
                  });
}

dftu_status host_ops_run_lazy(::dftu_ctx* ctx, void*, const char* name,
                              const ::dftu_lazyframe* const* in,
                              std::uint32_t n_in, const ::dftu_op_arg* args,
                              ::dftu_lazyframe** out) {
    return run_op(ctx, "run_lazy", view_of(name), out, false,
                  [&](const ::dftu_op_desc* op) {
                      return ::dftu_op_run_lazy(op, in, n_in, args);
                  });
}

const ::dftu_op_desc* host_ops_find(void*, const char* name) {
    return ::dftu_op_find(name);
}

// Registration is a load-time concern: an op registered mid-scan lands after
// settle_order, settle_prune and the planner, so it cannot be ordered, pruned
// or planned, and whether a peer sees it depends on which worker claimed which
// morsel first. Talk to a peer during the scan through ports instead.
template <dstd::FixedString Kind, class Desc, class... Self>
dftu_status host_ops_register(::dftu_ctx* ctx, void*, const Desc* desc,
                              Self...) {
    return refuse_scan_time_register(ctx, Kind.v,
                                     view_of(desc ? desc->name : nullptr));
}

const ::dftu_svc_ops g_ops = {sizeof(::dftu_svc_ops),
                              host_ops_run,
                              host_ops_run_aggregate,
                              host_ops_run_frame,
                              host_ops_find,
                              host_ops_register<"op">,
                              host_ops_run_lazy,
                              host_ops_register<"udf">,
                              host_ops_register<"udaf">};

}  // namespace

dftu_status detail::register_plugin_op(::dftu_ctx* ctx,
                                       const ::dftu_op_desc* desc,
                                       dstd::SharedPtr<PluginLibrary> library) {
    if (desc == nullptr)
        return host_fail(ctx, DFTU_E_INVALID, "register_op: desc is NULL");
    if (desc->name == nullptr || refuse_plugin_op_name(desc->name)) {
        return host_fail(
            ctx, DFTU_E_INVALID,
            dstd::fmt<"op '{}' refused: the bare and 'dftu.' namespaces hold "
                      "the host's built-in ops, so a plugin op must be "
                      "'<plugin>.<name>'">(
                dstd::StringView(desc->name ? desc->name : "(null)")));
    }
    if (!dataframe::register_op(*desc, std::move(library))) {
        return host_fail(
            ctx, DFTU_E_INVALID,
            dstd::fmt<"op '{}' refused: the name is already registered">(
                dstd::StringView(desc->name)));
    }
    return DFTU_OK;
}

// Copies the plugin's descriptor, whose size the plugin may have shorter than
// the host's, and hands the copy to `add`.
template <class Desc, class Add>
dftu_status register_desc(::dftu_ctx* ctx, const Desc* desc, PluginStruct id,
                          dstd::StringView kind, Add add) {
    if (desc == nullptr || desc->name == nullptr)
        return host_fail(
            ctx, DFTU_E_INVALID,
            dstd::fmt<"register_{}: desc or its name is NULL">(kind));
    if (!plugin_struct_fits(id, desc))
        return host_fail(
            ctx, DFTU_E_INVALID,
            dstd::fmt<"{} '{}' refused: struct_size {} is outside [{}, {}]">(
                kind, dstd::StringView(desc->name), desc->struct_size,
                plugin_struct_min_size(id),
                static_cast<std::uint32_t>(sizeof(Desc))));
    auto registered = add(copy_plugin_record(id, desc));
    if (!registered) return host_fail(ctx, registered.error());
    return DFTU_OK;
}

dftu_status detail::register_plugin_udf(
    ::dftu_ctx* ctx, const ::dftu_udf_desc* desc, void* self,
    dstd::SharedPtr<PluginLibrary> library) {
    return register_desc(ctx, desc, PluginStruct::UdfDesc, "udf",
                         [&](const ::dftu_udf_desc& copy) {
                             return dataframe::add_udf(copy, self,
                                                       std::move(library));
                         });
}

dftu_status detail::register_plugin_udaf(
    ::dftu_ctx* ctx, const ::dftu_udaf_desc* desc, void* self,
    dstd::SharedPtr<PluginLibrary> library) {
    return register_desc(ctx, desc, PluginStruct::UdafDesc, "udaf",
                         [&](const ::dftu_udaf_desc& copy) {
                             return dataframe::add_udaf(copy, self,
                                                        std::move(library));
                         });
}

const void* detail::ops_ext_vtable() { return &g_ops; }

}  // namespace dftracer::utils::plugins::host
