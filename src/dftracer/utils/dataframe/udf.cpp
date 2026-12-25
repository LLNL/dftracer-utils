// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/c_api_error.h>
#include <dftracer/utils/dataframe/function_registry.h>
#include <dftracer/utils/dataframe/internal/validate.h>
#include <dftracer/utils/dataframe/op.h>
#include <dftracer/utils/dataframe/udaf_registry.h>
#include <dftracer/utils/dataframe/udf.h>
#include <dftracer/utils/dataframe/udf_registry.h>
#include <dftracer/utils/dataframe/udf_support.h>
#include <dftracer/utils/dstd/ascii.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/lower.h>

#include <cstdint>
#include <utility>

namespace dftracer::utils::dataframe {
namespace {

thread_local coro::CancelView t_cancel;

bool is_name_part(dstd::StringView part) {
    if (part.empty() || dstd::is_ascii_digit(part.front())) return false;
    for (const char c : part)
        if (!dstd::is_ascii_alnum(c) && c != '_') return false;
    return true;
}

dstd::Unexpected<dstd::Error> invalid(dstd::StringView what) {
    return dstd::Unexpected(
        dstd::Error(dstd::Condition::InvalidArgument, what));
}

// Null where an argument is null: `out` is picked per row from itself or an
// all-null column by the AND of the arguments' valid masks.
dstd::Result<Series> mask_nulls(const UdfRecord& udf, Series out,
                                dstd::Span<const Series* const> args,
                                std::int64_t rows) {
    Series valid;
    for (const Series* arg : args) {
        if (arg->null_count() == 0) continue;
        Series mask = arg->valid_mask();
        valid = valid.valid() ? valid.logical_and(mask) : std::move(mask);
    }
    if (!valid.valid()) return out;
    Series nulls = Series::nulls(out.type(), rows);
    Series masked = out.where(valid, nulls);
    if (!masked.valid())
        return dstd::Unexpected(dstd::Error::from_format<
                                "udf '{}' result of type {} cannot be nulled">(
            dstd::Condition::Unsupported, udf.name(), type_name(out.type())));
    return masked;
}

dftu_status set_error(dftu_ctx* c, dftu_status code, const char* msg,
                      std::uint32_t len) {
    auto* self = static_cast<CallContext*>(c->h);
    if (msg != nullptr) self->set_message(dstd::StringView(msg, len));
    return code;
}

dftu_status check(dftu_ctx*) {
    return t_cancel.requested() ? DFTU_E_CANCELLED : DFTU_OK;
}

const dftu_ctx_vt CALL_VT = {sizeof(dftu_ctx_vt), &set_error, &check, nullptr};

}  // namespace

CallContext::CallContext() noexcept
    : ctx_{sizeof(dftu_ctx), 0, &CALL_VT, this} {}

bool is_function_name(dstd::StringView name) {
    std::size_t from = 0;
    for (;;) {
        const std::size_t dot = name.find('.', from);
        const dstd::StringView part = name.substr(
            from, dot == dstd::StringView::npos ? dstd::StringView::npos
                                                : dot - from);
        if (!is_name_part(part)) return false;
        if (dot == dstd::StringView::npos) return true;
        from = dot + 1;
    }
}

bool takes_type(TypeId id) {
    switch (id) {
        case TypeId::Bool:
        case TypeId::Int8:
        case TypeId::Int16:
        case TypeId::Int32:
        case TypeId::Int64:
        case TypeId::Uint8:
        case TypeId::Uint16:
        case TypeId::Uint32:
        case TypeId::Uint64:
        case TypeId::Float32:
        case TypeId::Float64:
        case TypeId::String:
        case TypeId::Binary:
            return true;
        default:
            return false;
    }
}

dstd::Error call_error(dstd::StringView kind, dstd::StringView name,
                       dstd::StringView step, dftu_status status,
                       const CallContext& ctx) {
    const dstd::Condition condition = common::to_condition(status);
    if (!ctx.message().empty())
        return dstd::Error::from_format<"{} '{}' {}: {}">(condition, kind, name,
                                                          step, ctx.message());
    return dstd::Error::from_format<"{} '{}' {} failed">(condition, kind, name,
                                                         step);
}

dstd::Result<Series> checked_result(dstd::StringView kind,
                                    dstd::StringView name,
                                    dstd::StringView step, dftu_status status,
                                    const CallContext& ctx,
                                    dftu_series* produced, std::int64_t rows,
                                    TypeId result) {
    Series out(produced);
    if (status < 0)
        return dstd::Unexpected(call_error(kind, name, step, status, ctx));
    if (!out.valid())
        return dstd::Unexpected(
            dstd::Error::from_format<"{} '{}' {} returned no column">(
                dstd::Condition::Internal, kind, name, step));
    if (out.length() != rows || out.type() != result)
        return dstd::Unexpected(dstd::Error::from_format<
                                "{} '{}' {} returned {} rows of {}, not {} "
                                "rows of {}">(
            dstd::Condition::Internal, kind, name, step, out.length(),
            type_name(out.type()), rows, type_name(result)));
    if (auto checked = validate_if_checking(out); !checked)
        return dstd::Unexpected(
            dstd::Error::from_format<"{} '{}' {} returned a broken column: "
                                     "{}">(dstd::Condition::Internal, kind,
                                           name, step,
                                           checked.error().message()));
    return out;
}

dstd::Result<BoundCall> call_bind(
    dstd::StringView kind, dstd::StringView name, std::int32_t min_args,
    std::int32_t max_args, void* self, decltype(dftu_udf_desc::bind) bind,
    decltype(dftu_udf_desc::free_bound) free_bound,
    dstd::Span<const DataType> args,
    dstd::Span<const dftu_scalar* const> consts, bool pad_consts) {
    const auto n = static_cast<std::int64_t>(args.size());
    if (n < min_args || n > max_args)
        return dstd::Unexpected(
            dstd::Error::from_format<"'{}' takes {} to {} arguments, got {}">(
                dstd::Condition::InvalidArgument, name, min_args, max_args, n));
    dstd::Vector<dftu_type_info> types;
    dstd::Vector<const dftu_scalar*> no_consts;
    types.reserve(args.size());
    for (std::size_t i = 0; i < args.size(); ++i) {
        if (!takes_type(args[i].id))
            return dstd::Unexpected(
                dstd::Error::from_format<
                    "'{}' argument {} is {}, which a {} does not take">(
                    dstd::Condition::InvalidArgument, name, i + 1,
                    type_name(args[i].id), kind));
        types.push_back(
            {sizeof(dftu_type_info), static_cast<dftu_dtype>(args[i].id)});
    }
    if (pad_consts) {
        if (consts.empty())
            no_consts.resize(args.size(), nullptr);
        else if (consts.size() != args.size())
            return dstd::Unexpected(dstd::Error::from_format<
                                    "{} '{}' bound with {} constants for {} "
                                    "arguments">(dstd::Condition::Internal,
                                                 kind, name, consts.size(),
                                                 args.size()));
    }
    CallContext ctx;
    dftu_type_info out{sizeof(dftu_type_info), DFTU_TYPE_UNKNOWN};
    void* bound = nullptr;
    const dftu_status status = bind(
        ctx.get(), self, types.data(), static_cast<std::uint32_t>(types.size()),
        consts.empty() && pad_consts ? no_consts.data() : consts.data(), &out,
        &bound);
    if (status < 0)
        return dstd::Unexpected(call_error(kind, name, "bind", status, ctx));
    const auto result_id = static_cast<TypeId>(out.id);
    if (!takes_type(result_id)) {
        if (bound != nullptr && free_bound != nullptr) free_bound(bound);
        return dstd::Unexpected(
            dstd::Error::from_format<
                "{} '{}' bind chose result type {}, which a {} does not give">(
                dstd::Condition::InvalidArgument, kind, name,
                static_cast<std::int32_t>(out.id), kind));
    }
    return BoundCall{bound, scalar(result_id),
                     static_cast<std::uint32_t>(types.size())};
}

dstd::Result<UdfBinding> bind_udf(dstd::SharedPtr<const UdfRecord> udf,
                                  dstd::Span<const DataType> args,
                                  dstd::Span<const dftu_scalar* const> consts) {
    const UdfRecord& u = *udf;
    auto called =
        call_bind("udf", u.name(), u.min_args(), u.max_args(), u.self(),
                  u.desc().bind, u.desc().free_bound, args, consts, false);
    if (!called) return dstd::Unexpected(std::move(called.error()));
    return UdfBinding(std::move(udf), called->bound, std::move(called->result),
                      called->arg_count);
}

dstd::Result<Series> UdfBinding::run(dstd::Span<const Series* const> args,
                                     std::int64_t rows) const {
    const UdfRecord& u = udf();
    if (args.size() != arg_count())
        return dstd::Unexpected(
            dstd::Error::from_format<"udf '{}' bound for {} arguments got {}">(
                dstd::Condition::Internal, u.name(), arg_count(), args.size()));
    if (t_cancel.requested())
        return dstd::Unexpected(dstd::Error::from_format<"udf '{}' cancelled">(
            dstd::Condition::Cancelled, u.name()));
    dstd::Vector<Series> flat;
    dstd::Vector<const dftu_series*> handles;
    flat.reserve(args.size());
    handles.reserve(args.size());
    for (const Series* arg : args) {
        flat.push_back(arg->materialize());
        handles.push_back(flat.back().handle());
    }
    CallContext ctx;
    dftu_series* produced = nullptr;
    const dftu_status status =
        u.desc().exec(ctx.get(), bound(), handles.data(),
                      static_cast<std::uint32_t>(handles.size()),
                      static_cast<std::uint64_t>(rows), &produced);
    auto checked = checked_result("udf", u.name(), "exec", status, ctx,
                                  produced, rows, result_type().id);
    if (!checked) return checked.error();
    Series out = std::move(*checked);
    if (u.is_null_aware()) return out;
    return mask_nulls(u, std::move(out), args, rows);
}

dstd::Result<void> add_udf(const dftu_udf_desc& desc, void* self,
                           dstd::SharedPtr<const void> keep_alive) {
    if (desc.name == nullptr || !is_function_name(desc.name))
        return invalid(
            "a udf name is letters, digits and '_', with '.' between parts");
    if (duql::is_builtin_function(desc.name))
        return dstd::Unexpected(dstd::Error::from_format<
                                "udf '{}' refused: the name is a built-in duql "
                                "function">(dstd::Condition::InvalidArgument,
                                            dstd::StringView(desc.name)));
    if (desc.bind == nullptr || desc.exec == nullptr)
        return dstd::Unexpected(
            dstd::Error::from_format<"udf '{}' needs bind and exec">(
                dstd::Condition::InvalidArgument, dstd::StringView(desc.name)));
    if (desc.min_args < 0 || desc.max_args < desc.min_args)
        return dstd::Unexpected(dstd::Error::from_format<
                                "udf '{}' argument counts {}..{} do not fit">(
            dstd::Condition::InvalidArgument, dstd::StringView(desc.name),
            desc.min_args, desc.max_args));
    if ((desc.flags & ~static_cast<std::uint32_t>(DFTU_FN_VOLATILE |
                                                  DFTU_FN_NULL_AWARE)) != 0)
        return dstd::Unexpected(
            dstd::Error::from_format<"udf '{}' has an unknown flag">(
                dstd::Condition::Unsupported, dstd::StringView(desc.name)));
    if (find_udaf(desc.name) != nullptr)
        return dstd::Unexpected(
            dstd::Error::from_format<"udf '{}' refused: the name is a udaf">(
                dstd::Condition::InvalidArgument, dstd::StringView(desc.name)));
    auto record =
        dstd::make_shared<const UdfRecord>(desc, self, std::move(keep_alive));
    if (!RecordList<UdfRecord>::add(record))
        return dstd::Unexpected(
            dstd::Error::from_format<"udf '{}' is already registered">(
                dstd::Condition::InvalidArgument, record->name()));
    // The op registry lists the UDF so dftu_op_find sees the name. The op has
    // no function: a UDF runs through duql and expressions, which bind it.
    const dftu_op_desc op{record->name().data(),
                          DFTU_OP_SIG(SERIES, SERIES, NONE, NONE), nullptr};
    if (!register_op(op, dstd::SharedPtr<const void>(record))) {
        const auto removed = RecordList<UdfRecord>::take(
            [&](const UdfRecord& held) { return &held == record.get(); });
        return dstd::Unexpected(
            dstd::Error::from_format<"udf '{}' clashes with an op of the same "
                                     "name">(dstd::Condition::InvalidArgument,
                                             record->name()));
    }
    return {};
}

dstd::SharedPtr<const UdfRecord> find_udf(dstd::StringView name) {
    return RecordList<UdfRecord>::find(name);
}

dstd::Vector<dstd::String> udf_names() {
    return RecordList<UdfRecord>::names();
}

bool unregister_udf(dstd::StringView name) {
    const auto removed = RecordList<UdfRecord>::take(
        [&](const UdfRecord& held) { return held.name() == name; });
    if (removed == nullptr) return false;
    dftu_op_unregister(removed->name().data());
    return true;
}

template <>
void detail::FunctionHandle<Udf>::unregister(dstd::StringView name) {
    unregister_udf(name);
}

dstd::Result<Udf> make_udf(const dftu_udf_desc& desc, void* self) {
    auto added = add_udf(desc, self, nullptr);
    if (!added) return dstd::Unexpected(std::move(added.error()));
    auto record = find_udf(desc.name);
    return Udf(dstd::String(desc.name),
               dstd::SharedPtr<const void>(std::move(record)), true);
}

Expr Udf::operator()(dstd::Span<const Expr> args) const {
    return udf_call_expr(std::static_pointer_cast<const UdfRecord>(
                             dstd::SharedPtr<const void>(record_)),
                         args);
}

dstd::Result<Udf> udf(dstd::StringView name) {
    auto record = find_udf(name);
    if (!record)
        return dstd::Unexpected(dstd::Error::from_format<"no udf named '{}'">(
            dstd::Condition::NotFound, name));
    return Udf(dstd::String(name),
               dstd::SharedPtr<const void>(std::move(record)), false);
}

coro::CancelView udf_cancel() noexcept { return t_cancel; }

UdfCancelScope::UdfCancelScope(coro::CancelView cancel) noexcept
    : previous_(t_cancel) {
    t_cancel = cancel;
}

UdfCancelScope::~UdfCancelScope() { t_cancel = previous_; }

}  // namespace dftracer::utils::dataframe
