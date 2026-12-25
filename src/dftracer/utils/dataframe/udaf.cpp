// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/function_registry.h>
#include <dftracer/utils/dataframe/udaf.h>
#include <dftracer/utils/dataframe/udaf_registry.h>
#include <dftracer/utils/dataframe/udf_registry.h>
#include <dftracer/utils/dataframe/udf_support.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/lower.h>

#include <cstdint>
#include <utility>

namespace dftracer::utils::dataframe {
namespace {

constexpr std::uint32_t KNOWN_FLAGS =
    DFTU_AGG_STATE_POD | DFTU_AGG_PARALLEL_SAFE | DFTU_AGG_HAS_RETRACT |
    DFTU_AGG_NULL_AWARE;
constexpr std::uint32_t MAX_STATE_ALIGN = 64;

dstd::Unexpected<dstd::Error> refused(dstd::StringView name,
                                      dstd::StringView why) {
    return dstd::Unexpected(dstd::Error::from_format<"udaf '{}' refused: {}">(
        dstd::Condition::InvalidArgument, name, why));
}

// The reason `desc` cannot register, or empty.
dstd::StringView misfit(const dftu_udaf_desc& d) {
    if (d.bind == nullptr || d.init == nullptr || d.update == nullptr ||
        d.combine == nullptr || d.finalize == nullptr)
        return "it needs bind, init, update, combine and finalize";
    if (d.min_args < 0 || d.max_args < d.min_args)
        return "the argument counts do not fit";
    if ((d.flags & ~KNOWN_FLAGS) != 0) return "it has an unknown flag";
    if (d.state_size == 0) return "state_size is 0";
    if (d.state_align == 0 || d.state_align > MAX_STATE_ALIGN ||
        (d.state_align & (d.state_align - 1)) != 0)
        return "state_align is not a power of two up to 64";
    if ((d.flags & DFTU_AGG_STATE_POD) == 0) {
        if (d.destroy == nullptr)
            return "a state that is not DFTU_AGG_STATE_POD needs destroy";
        if (d.serialize == nullptr || d.deserialize == nullptr)
            return "a state that is not DFTU_AGG_STATE_POD needs serialize and "
                   "deserialize";
    }
    if ((d.flags & DFTU_AGG_HAS_RETRACT) != 0 &&
        (d.retract == nullptr || d.value == nullptr))
        return "DFTU_AGG_HAS_RETRACT needs retract and value";
    return {};
}

}  // namespace

dstd::Result<UdafBinding> bind_udaf(
    dstd::SharedPtr<const UdafRecord> udaf, dstd::Span<const DataType> args,
    dstd::Span<const dftu_scalar* const> consts) {
    const UdafRecord& u = *udaf;
    auto called = call_bind("udaf", u.name(), u.desc().min_args,
                            u.desc().max_args, u.self(), u.desc().bind,
                            u.desc().free_bound, args, consts, true);
    if (!called) return dstd::Unexpected(std::move(called.error()));
    return UdafBinding(std::move(udaf), called->bound,
                       std::move(called->result), called->arg_count);
}

DataType udaf_result_type(dstd::StringView name,
                          dstd::Span<const DataType> args) {
    dstd::SharedPtr<const UdafRecord> record = find_udaf(name);
    if (!record) return scalar(TypeId::Unknown);
    dstd::Result<UdafBinding> bound = bind_udaf(std::move(record), args, {});
    return bound ? bound->result_type() : scalar(TypeId::Unknown);
}

dstd::Result<void> add_udaf(const dftu_udaf_desc& desc, void* self,
                            dstd::SharedPtr<const void> keep_alive) {
    if (desc.name == nullptr || !is_function_name(desc.name))
        return dstd::Unexpected(dstd::Error(
            dstd::Condition::InvalidArgument,
            "a udaf name is letters, digits and '_', with '.' between parts"));
    const dstd::StringView name(desc.name);
    if (duql::is_builtin_function(name))
        return refused(name,
                       "the name is a built-in duql function or "
                       "aggregate");
    if (find_udf(name) != nullptr) return refused(name, "the name is a udf");
    if (dftu_op_find(desc.name) != nullptr)
        return refused(name, "the name is an op");
    if (const dstd::StringView why = misfit(desc); !why.empty())
        return refused(name, why);
    auto record =
        dstd::make_shared<const UdafRecord>(desc, self, std::move(keep_alive));
    if (!RecordList<UdafRecord>::add(record))
        return dstd::Unexpected(
            dstd::Error::from_format<"udaf '{}' is already registered">(
                dstd::Condition::InvalidArgument, record->name()));
    return {};
}

dstd::SharedPtr<const UdafRecord> find_udaf(dstd::StringView name) {
    return RecordList<UdafRecord>::find(name);
}

dstd::Vector<dstd::String> udaf_names() {
    return RecordList<UdafRecord>::names();
}

bool unregister_udaf(dstd::StringView name) {
    return RecordList<UdafRecord>::take([&](const UdafRecord& held) {
               return held.name() == name;
           }) != nullptr;
}

template <>
void detail::FunctionHandle<Udaf>::unregister(dstd::StringView name) {
    unregister_udaf(name);
}

dstd::Result<Udaf> make_udaf(const dftu_udaf_desc& desc, void* self) {
    auto added = add_udaf(desc, self, nullptr);
    if (!added) return dstd::Unexpected(std::move(added.error()));
    auto record = find_udaf(desc.name);
    return Udaf(dstd::String(desc.name),
                dstd::SharedPtr<const void>(std::move(record)), true);
}

dstd::Result<Udaf> udaf(dstd::StringView name) {
    auto record = find_udaf(name);
    if (!record)
        return dstd::Unexpected(dstd::Error::from_format<"no udaf named '{}'">(
            dstd::Condition::NotFound, name));
    return Udaf(dstd::String(name),
                dstd::SharedPtr<const void>(std::move(record)), false);
}

}  // namespace dftracer::utils::dataframe
