// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/op.h>
#include <dftracer/utils/dataframe/query/group_fold.h>
#include <dftracer/utils/dataframe/query/vectorize.h>
#include <dftracer/utils/dstd/base64.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <cmath>
#include <utility>

namespace dftracer::utils::dataframe::query {

namespace {

using dataframe::TypeId;

constexpr double SKETCH_ACCURACY = 0.01;

bool is_signed(TypeId t) {
    return t == TypeId::Int8 || t == TypeId::Int16 || t == TypeId::Int32 ||
           t == TypeId::Int64 || t == TypeId::Uint8 || t == TypeId::Uint16 ||
           t == TypeId::Uint32;
}

bool is_float(TypeId t) {
    return t == TypeId::Float16 || t == TypeId::Float32 || t == TypeId::Float64;
}

// `s` as the one type per kind the fold reads: Int64 (bools too), Uint64,
// Float64 or String; nullopt for a list or object.
dstd::Optional<dataframe::Series> normal(const dataframe::Series& s) {
    const TypeId t = s.type();
    if (t == TypeId::Int64 || t == TypeId::Uint64 || t == TypeId::Float64 ||
        t == TypeId::String)
        return s.share();
    if (is_signed(t) || t == TypeId::Bool) return s.cast(TypeId::Int64);
    if (is_float(t)) return s.cast(TypeId::Float64);
    if (t == TypeId::LargeString) return s.cast(TypeId::String);
    return dstd::nullopt;
}

dataframe::Series as_type(const dataframe::Series& s,
                          const dataframe::DataType& type) {
    if (type.id == TypeId::Unknown || type.id == TypeId::List ||
        type.id == TypeId::Struct || s.type() == type.id)
        return s.share();
    return s.cast(type.id);
}

dataframe::Series empty(const dataframe::DataType& type) {
    if (type.id == TypeId::List) {
        const std::int32_t zero_offset = 0;
        return dataframe::Series::list(
            dstd::Span<const std::int32_t>(&zero_offset, 1),
            empty(type.fields.empty() ? dataframe::scalar(TypeId::String)
                                      : type.fields.front().type));
    }
    return dataframe::Series::nulls(
        type.id == TypeId::Unknown ? TypeId::String : type.id, 0);
}

dstd::Result<dataframe::Series> joined(
    dstd::Span<const dataframe::Series> parts,
    const dataframe::DataType& type) {
    if (parts.empty()) return empty(type);
    if (parts.size() == 1) return parts.front().share();
    dstd::Vector<dataframe::DataFrame> frames(parts.size());
    dstd::Vector<const dataframe::DataFrame*> ptrs;
    const dstd::SharedString value_name{"v"};
    for (std::size_t i = 0; i < parts.size(); ++i) {
        frames[i].names.push_back(value_name);
        frames[i].columns.push_back(parts[i].share());
        ptrs.push_back(&frames[i]);
    }
    dstd::Result<dataframe::DataFrame> all = dataframe::concat(ptrs);
    if (!all) return all.error();
    return std::move(all->columns.front());
}

dftu_op_arg plugin_arg(const dftu_op_desc& op,
                       dstd::Span<const double> params) {
    dftu_op_arg arg{};
    for (std::uint32_t i = 1; i < DFTU_OP_MAX_ARGS; ++i) {
        const dftu_op_tok tok = DFTU_OP_SIG_ARG(op.sig, i);
        if (tok == DFTU_TOK_NONE) break;
        const double v = i - 1 < params.size() ? params[i - 1] : 0;
        switch (tok) {
            case DFTU_TOK_F64:
                arg.args[i].f64 = v;
                break;
            case DFTU_TOK_SCALAR:
                arg.args[i].scalar.kind = DFTU_SCALAR_TAG_F64;
                arg.args[i].scalar.value.d = v;
                break;
            default:
                arg.args[i].i32 = static_cast<std::int32_t>(v);
                break;
        }
    }
    return arg;
}

}  // namespace

// A `by` value in duql's order: bool, then number, then string.
struct GroupFold::Ord {
    std::uint8_t rank = 0;
    bool is_int = false;
    bool is_uint = false;
    std::int64_t i = 0;
    std::uint64_t u = 0;
    double d = 0;
    dstd::String s;

    static int sign(auto a, auto b) { return a < b ? -1 : (b < a ? 1 : 0); }

    int compare(const Ord& o) const {
        if (rank != o.rank) return sign(rank, o.rank);
        if (rank == 3) return s.compare(o.s) < 0 ? -1 : (s == o.s ? 0 : 1);
        if (rank == 1) return sign(i, o.i);
        if (is_int && o.is_int) return sign(i, o.i);
        if (is_uint && o.is_uint) return sign(u, o.u);
        if (is_int && o.is_uint)
            return i < 0 ? -1 : sign(static_cast<std::uint64_t>(i), o.u);
        if (is_uint && o.is_int)
            return o.i < 0 ? 1 : sign(u, static_cast<std::uint64_t>(o.i));
        return sign(d, o.d);
    }

    // Row `r` of the normal() column `c`, which holds bools as Int64 when
    // `boolean`; false when it has no value.
    bool read(const dataframe::Series& c, std::int64_t r, bool boolean) {
        if (c.is_null(r)) return false;
        is_int = is_uint = false;
        switch (c.type()) {
            case TypeId::Int64:
                rank = boolean ? 1 : 2;
                is_int = true;
                i = c.data<std::int64_t>()[r];
                d = static_cast<double>(i);
                return true;
            case TypeId::Uint64:
                rank = 2;
                is_uint = true;
                u = c.data<std::uint64_t>()[r];
                d = static_cast<double>(u);
                return true;
            case TypeId::Float64:
                rank = 2;
                d = c.data<double>()[r];
                return !std::isnan(d);
            case TypeId::String:
                rank = 3;
                s.assign(c.string_at(r));
                return true;
            default:
                return false;
        }
    }
};

static bool text_column(const dataframe::Series& s) {
    return s.type() == dataframe::TypeId::String ||
           s.type() == dataframe::TypeId::LargeString;
}

struct GroupFold::Arg {
    Ord best;
    std::int64_t at = -1;
    bool has = false;
};

GroupFold::GroupFold(dstd::Vector<dataframe::DataType> key_types,
                     dstd::Vector<FoldAgg> aggs)
    : key_types_(std::move(key_types)),
      aggs_(std::move(aggs)),
      key_parts_(key_types_.size()),
      distinct_(aggs_.size()),
      parts_(aggs_.size()),
      part_rows_(aggs_.size(), 0),
      members_(aggs_.size()),
      args_(aggs_.size()),
      sketches_(aggs_.size()) {
    dstd::Vector<dataframe::AggSpec> specs;
    for (std::size_t a = 0; a < aggs_.size(); ++a) {
        if (aggs_[a].op != FoldOp::Engine) continue;
        const dstd::String name = dstd::fmt<"__duql_fold_{}">(a);
        dstd::String spec_name(name.data(), name.size());
        specs.push_back({aggs_[a].engine, aggs_[a].in, std::move(spec_name),
                         aggs_[a].param, -1, dataframe::Interpolation::Linear,
                         dataframe::QuantileForm::PandasGroup, aggs_[a].fn,
                         aggs_[a].args});
    }
    if (!specs.empty()) engine_ = dataframe::agg_new(std::move(specs));
}

GroupFold::~GroupFold() = default;

dstd::Result<void> GroupFold::add(dataframe::DataFrame batch) {
    batch = flat_frame(std::move(batch));
    const std::int64_t n = batch.num_rows();
    if (n == 0) return {};
    const std::size_t n_keys = key_types_.size();
    dstd::Vector<std::int64_t> gid(static_cast<std::size_t>(n));
    dstd::Vector<std::int64_t> fresh;
    dstd::String key;
    const bool str_key = n_keys == 1 && text_column(batch.columns[0]);
    for (std::int64_t r = 0; r < n; ++r) {
        if (str_key) {
            const dataframe::Series& c = batch.columns[0];
            std::int64_t id = -1;
            if (c.is_null(r)) {
                if (null_group_ < 0) {
                    null_group_ = group_count_++;
                    fresh.push_back(r);
                }
                id = null_group_;
            } else {
                dstd::StringView sv;
                if (!c.is_json()) {
                    sv = c.string_at(r);
                } else {
                    key.clear();
                    if (!append_cell_key(key, c, r))
                        return common::make_error(
                            common::ErrorCode::InvalidArgument,
                            dstd::fmt<"group: key '{}' holds a list or "
                                      "object; group by a scalar">(
                                batch.names[0]));
                    const auto text = duql::string_key_text(key);
                    if (text) {
                        sv = *text;
                    } else {
                        auto [it, added] =
                            groups_.try_emplace(key, group_count_);
                        if (added) {
                            ++group_count_;
                            fresh.push_back(r);
                        }
                        id = it->second;
                    }
                }
                if (id < 0) {
                    auto it = str_groups_.find(sv);
                    if (it == str_groups_.end()) {
                        it = str_groups_
                                 .emplace(dstd::String(sv), group_count_++)
                                 .first;
                        fresh.push_back(r);
                    }
                    id = it->second;
                }
            }
            gid[static_cast<std::size_t>(r)] = id;
            continue;
        }
        key.clear();
        for (std::size_t k = 0; k < n_keys; ++k) {
            const dataframe::Series& c = batch.columns[k];
            if (append_cell_key(key, c, r)) continue;
            if (c.is_null(r)) {
                key += '\0';
            } else if (is_float(c.type())) {
                key += '\1';
            } else {
                return common::make_error(
                    common::ErrorCode::InvalidArgument,
                    dstd::fmt<"group: key '{}' holds a list or object; "
                              "group by a scalar">(batch.names[k]));
            }
        }
        auto [it, added] = groups_.try_emplace(key, group_count_);
        if (added) {
            ++group_count_;
            fresh.push_back(r);
        }
        gid[static_cast<std::size_t>(r)] = it->second;
    }
    for (std::size_t k = 0; k < n_keys && !fresh.empty(); ++k)
        key_parts_[k].push_back(
            as_type(batch.columns[k], key_types_[k]).take(fresh));
    const auto groups = static_cast<std::size_t>(group_count_);
    if (engine_) {
        const dataframe::Series g = dataframe::Series::flat_i64(gid.data(), n);
        dstd::Vector<const dataframe::Series*> values;
        for (const auto& c : batch.columns) values.push_back(&c);
        dataframe::agg_set_row_base(*engine_, rows_);
        const dataframe::Series* const g_ptr = &g;
        const dstd::Span<const dataframe::Series* const> key_ptr(&g_ptr, 1);
        if (auto ok = dataframe::agg_accumulate_exact(
                *engine_, key_ptr, values,
                dstd::Span<const dataframe::AggDynInput>{}, n);
            !ok)
            return ok.error();
    }
    for (std::size_t a = 0; a < aggs_.size(); ++a) {
        const FoldAgg& f = aggs_[a];
        if (f.op == FoldOp::Engine) continue;
        const dataframe::Series& in =
            batch.columns[static_cast<std::size_t>(f.in)];
        switch (f.op) {
            case FoldOp::CountDistinct: {
                auto& sets = distinct_[a];
                sets.resize(groups);
                dstd::String v;
                const bool text = text_column(in);
                const bool json = text && in.is_json();
                for (std::int64_t r = 0; r < n; ++r) {
                    Distinct& d = sets[static_cast<std::size_t>(
                        gid[static_cast<std::size_t>(r)])];
                    dstd::StringView sv;
                    if (text && !json) {
                        if (in.is_null(r)) continue;
                        sv = in.string_at(r);
                    } else {
                        v.clear();
                        if (!append_cell_key(v, in, r)) continue;
                        const auto t =
                            text ? duql::string_key_text(v) : dstd::nullopt;
                        if (!t) {
                            d.tagged.insert(v);
                            continue;
                        }
                        sv = *t;
                    }
                    if (d.text.find(sv) == d.text.end())
                        d.text.emplace(dstd::String(sv));
                }
                break;
            }
            case FoldOp::Collect: {
                const auto rows = collect_members(a, in, gid, groups);
                if (rows.empty()) break;
                parts_[a].push_back(
                    as_type(in, f.type.fields.front().type).take(rows));
                part_rows_[a] += static_cast<std::int64_t>(rows.size());
                break;
            }
            case FoldOp::Plugin: {
                const dataframe::DataType want = dataframe::scalar(
                    parts_[a].empty() ? in.type() : parts_[a].front().type());
                const auto rows = collect_members(a, in, gid, groups);
                if (rows.empty()) break;
                parts_[a].push_back(as_type(in, want).take(rows));
                part_rows_[a] += static_cast<std::int64_t>(rows.size());
                break;
            }
            case FoldOp::Argmax:
            case FoldOp::Argmin:
                arg(a, in, batch.columns[static_cast<std::size_t>(f.by)], gid);
                break;
            case FoldOp::Sketch:
            case FoldOp::Merge:
            case FoldOp::MergeQuantile:
                sketches(a, in, gid);
                break;
            case FoldOp::Engine:
                break;
        }
    }
    rows_ += n;
    return {};
}

// Records, per group, the position in the collected column of each non-null
// row of `in`, and returns those rows.
dstd::Vector<std::int64_t> GroupFold::collect_members(
    std::size_t a, const dataframe::Series& in,
    dstd::Span<const std::int64_t> gid, std::size_t groups) {
    auto& members = members_[a];
    members.resize(groups);
    dstd::Vector<std::int64_t> rows;
    for (std::int64_t r = 0; r < in.length(); ++r) {
        if (in.is_null(r)) continue;
        members[static_cast<std::size_t>(gid[static_cast<std::size_t>(r)])]
            .push_back(part_rows_[a] + static_cast<std::int64_t>(rows.size()));
        rows.push_back(r);
    }
    return rows;
}

void GroupFold::arg(std::size_t a, const dataframe::Series& in,
                    const dataframe::Series& by,
                    dstd::Span<const std::int64_t> gid) {
    auto& state = args_[a];
    state.resize(static_cast<std::size_t>(group_count_));
    const auto b = normal(by);
    if (!b) return;
    const bool boolean = by.type() == TypeId::Bool;
    const int want = aggs_[a].op == FoldOp::Argmax ? 1 : -1;
    dstd::Vector<std::int64_t> touched;
    dstd::Vector<std::int64_t> row_of(state.size(), -1);
    Ord o;
    for (std::int64_t r = 0; r < b->length(); ++r) {
        if (!o.read(*b, r, boolean)) continue;
        const auto g =
            static_cast<std::size_t>(gid[static_cast<std::size_t>(r)]);
        Arg& s = state[g];
        if (s.has && o.compare(s.best) != want) continue;
        s.best = o;
        s.has = true;
        if (row_of[g] < 0) touched.push_back(static_cast<std::int64_t>(g));
        row_of[g] = r;
    }
    if (touched.empty()) return;
    dstd::Vector<std::int64_t> rows;
    for (const std::int64_t g : touched) {
        state[static_cast<std::size_t>(g)].at =
            part_rows_[a] + static_cast<std::int64_t>(rows.size());
        rows.push_back(row_of[static_cast<std::size_t>(g)]);
    }
    parts_[a].push_back(as_type(in, aggs_[a].type).take(rows));
    part_rows_[a] += static_cast<std::int64_t>(rows.size());
}

void GroupFold::sketches(std::size_t a, const dataframe::Series& in,
                         dstd::Span<const std::int64_t> gid) {
    auto& state = sketches_[a];
    state.resize(static_cast<std::size_t>(group_count_));
    const std::int64_t n = in.length();
    if (aggs_[a].op == FoldOp::Sketch) {
        const TypeId t = in.type();
        if (!is_signed(t) && !is_float(t) && t != TypeId::Uint64) return;
        const dataframe::Series d = in.cast(TypeId::Float64);
        const double* v = d.data<double>();
        for (std::int64_t r = 0; r < n; ++r) {
            if (d.is_null(r) || std::isnan(v[r])) continue;
            auto& s = state[static_cast<std::size_t>(
                gid[static_cast<std::size_t>(r)])];
            if (!s) s = dstd::make_unique<Sketch>(SKETCH_ACCURACY);
            s->add(v[r]);
        }
        return;
    }
    if (in.type() != TypeId::String) return;
    for (std::int64_t r = 0; r < n; ++r) {
        if (in.is_null(r)) continue;
        const auto bytes = dstd::base64_decode(in.string_at(r));
        if (!bytes) continue;
        Sketch one = Sketch::deserialize(
            reinterpret_cast<const std::uint8_t*>(bytes->data()),
            bytes->size());
        if (one.empty()) continue;
        auto& s =
            state[static_cast<std::size_t>(gid[static_cast<std::size_t>(r)])];
        if (!s) s = dstd::make_unique<Sketch>();
        dataframe::merge_default_accuracy(*s, one);
        if (s->empty()) s.reset();
    }
}

dstd::Result<dataframe::DataFrame> GroupFold::finish(
    dstd::Vector<dstd::String> names) {
    const auto groups = group_count_;
    const auto count = static_cast<std::size_t>(groups);
    dataframe::DataFrame out;
    out.names = dstd::make_shared_strings(names);
    if (groups == 0) {
        for (const auto& t : key_types_) out.columns.push_back(empty(t));
        for (const auto& a : aggs_) out.columns.push_back(empty(a.type));
        return out;
    }
    for (std::size_t k = 0; k < key_types_.size(); ++k) {
        dstd::Result<dataframe::Series> key =
            joined(key_parts_[k], key_types_[k]);
        if (!key) return key.error();
        out.columns.push_back(std::move(*key));
    }
    dstd::Optional<dataframe::DataFrame> engine;
    dstd::Vector<std::int64_t> order;
    if (engine_) {
        engine = dataframe::agg_finalize(
            *engine_, dstd::Vector<dstd::String>{"__duql_gid"});
        if (auto checked = dataframe::agg_check(*engine_); !checked)
            return checked.error();
        order.assign(count, -1);
        const dataframe::Series g = engine->columns.front().cast(TypeId::Int64);
        for (std::int64_t r = 0; r < g.length(); ++r)
            order[static_cast<std::size_t>(g.data<std::int64_t>()[r])] = r;
    }
    std::size_t next_engine = 1;
    for (std::size_t a = 0; a < aggs_.size(); ++a) {
        const FoldAgg& f = aggs_[a];
        switch (f.op) {
            case FoldOp::Engine:
                out.columns.push_back(
                    engine->columns[next_engine++].take(order));
                break;
            case FoldOp::CountDistinct: {
                dstd::Vector<std::int64_t> v(count, 0);
                for (std::size_t g = 0; g < distinct_[a].size(); ++g)
                    v[g] = static_cast<std::int64_t>(
                        distinct_[a][g].text.size() +
                        distinct_[a][g].tagged.size());
                out.columns.push_back(
                    dataframe::Series::flat_i64(v.data(), groups));
                break;
            }
            case FoldOp::Collect: {
                auto& members = members_[a];
                members.resize(count);
                dstd::Vector<std::int32_t> offsets{0};
                dstd::Vector<std::int64_t> rows;
                for (const auto& m : members) {
                    rows.insert(rows.end(), m.begin(), m.end());
                    offsets.push_back(static_cast<std::int32_t>(rows.size()));
                }
                dstd::Result<dataframe::Series> all =
                    joined(parts_[a], f.type.fields.front().type);
                if (!all) return all.error();
                out.columns.push_back(
                    dataframe::Series::list(offsets, all->take(rows)));
                break;
            }
            case FoldOp::Plugin: {
                auto found = dataframe::find_op(f.plugin.c_str());
                if (!found)
                    return common::make_error(
                        common::ErrorCode::InvalidArgument,
                        dstd::fmt<"plugin function '{}' is not registered">(
                            f.plugin));
                const dftu_op_desc* op = found->get();
                const dftu_op_arg arg = plugin_arg(*op, f.params);
                auto& members = members_[a];
                members.resize(count);
                dstd::Vector<std::uint8_t> valid(count, 0);
                dstd::Vector<double> d(count, 0);
                dstd::Vector<std::int64_t> i(count, 0);
                const bool real = f.type.id == TypeId::Float64;
                if (!parts_[a].empty()) {
                    dstd::Result<dataframe::Series> joined_all =
                        joined(parts_[a], f.type);
                    if (!joined_all) return joined_all.error();
                    const dataframe::Series all = std::move(*joined_all);
                    for (std::size_t g = 0; g < count; ++g) {
                        if (members[g].empty()) continue;
                        const dataframe::Series part =
                            all.take(members[g]).materialize();
                        int ok = 0;
                        const dftu_scalar r =
                            dftu_op_run_aggregate(op, part.handle(), &arg, &ok);
                        if (!ok)
                            return common::make_error(
                                common::ErrorCode::InvalidArgument,
                                dstd::fmt<"plugin function '{}' failed on a "
                                          "group; it takes {}">(
                                    f.plugin, dftu_op_signature(op->sig)));
                        valid[g] = true;
                        const bool from_f = r.kind == DFTU_SCALAR_TAG_F64;
                        const bool from_u = r.kind == DFTU_SCALAR_TAG_U64;
                        if (real)
                            d[g] = from_f   ? r.value.d
                                   : from_u ? static_cast<double>(r.value.u)
                                            : static_cast<double>(r.value.i);
                        else
                            i[g] = from_f ? static_cast<std::int64_t>(r.value.d)
                                   : from_u
                                       ? static_cast<std::int64_t>(r.value.u)
                                       : r.value.i;
                    }
                }
                const auto bits = bitmap_of(valid);
                if (real) {
                    out.columns.push_back(dataframe::Series::flat_f64(
                        d.data(), groups, bits.data()));
                } else if (f.type.id == TypeId::Bool) {
                    dstd::Vector<std::uint8_t> truth(count);
                    for (std::size_t g = 0; g < count; ++g)
                        truth[g] = i[g] != 0;
                    const auto packed = bitmap_of(truth);
                    out.columns.push_back(dataframe::Series::flat(
                        TypeId::Bool, packed.data(), groups, bits.data()));
                } else {
                    out.columns.push_back(dataframe::Series::flat_i64(
                        i.data(), groups, bits.data()));
                }
                break;
            }
            case FoldOp::Argmax:
            case FoldOp::Argmin: {
                dstd::Vector<std::int64_t> rows(count, -1);
                for (std::size_t g = 0; g < args_[a].size(); ++g)
                    rows[g] = args_[a][g].at;
                dstd::Result<dataframe::Series> all = joined(parts_[a], f.type);
                if (!all) return all.error();
                out.columns.push_back(all->take(rows));
                break;
            }
            case FoldOp::Sketch:
            case FoldOp::Merge:
            case FoldOp::MergeQuantile: {
                auto& state = sketches_[a];
                state.resize(count);
                dstd::Vector<std::uint8_t> valid(count, 0);
                if (f.op == FoldOp::MergeQuantile) {
                    dstd::Vector<double> v(count, 0);
                    for (std::size_t g = 0; g < count; ++g) {
                        if (!state[g]) continue;
                        v[g] = std::clamp(state[g]->quantile(f.param),
                                          state[g]->min(), state[g]->max());
                        valid[g] = true;
                    }
                    const auto bits = bitmap_of(valid);
                    out.columns.push_back(dataframe::Series::flat_f64(
                        v.data(), groups, bits.data()));
                    break;
                }
                dstd::Vector<dstd::String> text(count);
                dstd::Vector<std::uint8_t> buf;
                for (std::size_t g = 0; g < count; ++g) {
                    if (!state[g]) continue;
                    buf.clear();
                    state[g]->serialize_into(buf);
                    text[g] = dstd::base64_encode(buf.data(), buf.size());
                    valid[g] = true;
                }
                const dstd::Vector<dstd::StringView> views(text.begin(),
                                                           text.end());
                const auto bits = bitmap_of(valid);
                out.columns.push_back(
                    dataframe::Series::strings(views, bits.data()));
                break;
            }
        }
    }
    return out;
}

}  // namespace dftracer::utils::dataframe::query
