// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/c_api_error.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/dataframe_handle.h>
#include <dftracer/utils/dataframe/internal/expr_handle.h>
#include <dftracer/utils/dataframe/internal/lazyframe_handle.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/udaf_registry.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/internal/duql_handle.h>
#include <dftracer/utils/runtime/runtime.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <optional>

namespace {
std::atomic<std::uint64_t> g_next_frame_serial{1};
}

// The opaque dftu_dataframe handle owns a C++ DataFrame. `serial` is unique
// per handle for the process, so a cache keyed on it survives address reuse.
// Frames do not change after they are wrapped, which keeps such a cache true.
struct dftu_dataframe : dftracer::utils::dstd::HeapObject {
    dftracer::utils::dataframe::DataFrame df;
    std::uint64_t serial;

    explicit dftu_dataframe(dftracer::utils::dataframe::DataFrame&& d)
        : df(std::move(d)),
          serial(g_next_frame_serial.fetch_add(1, std::memory_order_relaxed)) {}
};

// The opaque dftu_lazyframe handle owns a C++ LazyFrame.
struct dftu_lazyframe : dftracer::utils::dstd::HeapObject {
    dftracer::utils::dataframe::LazyFrame lf;
};

namespace dftracer::utils::dataframe {
LazyFrame& lazyframe_handle_unwrap(dftu_lazyframe* h) { return h->lf; }
dftu_lazyframe* lazyframe_handle_wrap(LazyFrame&& lf) {
    return new dftu_lazyframe{{}, std::move(lf)};
}
dftu_dataframe* dataframe_handle_wrap(DataFrame&& df) {
    return new dftu_dataframe(std::move(df));
}
DataFrame dataframe_handle_take(dftu_dataframe* h) {
    DataFrame df = std::move(h->df);
    delete h;
    return df;
}
const DataFrame& dataframe_handle_view(const dftu_dataframe* h) {
    return h->df;
}
std::uint64_t dataframe_handle_serial(const dftu_dataframe* h) {
    return h->serial;
}
}  // namespace dftracer::utils::dataframe

namespace {
using dftracer::utils::dataframe::DataFrame;
using dftracer::utils::dataframe::GroupAgg;
using dftracer::utils::dataframe::LazyFrame;
using dftracer::utils::dataframe::Series;

dftu_dataframe* wrap(DataFrame&& df) {
    return new dftu_dataframe(std::move(df));
}

dftu_dataframe* wrap(dftracer::utils::dstd::Result<DataFrame>&& df) {
    return df ? wrap(std::move(*df)) : nullptr;
}

dftu_series* release_or_null(dftracer::utils::dstd::Result<Series>&& s) {
    return s ? s->release() : nullptr;
}

dftu_lazyframe* wrap_lazy(LazyFrame&& lf) {
    if (!lf.status()) return nullptr;
    return new dftu_lazyframe{{}, std::move(lf)};
}

dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> key_names(
    const char* const* keys, std::int32_t n) {
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> ks;
    ks.reserve(static_cast<std::size_t>(n));
    for (std::int32_t i = 0; i < n; ++i) ks.emplace_back(keys[i]);
    return ks;
}

// As key_names, false when a name is null.
bool key_names_checked(
    const char* const* names, std::int32_t n,
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String>& out) {
    out.reserve(static_cast<std::size_t>(n));
    for (std::int32_t i = 0; i < n; ++i) {
        if (!names[i]) return false;
        out.emplace_back(names[i]);
    }
    return true;
}

// The GroupAgg of one dftu_group_agg. A name that is no built-in aggregate
// resolves to the registered UDAF of that name, which takes `column` as its one
// argument (none when `column` is empty). False for a name that is neither.
bool to_group_agg(const dftu_group_agg& in, GroupAgg& out) {
    using dftracer::utils::dataframe::Agg;
    const char* name = in.op ? in.op : "";
    const auto op = dftracer::utils::dataframe::agg_from_string(name);
    if (op && *op == Agg::Udaf) return false;
    if (op) {
        out.op = *op;
    } else {
        if (!dftracer::utils::dataframe::find_udaf(name)) return false;
        out.op = Agg::Udaf;
        out.fn = name;
    }
    out.column = in.column ? in.column : "";
    out.out = in.out ? in.out : "";
    return true;
}

bool to_group_aggs(const dftu_group_agg* aggs, std::int32_t n,
                   dftracer::utils::dstd::Vector<GroupAgg>& out) {
    out.reserve(static_cast<std::size_t>(n));
    for (std::int32_t i = 0; i < n; ++i) {
        GroupAgg a;
        if (!to_group_agg(aggs[i], a)) return false;
        out.push_back(std::move(a));
    }
    return true;
}

bool group_transform_args_ok(std::int32_t kind, std::int32_t rank_method) {
    return kind >= DFTU_GROUPWISE_CUMSUM && kind <= DFTU_GROUPWISE_CUMPROD &&
           rank_method >= DFTU_RANK_AVERAGE && rank_method <= DFTU_RANK_MAX;
}

// Run `fn(borrowed)` with a non-owning Series over `h`, without freeing `h`.
template <class Fn>
auto with_borrowed(const dftu_series* h, Fn&& fn) {
    struct Borrowed {
        Series s;
        ~Borrowed() { s.release(); }
    } b{Series{const_cast<dftu_series*>(h)}};
    return fn(b.s);
}

// A dftu_agg_op code as the Agg it names, when it is one reduce() runs.
dftracer::utils::dstd::Optional<dftracer::utils::dataframe::Agg> reduce_agg_of(
    std::int32_t code) {
    using dftracer::utils::dataframe::Agg;
    dftracer::utils::dstd::Optional<Agg> agg;
    switch (code) {
#define DFTU_AGG_OP(id, c, str) \
    case c:                     \
        agg = Agg::id;          \
        break;

#include <dftracer/utils/dataframe/agg_ops.def>
#undef DFTU_AGG_OP
    }
    if (agg && !dftracer::utils::dataframe::reduce_broadcasts(*agg))
        return dftracer::utils::dstd::nullopt;
    return agg;
}
}  // namespace

extern "C" {

dftu_dataframe* dftu_dataframe_new(const char* const* names,
                                   dftu_series* const* columns,
                                   std::int32_t n) {
    if (n < 0 || (n > 0 && (!names || !columns))) return nullptr;
    DataFrame df;
    df.names.reserve(static_cast<std::size_t>(n));
    df.columns.reserve(static_cast<std::size_t>(n));
    for (std::int32_t i = 0; i < n; ++i) {
        df.names.emplace_back(names[i]);
        df.columns.emplace_back(Series{columns[i]});  // takes ownership
    }
    return wrap(std::move(df));
}

void dftu_dataframe_free(dftu_dataframe* df) { delete df; }

std::int64_t dftu_dataframe_num_rows(const dftu_dataframe* df) {
    return df ? df->df.num_rows() : 0;
}
std::int32_t dftu_dataframe_num_columns(const dftu_dataframe* df) {
    return df ? static_cast<std::int32_t>(df->df.num_columns()) : 0;
}
const char* dftu_dataframe_column_name(const dftu_dataframe* df,
                                       std::int32_t i) {
    if (!df || i < 0 || static_cast<std::size_t>(i) >= df->df.names.size())
        return nullptr;
    return df->df.names[static_cast<std::size_t>(i)].c_str();
}
dftu_series* dftu_dataframe_column(const dftu_dataframe* df, const char* name) {
    if (!df || !name) return nullptr;
    Series col = df->df.column(name);
    return col.valid() ? col.release() : nullptr;
}

const dftu_series* dftu_dataframe_column_at(const dftu_dataframe* df,
                                            std::int32_t i) {
    if (!df || i < 0 || static_cast<std::size_t>(i) >= df->df.columns.size())
        return nullptr;
    return df->df.columns[static_cast<std::size_t>(i)].handle();
}

std::int32_t dftu_frame_index_count(const dftu_dataframe* frame) {
    return frame ? static_cast<std::int32_t>(frame->df.index_names().size())
                 : 0;
}

std::int32_t dftu_frame_index_name(const dftu_dataframe* frame, std::int32_t i,
                                   const char** ptr, std::size_t* len) {
    if (!frame || !ptr || i < 0) return -1;
    const auto names = frame->df.index_names();
    if (static_cast<std::size_t>(i) >= names.size()) return -1;
    const auto& name = names[static_cast<std::size_t>(i)];
    *ptr = name.c_str();
    if (len) *len = name.size();
    return 0;
}

std::int32_t dftu_frame_with_index(const dftu_dataframe* frame,
                                   const char* const* names,
                                   const std::size_t* lens, std::int32_t n,
                                   dftu_dataframe** out) {
    if (out) *out = nullptr;
    if (!frame || !out || n < 0 || (n > 0 && (!names || !lens)))
        return DFTU_FRAME_INDEX_BAD_ARGUMENT;
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::StringView> views;
    views.reserve(static_cast<std::size_t>(n));
    for (std::int32_t i = 0; i < n; ++i) {
        if (!names[i]) return DFTU_FRAME_INDEX_BAD_ARGUMENT;
        views.emplace_back(names[i], lens[i]);
    }
    auto indexed = frame->df.with_index(views);
    if (!indexed)
        return dftracer::utils::common::errorcode_of(indexed.error()) ==
                       dftracer::utils::common::ErrorCode::NotFound
                   ? DFTU_FRAME_INDEX_NOT_FOUND
                   : DFTU_FRAME_INDEX_INVALID;
    *out = wrap(std::move(*indexed));
    return DFTU_FRAME_INDEX_OK;
}

dftu_dataframe* dftu_dataframe_take(const dftu_dataframe* df,
                                    const std::int64_t* idx, std::int64_t n) {
    if (!df) return nullptr;
    dftracer::utils::dstd::Vector<std::int64_t> v(idx, idx + n);
    return wrap(df->df.take(v));
}
dftu_dataframe* dftu_dataframe_filter(const dftu_dataframe* df,
                                      const dftu_series* mask) {
    if (!df || !mask) return nullptr;
    return with_borrowed(mask, [&](const Series& m) -> dftu_dataframe* {
        if (m.type() != dftracer::utils::dataframe::TypeId::Bool) {
            DFTRACER_UTILS_LOG_ERROR(
                "dftu_dataframe_filter: the mask must be a Bool Series, not {}",
                dftracer::utils::dataframe::type_name(m.type()));
            return nullptr;
        }
        if (m.length() != df->df.num_rows()) {
            DFTRACER_UTILS_LOG_ERROR(
                "dftu_dataframe_filter: the mask has {} flags for {} rows",
                m.length(), df->df.num_rows());
            return nullptr;
        }
        return wrap(df->df.filter(m));
    });
}
dftu_dataframe* dftu_dataframe_slice(const dftu_dataframe* df,
                                     std::int64_t offset, std::int64_t len) {
    return df ? wrap(df->df.slice(offset, len)) : nullptr;
}
dftu_dataframe* dftu_dataframe_head(const dftu_dataframe* df, std::int64_t n) {
    return df ? wrap(df->df.head(n)) : nullptr;
}
dftu_dataframe* dftu_dataframe_sort_by(const dftu_dataframe* df,
                                       const char* name,
                                       std::int32_t descending) {
    return dftu_dataframe_sort_by_nulls(df, name, descending, 1);
}
dftu_dataframe* dftu_dataframe_sort_by_nulls(const dftu_dataframe* df,
                                             const char* name,
                                             std::int32_t descending,
                                             std::int32_t nulls_last) {
    if (!df || !name) return nullptr;
    return wrap(df->df.sort_by(name, descending != 0, nulls_last != 0));
}
dftu_dataframe* dftu_dataframe_topk(const dftu_dataframe* df, const char* name,
                                    std::int64_t k, std::int32_t largest) {
    return df ? wrap(df->df.topk(name, k, largest != 0)) : nullptr;
}

dftu_dataframe* dftu_dataframe_select(const dftu_dataframe* df,
                                      const char* const* names,
                                      std::int32_t n) {
    if (!df) return nullptr;
    auto cols = key_names(names, n);
    return wrap(df->df.select(cols));
}
dftu_dataframe* dftu_dataframe_rename(const dftu_dataframe* df,
                                      const char* const* new_names,
                                      std::int32_t n) {
    if (!df) return nullptr;
    auto names = key_names(new_names, n);
    return wrap(df->df.rename(names));
}
dftu_dataframe* dftu_dataframe_with_column(const dftu_dataframe* df,
                                           const char* name,
                                           const dftu_series* col) {
    if (!df || !name || !col) return nullptr;
    return wrap(with_borrowed(
        col, [&](const Series& c) { return df->df.with_column(name, c); }));
}

dftu_dataframe* dftu_dataframe_drop_nulls(const dftu_dataframe* df) {
    return df ? wrap(df->df.drop_nulls()) : nullptr;
}
dftu_dataframe* dftu_dataframe_fill_null(const dftu_dataframe* df,
                                         dftu_scalar value) {
    return df ? wrap(df->df.fill_null(value)) : nullptr;
}
dftu_dataframe* dftu_dataframe_drop_nans(const dftu_dataframe* df) {
    return df ? wrap(df->df.drop_nans()) : nullptr;
}
dftu_dataframe* dftu_dataframe_fill_nan(const dftu_dataframe* df,
                                        dftu_scalar value) {
    return df ? wrap(df->df.fill_nan(value)) : nullptr;
}
dftu_dataframe* dftu_dataframe_unique(const dftu_dataframe* df) {
    return df ? wrap(df->df.unique()) : nullptr;
}
dftu_dataframe* dftu_dataframe_unique_by(const dftu_dataframe* df,
                                         const char* const* subset,
                                         std::int32_t n) {
    if (!df || !subset || n <= 0) return nullptr;
    auto cols = key_names(subset, n);
    return wrap(df->df.unique(cols));
}
dftu_dataframe* dftu_dataframe_drop_duplicates(const dftu_dataframe* df) {
    return df ? wrap(df->df.drop_duplicates()) : nullptr;
}
dftu_dataframe* dftu_dataframe_concat(const dftu_dataframe* const* parts,
                                      std::int32_t n, dftu_concat_how how) {
    using dftracer::utils::dataframe::ConcatHow;
    if (n <= 0 || !parts) return nullptr;
    if (how != DFTU_CONCAT_VERTICAL && how != DFTU_CONCAT_DIAGONAL)
        return nullptr;
    dftracer::utils::dstd::Vector<const DataFrame*> frames;
    frames.reserve(static_cast<std::size_t>(n));
    for (std::int32_t i = 0; i < n; ++i) {
        if (!parts[i]) return nullptr;
        frames.push_back(&parts[i]->df);
    }
    return wrap(dftracer::utils::dataframe::concat(
        frames, static_cast<ConcatHow>(how)));
}
dftu_dataframe* dftu_dataframe_concat2(const dftu_dataframe* a,
                                       const dftu_dataframe* b,
                                       dftu_concat_how how) {
    const dftu_dataframe* parts[2] = {a, b};
    return dftu_dataframe_concat(parts, 2, how);
}
dftu_dataframe* dftu_dataframe_compare_agg(const dftu_dataframe* a,
                                           const dftu_dataframe* b,
                                           std::int64_t n_key) {
    if (!a || !b) return nullptr;
    return wrap(a->df.compare_agg(b->df, n_key));
}
dftu_dataframe* dftu_dataframe_union(const dftu_dataframe* a,
                                     const dftu_dataframe* b) {
    dftu_dataframe* all = dftu_dataframe_concat2(a, b, DFTU_CONCAT_VERTICAL);
    if (!all) return nullptr;
    dftu_dataframe* out = dftu_dataframe_unique(all);
    dftu_dataframe_free(all);
    return out;
}
dftu_dataframe* dftu_dataframe_sort_by_multi(const dftu_dataframe* df,
                                             const char* const* names,
                                             std::int32_t n,
                                             std::int32_t descending) {
    return dftu_dataframe_sort_by_multi_nulls(df, names, n, descending, 1);
}
dftu_dataframe* dftu_dataframe_sort_by_multi_nulls(const dftu_dataframe* df,
                                                   const char* const* names,
                                                   std::int32_t n,
                                                   std::int32_t descending,
                                                   std::int32_t nulls_last) {
    if (!df || n < 0 || (n > 0 && !names)) return nullptr;
    auto cols = key_names(names, n);
    return wrap(df->df.sort_by_multi(cols, descending != 0, nulls_last != 0));
}
dftu_dataframe* dftu_dataframe_sort_by_multi_per_col(
    const dftu_dataframe* df, const char* const* names, std::int32_t n,
    const std::int32_t* descending, std::int32_t descending_n) {
    const std::int32_t last = 1;
    return dftu_dataframe_sort_by_multi_per_col_nulls(df, names, n, descending,
                                                      descending_n, &last, 1);
}
dftu_dataframe* dftu_dataframe_sort_by_multi_per_col_nulls(
    const dftu_dataframe* df, const char* const* names, std::int32_t n,
    const std::int32_t* descending, std::int32_t descending_n,
    const std::int32_t* nulls_last, std::int32_t nulls_last_n) {
    if (!df || n < 0 || descending_n < 0 || nulls_last_n < 0 ||
        (n > 0 && !names) || (descending_n > 0 && !descending) ||
        (nulls_last_n > 0 && !nulls_last))
        return nullptr;
    auto cols = key_names(names, n);
    dftracer::utils::dstd::Vector<std::uint8_t> desc;
    desc.reserve(static_cast<std::size_t>(descending_n));
    for (std::int32_t i = 0; i < descending_n; ++i)
        desc.push_back(descending[i] != 0 ? 1 : 0);
    dftracer::utils::dstd::Vector<std::uint8_t> last;
    last.reserve(static_cast<std::size_t>(nulls_last_n));
    for (std::int32_t i = 0; i < nulls_last_n; ++i)
        last.push_back(nulls_last[i] != 0 ? 1 : 0);
    return wrap(df->df.sort_by_multi(cols, desc, last));
}
dftu_dataframe* dftu_dataframe_tail(const dftu_dataframe* df, std::int64_t n) {
    return df ? wrap(df->df.tail(n)) : nullptr;
}
dftu_dataframe* dftu_dataframe_reverse(const dftu_dataframe* df) {
    return df ? wrap(df->df.reverse()) : nullptr;
}
dftu_dataframe* dftu_dataframe_sample(const dftu_dataframe* df, std::int64_t n,
                                      std::uint64_t seed) {
    return df ? wrap(df->df.sample(n, seed)) : nullptr;
}
dftu_dataframe* dftu_dataframe_with_row_index(const dftu_dataframe* df,
                                              const char* name) {
    return df ? wrap(df->df.with_row_index(name)) : nullptr;
}
dftu_dataframe* dftu_dataframe_describe(const dftu_dataframe* df) {
    return df ? wrap(df->df.describe()) : nullptr;
}
dftu_dataframe* dftu_dataframe_null_count(const dftu_dataframe* df) {
    return df ? wrap(df->df.null_count()) : nullptr;
}
dftu_dataframe* dftu_dataframe_reduce(const dftu_dataframe* df,
                                      std::int32_t agg) {
    if (!df) return nullptr;
    const auto a = reduce_agg_of(agg);
    if (!a) return nullptr;
    return wrap(df->df.reduce(*a));
}
dftu_dataframe* dftu_dataframe_group_transform(
    const dftu_dataframe* df, const char* const* keys, std::int32_t n_keys,
    std::int32_t kind, std::int64_t n, std::int32_t rank_method,
    std::int32_t ascending) {
    if (!df || (n_keys > 0 && !keys) ||
        !group_transform_args_ok(kind, rank_method))
        return nullptr;
    auto out =
        dftracer::utils::dataframe::GroupBy(df->df, key_names(keys, n_keys))
            .transform(
                static_cast<dftracer::utils::dataframe::GroupwiseOp>(kind), n,
                static_cast<dftracer::utils::dataframe::RankMethod>(
                    rank_method),
                ascending != 0);
    if (!out) return nullptr;
    return wrap(std::move(*out));
}
dftu_series* dftu_dataframe_partition_id(const dftu_dataframe* df,
                                         const char* const* keys,
                                         std::int32_t n, std::int64_t n_parts) {
    if (!df || !keys || n <= 0) return nullptr;
    auto k = key_names(keys, n);
    return release_or_null(df->df.partition_id(k, n_parts));
}
dftu_series* dftu_dataframe_is_duplicated(const dftu_dataframe* df) {
    return df ? release_or_null(df->df.is_duplicated()) : nullptr;
}
dftu_series* dftu_dataframe_is_unique(const dftu_dataframe* df) {
    return df ? release_or_null(df->df.is_unique()) : nullptr;
}

dftu_series* dftu_dataframe_mask_frame(const dftu_dataframe* df,
                                       const dftu_duql* q) {
    if (!df || !q) return nullptr;
    return release_or_null(
        df->df.mask(dftracer::utils::duql::duql_handle_unwrap(q)));
}

dftu_dataframe* dftu_series_value_counts(const dftu_series* v) {
    if (!v) return nullptr;
    return wrap(with_borrowed(v, [&](const Series& c) {
        return dftracer::utils::dataframe::value_counts(c);
    }));
}

dftu_dataframe* dftu_dataframe_unpivot(const dftu_dataframe* df,
                                       const char* const* id_vars,
                                       std::int32_t n_id,
                                       const char* const* value_vars,
                                       std::int32_t n_val) {
    if (!df || n_id < 0 || n_val < 0) return nullptr;
    auto ids = key_names(id_vars, n_id);
    auto vals = key_names(value_vars, n_val);
    return wrap(df->df.unpivot(ids, vals));
}
dftu_dataframe* dftu_dataframe_explode(const dftu_dataframe* df,
                                       const char* column) {
    if (!df || !column) return nullptr;
    return wrap(df->df.explode(column));
}
dftu_dataframe* dftu_dataframe_unnest(const dftu_dataframe* df,
                                      const char* column,
                                      std::int32_t keep_empty) {
    if (!df || !column) return nullptr;
    return wrap(df->df.unnest(column, keep_empty != 0));
}
dftu_dataframe* dftu_dataframe_to_dummies(const dftu_dataframe* df,
                                          const char* column) {
    if (!df || !column) return nullptr;
    return wrap(df->df.to_dummies(column));
}
dftu_dataframe* dftu_dataframe_pivot(const dftu_dataframe* df,
                                     const char* index, const char* columns,
                                     const char* values, const char* agg) {
    if (!df || !index || !columns || !values) return nullptr;
    return wrap(df->df.pivot(index, columns, values, agg ? agg : "first"));
}
dftu_dataframe* dftu_dataframe_group_by_dynamic(
    const dftu_dataframe* df, const char* time_col, std::int64_t every,
    std::int64_t period, const dftu_group_agg* aggs, std::int32_t n_aggs) {
    if (!df || !time_col || n_aggs < 0 || (n_aggs > 0 && !aggs)) return nullptr;
    dftracer::utils::dstd::Vector<GroupAgg> v;
    if (!to_group_aggs(aggs, n_aggs, v)) return nullptr;
    return wrap(df->df.group_by_dynamic(time_col, every, period, v));
}
dftu_dataframe* dftu_dataframe_join(const dftu_dataframe* df,
                                    const dftu_dataframe* other,
                                    const char* const* left_on,
                                    const char* const* right_on, std::int32_t n,
                                    dftu_join_how how, const char* suffix,
                                    std::int32_t nulls_equal) {
    if (!df || !other || n < 0 || (n > 0 && (!left_on || !right_on)))
        return nullptr;
    auto l = key_names(left_on, n);
    auto r = key_names(right_on, n);
    return wrap(df->df.join(
        other->df, l, r, static_cast<dftracer::utils::dataframe::JoinHow>(how),
        suffix ? suffix : "", nulls_equal != 0));
}

dftu_dataframe* dftu_dataframe_group_by(const dftu_dataframe* df,
                                        const char* const* keys,
                                        std::int32_t n_keys,
                                        const dftu_group_agg* aggs,
                                        std::int32_t n_aggs) {
    if (!df || n_keys < 0 || n_aggs < 0 || (n_keys > 0 && !keys) ||
        (n_aggs > 0 && !aggs))
        return nullptr;
    auto ks = key_names(keys, n_keys);
    dftracer::utils::dstd::Vector<GroupAgg> ag;
    if (!to_group_aggs(aggs, n_aggs, ag)) return nullptr;
    return wrap(df->df.group_by(std::move(ks), std::move(ag)));
}

dftu_lazyframe* dftu_dataframe_lazy(const dftu_dataframe* df) {
    if (!df) return nullptr;
    return wrap_lazy(df->df.lazy());
}

dftu_dataframe* dftu_lazyframe_collect(dftu_lazyframe* lf,
                                       std::int64_t batch_size) {
    if (!lf) return nullptr;
    auto out = dftracer::utils::default_runtime()
                   .submit(lf->lf.collect(batch_size))
                   .get();
    if (!out) return nullptr;
    return wrap(std::move(*out));
}

void dftu_lazyframe_free(dftu_lazyframe* lf) { delete lf; }

std::int32_t dftu_lazyframe_sink(const dftu_lazyframe* lf, const char* name,
                                 const char* const* option_keys,
                                 const char* const* option_values,
                                 std::uint32_t n_options,
                                 std::int64_t* rows_out,
                                 std::int64_t* batches_out) {
    if (!lf || !name) return 1;
    if (n_options > 0 && (!option_keys || !option_values)) return 1;
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::Pair<
        dftracer::utils::dstd::String, dftracer::utils::dstd::String>>
        options;
    options.reserve(static_cast<std::size_t>(n_options));
    for (std::uint32_t i = 0; i < n_options; ++i) {
        if (!option_keys[i] || !option_values[i]) return 1;
        options.emplace_back(dftracer::utils::dstd::String(option_keys[i]),
                             dftracer::utils::dstd::String(option_values[i]));
    }
    auto written = dftracer::utils::default_runtime()
                       .submit(lf->lf.sink(name, std::move(options)))
                       .get();
    if (!written) return 1;
    if (rows_out) *rows_out = written->rows;
    if (batches_out) *batches_out = written->batches;
    return 0;
}

char* dftu_lazyframe_schema(const dftu_lazyframe* lf) {
    if (!lf) return nullptr;
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> names =
        lf->lf.schema();
    dftracer::utils::dstd::String joined;
    dftracer::utils::dstd::fmt_append_join<"\n">(joined, names);
    return dftracer::utils::common::malloc_c_string(joined);
}

char* dftu_lazyframe_explain(const dftu_lazyframe* lf) {
    if (!lf) return nullptr;
    return dftracer::utils::common::malloc_c_string(lf->lf.explain());
}

char* dftu_lazyframe_explain_analyze(const dftu_lazyframe* lf,
                                     std::int64_t batch_size) {
    if (!lf) return nullptr;
    auto out = dftracer::utils::default_runtime()
                   .submit(lf->lf.explain_analyze(batch_size))
                   .get();
    if (!out) return nullptr;
    return dftracer::utils::common::malloc_c_string(*out);
}

dftu_lazyframe* dftu_lazyframe_filter(const dftu_lazyframe* lf,
                                      const dftu_expr* pred) {
    if (!lf || !pred) return nullptr;
    return wrap_lazy(
        lf->lf.filter(dftracer::utils::dataframe::expr_handle_unwrap(pred)));
}

dftu_lazyframe* dftu_lazyframe_select(const dftu_lazyframe* lf,
                                      const char* const* names,
                                      std::int32_t n) {
    if (!lf || n < 0 || (n > 0 && !names)) return nullptr;
    auto cols = key_names(names, n);
    return wrap_lazy(lf->lf.select(std::move(cols)));
}

dftu_lazyframe* dftu_lazyframe_with_column(const dftu_lazyframe* lf,
                                           const char* name,
                                           const dftu_expr* expr) {
    if (!lf || !name || !expr) return nullptr;
    return wrap_lazy(lf->lf.with_column(
        name, dftracer::utils::dataframe::expr_handle_unwrap(expr)));
}

dftu_lazyframe* dftu_lazyframe_group_by(const dftu_lazyframe* lf,
                                        const char* const* keys,
                                        std::int32_t n_keys,
                                        const dftu_group_agg* aggs,
                                        std::int32_t n_aggs) {
    if (!lf || n_keys < 0 || n_aggs < 0 || (n_keys > 0 && !keys) ||
        (n_aggs > 0 && !aggs))
        return nullptr;
    auto ks = key_names(keys, n_keys);
    dftracer::utils::dstd::Vector<GroupAgg> ag;
    if (!to_group_aggs(aggs, n_aggs, ag)) return nullptr;
    return wrap_lazy(lf->lf.group_by(std::move(ks), std::move(ag)));
}

dftu_lazyframe* dftu_lazyframe_sort_by(const dftu_lazyframe* lf,
                                       const char* name,
                                       std::int32_t descending) {
    return dftu_lazyframe_sort_by_nulls(lf, name, descending, 1);
}

dftu_lazyframe* dftu_lazyframe_sort_by_nulls(const dftu_lazyframe* lf,
                                             const char* name,
                                             std::int32_t descending,
                                             std::int32_t nulls_last) {
    if (!lf || !name) return nullptr;
    return wrap_lazy(lf->lf.sort_by(name, descending != 0, nulls_last != 0));
}

dftu_lazyframe* dftu_lazyframe_head(const dftu_lazyframe* lf, std::int64_t n) {
    if (!lf) return nullptr;
    return wrap_lazy(lf->lf.head(n));
}

dftu_lazyframe* dftu_lazyframe_tail(const dftu_lazyframe* lf, std::int64_t n) {
    if (!lf) return nullptr;
    return wrap_lazy(lf->lf.tail(n));
}

dftu_lazyframe* dftu_lazyframe_drop_nulls(const dftu_lazyframe* lf) {
    if (!lf) return nullptr;
    return wrap_lazy(lf->lf.drop_nulls());
}

dftu_lazyframe* dftu_lazyframe_drop_nans(const dftu_lazyframe* lf) {
    if (!lf) return nullptr;
    return wrap_lazy(lf->lf.drop_nans());
}

dftu_lazyframe* dftu_lazyframe_unique_by(const dftu_lazyframe* lf,
                                         const char* const* subset,
                                         std::int32_t n) {
    if (!lf || !subset || n <= 0) return nullptr;
    auto cols = key_names(subset, n);
    return wrap_lazy(lf->lf.unique(std::move(cols)));
}
dftu_lazyframe* dftu_lazyframe_unique(const dftu_lazyframe* lf) {
    if (!lf) return nullptr;
    return wrap_lazy(lf->lf.unique());
}

dftu_lazyframe* dftu_lazyframe_drop_duplicates(const dftu_lazyframe* lf) {
    if (!lf) return nullptr;
    return wrap_lazy(lf->lf.drop_duplicates());
}

dftu_lazyframe* dftu_lazyframe_head_by(const dftu_lazyframe* lf,
                                       const char* const* keys,
                                       std::int32_t n_keys, std::int64_t n) {
    if (!lf || n_keys < 0 || (n_keys > 0 && !keys)) return nullptr;
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> ks;
    if (!key_names_checked(keys, n_keys, ks)) return nullptr;
    return wrap_lazy(lf->lf.head_by(std::move(ks), n));
}

dftu_lazyframe* dftu_lazyframe_rename(const dftu_lazyframe* lf,
                                      const char* const* names,
                                      std::int32_t n) {
    if (!lf || n < 0 || (n > 0 && !names)) return nullptr;
    auto v = key_names(names, n);
    return wrap_lazy(lf->lf.rename(std::move(v)));
}

dftu_lazyframe* dftu_lazyframe_drop(const dftu_lazyframe* lf,
                                    const char* const* names, std::int32_t n) {
    if (!lf || n < 0 || (n > 0 && !names)) return nullptr;
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> v;
    if (!key_names_checked(names, n, v)) return nullptr;
    return wrap_lazy(lf->lf.drop(std::move(v)));
}

dftu_lazyframe* dftu_lazyframe_rename_columns(const dftu_lazyframe* lf,
                                              const char* const* from,
                                              std::int32_t n_from,
                                              const char* const* to,
                                              std::int32_t n_to) {
    if (!lf || n_from < 0 || n_from != n_to || (n_from > 0 && (!from || !to)))
        return nullptr;
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> f, t;
    if (!key_names_checked(from, n_from, f) ||
        !key_names_checked(to, n_from, t))
        return nullptr;
    return wrap_lazy(lf->lf.rename_columns(std::move(f), std::move(t)));
}

dftu_lazyframe* dftu_lazyframe_slice(const dftu_lazyframe* lf,
                                     std::int64_t offset, std::int64_t len) {
    if (!lf) return nullptr;
    return wrap_lazy(lf->lf.slice(offset, len));
}

dftu_lazyframe* dftu_lazyframe_fill_null(const dftu_lazyframe* lf,
                                         dftu_scalar value) {
    if (!lf) return nullptr;
    return wrap_lazy(lf->lf.fill_null(value));
}

dftu_lazyframe* dftu_lazyframe_fill_nan(const dftu_lazyframe* lf,
                                        dftu_scalar value) {
    if (!lf) return nullptr;
    return wrap_lazy(lf->lf.fill_nan(value));
}

dftu_lazyframe* dftu_lazyframe_with_row_index(const dftu_lazyframe* lf,
                                              const char* name) {
    if (!lf || !name) return nullptr;
    return wrap_lazy(lf->lf.with_row_index(name));
}

dftu_lazyframe* dftu_lazyframe_null_count(const dftu_lazyframe* lf) {
    if (!lf) return nullptr;
    return wrap_lazy(lf->lf.null_count());
}

dftu_lazyframe* dftu_lazyframe_reduce(const dftu_lazyframe* lf,
                                      std::int32_t agg) {
    if (!lf) return nullptr;
    const auto a = reduce_agg_of(agg);
    if (!a) return nullptr;
    return wrap_lazy(lf->lf.reduce(*a));
}
dftu_lazyframe* dftu_lazyframe_group_transform(
    const dftu_lazyframe* lf, const char* const* keys, std::int32_t n_keys,
    std::int32_t kind, std::int64_t n, std::int32_t rank_method,
    std::int32_t ascending) {
    if (!lf || (n_keys > 0 && !keys) ||
        !group_transform_args_ok(kind, rank_method))
        return nullptr;
    auto out =
        lf->lf.group_by(key_names(keys, n_keys))
            .transform(
                static_cast<dftracer::utils::dataframe::GroupwiseOp>(kind), n,
                static_cast<dftracer::utils::dataframe::RankMethod>(
                    rank_method),
                ascending != 0);
    if (!out) return nullptr;
    return wrap_lazy(std::move(*out));
}

dftu_lazyframe* dftu_lazyframe_explode(const dftu_lazyframe* lf,
                                       const char* column) {
    if (!lf || !column) return nullptr;
    return wrap_lazy(lf->lf.explode(column));
}

dftu_lazyframe* dftu_lazyframe_unpivot(const dftu_lazyframe* lf,
                                       const char* const* id_vars,
                                       std::int32_t n_id,
                                       const char* const* value_vars,
                                       std::int32_t n_val) {
    if (!lf || n_id < 0 || n_val < 0) return nullptr;
    auto ids = key_names(id_vars, n_id);
    auto vals = key_names(value_vars, n_val);
    return wrap_lazy(lf->lf.unpivot(std::move(ids), std::move(vals)));
}

dftu_lazyframe* dftu_lazyframe_melt(const dftu_lazyframe* lf,
                                    const char* const* id_vars,
                                    std::int32_t n_id,
                                    const char* const* value_vars,
                                    std::int32_t n_val) {
    if (!lf || n_id < 0 || n_val < 0) return nullptr;
    auto ids = key_names(id_vars, n_id);
    auto vals = key_names(value_vars, n_val);
    return wrap_lazy(lf->lf.melt(std::move(ids), std::move(vals)));
}

dftu_lazyframe* dftu_lazyframe_topk(const dftu_lazyframe* lf, const char* name,
                                    std::int64_t k, std::int32_t largest) {
    if (!lf || !name) return nullptr;
    return wrap_lazy(lf->lf.topk(name, k, largest != 0));
}

dftu_lazyframe* dftu_lazyframe_sample(const dftu_lazyframe* lf, std::int64_t n,
                                      std::uint64_t seed) {
    if (!lf) return nullptr;
    return wrap_lazy(lf->lf.sample(n, seed));
}

dftu_lazyframe* dftu_lazyframe_is_duplicated(const dftu_lazyframe* lf) {
    if (!lf) return nullptr;
    return wrap_lazy(lf->lf.is_duplicated());
}

dftu_lazyframe* dftu_lazyframe_is_unique(const dftu_lazyframe* lf) {
    if (!lf) return nullptr;
    return wrap_lazy(lf->lf.is_unique());
}

dftu_lazyframe* dftu_lazyframe_group_by_dynamic(
    const dftu_lazyframe* lf, const char* time_col, std::int64_t every,
    std::int64_t period, const dftu_group_agg* aggs, std::int32_t n_aggs,
    std::int64_t origin, std::int32_t origin_min) {
    if (!lf || !time_col || n_aggs < 0 || (n_aggs > 0 && !aggs)) return nullptr;
    dftracer::utils::dstd::Vector<GroupAgg> v;
    if (!to_group_aggs(aggs, n_aggs, v)) return nullptr;
    return wrap_lazy(lf->lf.group_by_dynamic(
        time_col, every, period, std::move(v), origin, origin_min != 0));
}

dftu_lazyframe* dftu_lazyframe_pivot(const dftu_lazyframe* lf,
                                     const char* index, const char* on,
                                     const char* values, const char* agg) {
    if (!lf || !index || !on || !values) return nullptr;
    return wrap_lazy(lf->lf.pivot(index, on, values, agg ? agg : "first"));
}

dftu_lazyframe* dftu_lazyframe_to_dummies(const dftu_lazyframe* lf,
                                          const char* column) {
    if (!lf || !column) return nullptr;
    return wrap_lazy(lf->lf.to_dummies(column));
}

dftu_lazyframe* dftu_lazyframe_describe(const dftu_lazyframe* lf) {
    if (!lf) return nullptr;
    return wrap_lazy(lf->lf.describe());
}

dftu_lazyframe* dftu_lazyframe_memory_budget(const dftu_lazyframe* lf,
                                             std::uint64_t bytes) {
    if (!lf) return nullptr;
    return wrap_lazy(lf->lf.memory_budget(bytes));
}

dftu_lazyframe* dftu_lazyframe_auto_spill(const dftu_lazyframe* lf) {
    if (!lf) return nullptr;
    return wrap_lazy(lf->lf.auto_spill());
}

dftu_lazyframe* dftu_lazyframe_filter_mask(const dftu_lazyframe* lf,
                                           const dftu_series* mask) {
    if (!lf || !mask) return nullptr;
    return with_borrowed(mask, [&](const Series& m) {
        return wrap_lazy(lf->lf.filter_mask(m.share()));
    });
}

dftu_lazyframe* dftu_lazyframe_reverse(const dftu_lazyframe* lf) {
    if (!lf) return nullptr;
    return wrap_lazy(lf->lf.reverse());
}

dftu_lazyframe* dftu_lazyframe_take(const dftu_lazyframe* lf,
                                    const std::int64_t* idx, std::int32_t n) {
    if (!lf || n < 0 || (n > 0 && !idx)) return nullptr;
    dftracer::utils::dstd::Vector<std::int64_t> v(idx, idx + n);
    return wrap_lazy(lf->lf.take(std::move(v)));
}

dftu_lazyframe* dftu_lazyframe_sort_by_multi(const dftu_lazyframe* lf,
                                             const char* const* by,
                                             std::int32_t n,
                                             std::int32_t descending) {
    return dftu_lazyframe_sort_by_multi_nulls(lf, by, n, descending, 1);
}

dftu_lazyframe* dftu_lazyframe_sort_by_multi_nulls(const dftu_lazyframe* lf,
                                                   const char* const* by,
                                                   std::int32_t n,
                                                   std::int32_t descending,
                                                   std::int32_t nulls_last) {
    if (!lf || n < 0 || (n > 0 && !by)) return nullptr;
    auto cols = key_names(by, n);
    return wrap_lazy(lf->lf.sort_by_multi(std::move(cols), descending != 0,
                                          nulls_last != 0));
}

dftu_lazyframe* dftu_lazyframe_join(const dftu_lazyframe* lf,
                                    const dftu_lazyframe* other,
                                    const char* const* left_on,
                                    const char* const* right_on, std::int32_t n,
                                    dftu_join_how how, const char* suffix,
                                    std::int32_t nulls_equal) {
    if (!lf || !other || n < 0 || (n > 0 && (!left_on || !right_on)))
        return nullptr;
    auto l = key_names(left_on, n);
    auto r = key_names(right_on, n);
    return wrap_lazy(
        lf->lf.join(other->lf, std::move(l), std::move(r),
                    static_cast<dftracer::utils::dataframe::JoinHow>(how),
                    suffix ? suffix : "", nulls_equal != 0));
}

dftu_lazyframe* dftu_lazyframe_asof(const dftu_lazyframe* lf,
                                    const dftu_lazyframe* other, const char* on,
                                    const char* const* by, std::int32_t n_by,
                                    dftu_asof_direction direction,
                                    double tolerance) {
    if (!lf || !other || !on || n_by < 0 || (n_by > 0 && !by)) return nullptr;
    if (direction != DFTU_ASOF_BACKWARD && direction != DFTU_ASOF_FORWARD &&
        direction != DFTU_ASOF_NEAREST)
        return nullptr;
    auto keys = key_names(by, n_by);
    dftracer::utils::dstd::Optional<double> tol;
    if (tolerance >= 0) tol = tolerance;
    return wrap_lazy(lf->lf.asof(
        other->lf, on, std::move(keys),
        static_cast<dftracer::utils::dataframe::AsofDirection>(direction),
        tol));
}

dftu_lazyframe* dftu_lazyframe_interval(const dftu_lazyframe* lf,
                                        const dftu_lazyframe* other,
                                        const char* point, const char* lo,
                                        const char* hi, const char* const* by,
                                        std::int32_t n_by, std::int32_t outer) {
    if (!lf || !other || !point || !lo || !hi || n_by < 0 || (n_by > 0 && !by))
        return nullptr;
    auto keys = key_names(by, n_by);
    return wrap_lazy(
        lf->lf.interval(other->lf, point, lo, hi, std::move(keys), outer != 0));
}

dftu_lazyframe* dftu_lazyframe_concat(const dftu_lazyframe* lf,
                                      const dftu_lazyframe* other) {
    if (!lf || !other) return nullptr;
    return wrap_lazy(lf->lf.concat(other->lf));
}

dftu_lazyframe* dftu_lazyframe_unnest(const dftu_lazyframe* lf,
                                      const char* column,
                                      std::int32_t keep_empty) {
    if (!lf || !column) return nullptr;
    return wrap_lazy(lf->lf.unnest(column, keep_empty != 0));
}

dftu_lazyframe* dftu_lazyframe_compare_agg(const dftu_lazyframe* lf,
                                           const dftu_lazyframe* variant,
                                           std::int64_t n_key) {
    if (!lf || !variant) return nullptr;
    return wrap_lazy(lf->lf.compare_agg(variant->lf, n_key));
}

dftu_lazyframe* dftu_lazyframe_frame_op(const dftu_lazyframe* lf,
                                        const char* name,
                                        const dftu_lazyframe* const* others,
                                        std::int32_t n, const dftu_op_arg* args,
                                        const char* const* out_names,
                                        std::int32_t n_out) {
    if (!lf || !name || n < 0 || (n > 0 && !others) || n_out < 0 ||
        (n_out > 0 && !out_names))
        return nullptr;
    static const dftu_op_arg EMPTY_ARGS{};
    dftracer::utils::dstd::Vector<LazyFrame> plans;
    plans.reserve(static_cast<std::size_t>(n));
    for (std::int32_t i = 0; i < n; ++i) {
        if (!others[i]) return nullptr;
        plans.push_back(others[i]->lf);
    }
    auto names = key_names(out_names, n_out);
    return wrap_lazy(lf->lf.frame_op(
        name, dftracer::utils::dataframe::OpArgs(args ? *args : EMPTY_ARGS),
        std::move(plans), std::move(names)));
}

dftu_lazyframe* dftu_lazyframe_op(const dftu_lazyframe* lf, const char* name,
                                  const dftu_op_arg* args) {
    if (!lf || !name) return nullptr;
    static const dftu_op_arg EMPTY_ARGS{};
    return wrap_lazy(lf->lf.op(
        name, dftracer::utils::dataframe::OpArgs(args ? *args : EMPTY_ARGS)));
}

}  // extern "C"
