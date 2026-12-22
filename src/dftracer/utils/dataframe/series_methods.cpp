// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/field_stat.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/scalar.h>
#include <dftracer/utils/dataframe/kernels/reduce.h>
#include <dftracer/utils/dataframe/kernels/stats.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <cmath>
#include <cstdint>

// Out-of-line Series methods over the dftu_series_* C ABI.
namespace dftracer::utils::dataframe {

Series Series::rename(const dstd::SharedString& name) const {
    dftu_series* out = dftu_series_share(handle_);
    if (out != nullptr) out->name = name;
    return Series{out};
}

template <class Op>
Series Series::paired(const Series& other, Op op) const {
    if (!has_index() && !other.has_index())
        return derived(op(handle_, other.handle_), other);
    dstd::Result<AlignedSeries> aligned = align_labels(*this, other);
    if (!aligned) return Series{};
    return aligned->left.derived(
        op(aligned->left.handle_, aligned->right.handle_), aligned->right);
}

Series Series::structs_from(dstd::Span<const char* const> names,
                            const std::size_t* lens,
                            dstd::Vector<Series> columns) {
    dstd::Vector<dftu_series*> handles;
    handles.reserve(columns.size());
    for (Series& c : columns) handles.push_back(c.release());
    return Series{
        dftu_series_new_struct(handles.data(), names.data(), lens,
                               static_cast<std::int32_t>(handles.size()))};
}

Series Series::structs(dstd::Span<const dstd::String> names,
                       dstd::Vector<Series> columns) {
    dstd::Vector<const char*> cnames;
    dstd::Vector<std::size_t> lens;
    cnames.reserve(names.size());
    lens.reserve(names.size());
    for (const dstd::String& s : names) {
        cnames.push_back(s.data());
        lens.push_back(s.size());
    }
    return structs_from(cnames, lens.data(), std::move(columns));
}

Series Series::structs(dstd::Span<const dstd::SharedString> names,
                       dstd::Vector<Series> columns) {
    dstd::Vector<const char*> cnames;
    dstd::Vector<std::size_t> lens;
    cnames.reserve(names.size());
    lens.reserve(names.size());
    for (const dstd::SharedString& s : names) {
        cnames.push_back(s.data());
        lens.push_back(s.size());
    }
    return structs_from(cnames, lens.data(), std::move(columns));
}

Series Series::structs(std::initializer_list<const char*> names,
                       dstd::Vector<Series> columns) {
    return structs_from(
        dstd::Span<const char* const>(names.begin(), names.size()), nullptr,
        std::move(columns));
}

DataType Series::data_type() const {
    // A CHUNKED column's chunks and a SELECTION or DICTIONARY's base hold
    // the column's whole type.
    const Encoding e = handle_->encoding;
    if ((e == Encoding::Chunked || e == Encoding::Selection ||
         e == Encoding::Dictionary) &&
        !handle_->nested.empty())
        return Series{new dftu_series(*handle_->nested.front().series)}
            .data_type();
    DataType dt;
    dt.id = type();
    dt.set_time_unit(static_cast<TimeUnit>(dftu_series_time_unit(handle_)));
    const char* tz = dftu_series_timezone(handle_);
    dt.set_timezone(tz ? tz : "");
    dt.set_decimal(dftu_series_decimal_precision(handle_),
                   dftu_series_decimal_scale(handle_));
    dt.set_fixed_size(dftu_series_fixed_size(handle_));
    dt.set_json(dftu_series_is_json(handle_) != 0);
    const std::int64_t n = num_children();
    for (std::int64_t i = 0; i < n; ++i) {
        Series c = child(i);
        // A struct field name is read whole, as it may hold a NUL byte.
        if (dt.id == TypeId::Struct) {
            dt.fields.push_back(
                Field{handle_->nested[static_cast<std::size_t>(i)].name,
                      c.data_type(), true});
            continue;
        }
        bool default_named =
            dt.id == TypeId::List || dt.id == TypeId::LargeList ||
            dt.id == TypeId::FixedSizeList || dt.id == TypeId::Map;
        dt.fields.push_back(
            Field{default_named ? "item" : "", c.data_type(), true});
    }
    return dt;
}

Series Series::add(const Series& o) const { return paired(o, dftu_series_add); }
Series Series::sub(const Series& o) const { return paired(o, dftu_series_sub); }
Series Series::mul(const Series& o) const { return paired(o, dftu_series_mul); }
Series Series::div(const Series& o) const { return paired(o, dftu_series_div); }

dstd::Result<Scalar> Series::sum() const {
    const dstd::Result<dftu_scalar> r =
        reduction_result(dftu_series_reduce(handle_, DFTU_REDUCE_SUM));
    if (!r) return r.error();
    return Scalar{*r};
}
// The refusal of a type comes first; a column with no valid row then has no
// extreme to give.
static dstd::Result<Scalar> extreme(const Series& s, dftu_series* handle,
                                    dftu_reduce_op op) {
    const dstd::Result<dftu_scalar> r =
        reduction_result(dftu_series_reduce(handle, op));
    if (!r) return r.error();
    if (s.count() == 0) {
        dftu_scalar none{};
        none.kind = DFTU_SCALAR_TAG_NULL;
        return Scalar{none};
    }
    return Scalar{*r};
}
dstd::Result<Scalar> Series::min() const {
    return extreme(*this, handle_, DFTU_REDUCE_MIN);
}
dstd::Result<Scalar> Series::max() const {
    return extreme(*this, handle_, DFTU_REDUCE_MAX);
}
Scalar Series::product() const { return dftu_series_product(handle_); }
Scalar Series::mode() const { return dftu_series_mode(handle_); }
bool Series::all() const { return dftu_series_all(handle_) != 0; }
bool Series::any() const { return dftu_series_any(handle_) != 0; }
std::int64_t Series::arg_min() const { return dftu_series_arg_min(handle_); }
std::int64_t Series::arg_max() const { return dftu_series_arg_max(handle_); }
std::int64_t Series::count() const { return dftu_series_count(handle_); }
dstd::Result<double> Series::mean() const {
    // sum() first: a column type that has no sum (a string) is refused even
    // when it has no valid value.
    const dstd::Result<Scalar> total_sum = sum();
    if (!total_sum) return total_sum.error();
    const std::int64_t n = count();
    if (n == 0) return std::nan("");
    // An integer sum divides as it is, so the mean is rounded once.
    if (total_sum->tag() == DFTU_SCALAR_TAG_I64)
        return rounded_mean(static_cast<dstd::int128_t>(total_sum->i64()),
                            static_cast<std::uint64_t>(n));
    if (total_sum->tag() == DFTU_SCALAR_TAG_U64)
        return rounded_mean(static_cast<dstd::int128_t>(total_sum->u64()),
                            static_cast<std::uint64_t>(n));
    double total = scalar_as<double>(*total_sum);
    // pandas divides a float32 sum by a float32 count. A float32 sum that
    // passed the largest float is added again in doubles, so a mean that fits
    // a float is not inf.
    if (type() == TypeId::Float32) {
        if (!std::isfinite(total)) total = float32_wide_sum(*this);
        return static_cast<double>(
            float32_mean(total, static_cast<std::uint64_t>(n)));
    }
    return total / static_cast<double>(n);
}
double Series::variance(bool sample) const {
    return dftu_series_variance(handle_, sample ? 1 : 0);
}
double Series::stddev(bool sample) const {
    return dftu_series_stddev(handle_, sample ? 1 : 0);
}
double Series::skewness() const { return dftu_series_skewness(handle_); }
double Series::kurtosis() const { return dftu_series_kurtosis(handle_); }
double Series::skewness_unbiased() const {
    return dftu_series_skewness_unbiased(handle_);
}
double Series::kurtosis_unbiased() const {
    return dftu_series_kurtosis_unbiased(handle_);
}
double Series::quantile(double q) const {
    return dftu_series_quantile(handle_, q);
}
double Series::quantile(double q, Interpolation interp) const {
    return dftu_series_quantile_interp(handle_, q,
                                       static_cast<dftu_interpolation>(interp));
}
double Series::median() const { return dataframe::median(*this); }
std::int64_t Series::nunique() const { return dftu_series_nunique(handle_); }

Series Series::rank(RankMethod method, bool descending, bool pct) const {
    return derived(
        dftu_series_rank(handle_, static_cast<dftu_rank_method>(method),
                         (descending ? DFTU_RANK_FLAG_DESCENDING : 0) |
                             (pct ? DFTU_RANK_FLAG_PCT : 0)));
}
Series Series::rolling(RollingOp op, std::int64_t window) const {
    return derived(
        dftu_series_rolling(handle_, window, static_cast<dftu_rolling_op>(op)));
}
Series Series::rolling_var(std::int64_t window) const {
    return derived(dftu_series_rolling_var(handle_, window));
}
Series Series::rolling_std(std::int64_t window) const {
    return derived(dftu_series_rolling_std(handle_, window));
}
Series Series::rolling_median(std::int64_t window) const {
    return derived(dftu_series_rolling_median(handle_, window));
}
Series Series::rolling_quantile(std::int64_t window, double q) const {
    return derived(dftu_series_rolling_quantile(handle_, window, q));
}
Series Series::ewm_mean(double alpha) const {
    return derived(dftu_series_ewm_mean(handle_, alpha));
}
Series Series::ewm_std(double alpha) const {
    return derived(dftu_series_ewm_std(handle_, alpha));
}
Series Series::cut(const Series& breaks, std::int32_t flags) const {
    return derived(dftu_series_cut(handle_, breaks.handle_, flags));
}
Series Series::qcut(std::int32_t q) const {
    return derived(dftu_series_qcut(handle_, q));
}
Series Series::search_sorted(const Series& values, bool right) const {
    return Series{
        dftu_series_search_sorted_side(handle_, values.handle_, right ? 1 : 0)};
}
Series Series::interpolate() const {
    return derived(dftu_series_interpolate(handle_));
}
Scalar Series::dot(const Series& other) const {
    return dftu_series_dot(handle_, other.handle_);
}

Series Series::cast(TypeId target) const {
    return derived(dftu_series_cast(handle_, static_cast<dftu_dtype>(target)));
}
Series Series::prim(PrimOp op) const {
    return derived(dftu_series_prim(handle_, static_cast<dftu_prim_op>(op)));
}
Series Series::abs() const { return derived(dftu_series_abs(handle_)); }
Series Series::clip(Scalar lo, Scalar hi) const {
    return derived(dftu_series_clip(handle_, lo, hi));
}
Series Series::round() const { return derived(dftu_series_round(handle_)); }
Series Series::fillna(Scalar fill) const {
    return derived(dftu_series_fillna(handle_, fill));
}
Series Series::fill_nan(Scalar fill) const {
    return derived(dftu_series_fill_nan(handle_, fill));
}
Series Series::cumsum() const { return derived(dftu_series_cumsum(handle_)); }
Series Series::cummax() const { return derived(dftu_series_cummax(handle_)); }
Series Series::cummin() const { return derived(dftu_series_cummin(handle_)); }
Series Series::cum_prod() const {
    return derived(dftu_series_cum_prod(handle_));
}
Series Series::cum_count() const {
    return derived(dftu_series_cum_count(handle_));
}
Series Series::ceil() const { return derived(dftu_series_ceil(handle_)); }
Series Series::floor() const { return derived(dftu_series_floor(handle_)); }
Series Series::trunc() const { return derived(dftu_series_trunc(handle_)); }
Series Series::sign() const { return derived(dftu_series_sign(handle_)); }
Series Series::negate() const { return derived(dftu_series_negate(handle_)); }
Series Series::diff() const { return derived(dftu_series_diff(handle_)); }
Series Series::pct_change() const {
    return derived(dftu_series_pct_change(handle_));
}
Series Series::sqrt() const { return derived(dftu_series_sqrt(handle_)); }
Series Series::exp() const { return derived(dftu_series_exp(handle_)); }
Series Series::log() const { return derived(dftu_series_log(handle_)); }
Series Series::log1p() const { return derived(dftu_series_log1p(handle_)); }
Series Series::expm1() const { return derived(dftu_series_expm1(handle_)); }
Series Series::sin() const { return derived(dftu_series_sin(handle_)); }
Series Series::cos() const { return derived(dftu_series_cos(handle_)); }
Series Series::tan() const { return derived(dftu_series_tan(handle_)); }
Series Series::cot() const { return derived(dftu_series_cot(handle_)); }
Series Series::arcsin() const { return derived(dftu_series_arcsin(handle_)); }
Series Series::arccos() const { return derived(dftu_series_arccos(handle_)); }
Series Series::arctan() const { return derived(dftu_series_arctan(handle_)); }
Series Series::sinh() const { return derived(dftu_series_sinh(handle_)); }
Series Series::cosh() const { return derived(dftu_series_cosh(handle_)); }
Series Series::tanh() const { return derived(dftu_series_tanh(handle_)); }
Series Series::arcsinh() const { return derived(dftu_series_arcsinh(handle_)); }
Series Series::arccosh() const { return derived(dftu_series_arccosh(handle_)); }
Series Series::arctanh() const { return derived(dftu_series_arctanh(handle_)); }
Series Series::cbrt() const { return derived(dftu_series_cbrt(handle_)); }
Series Series::log10() const { return derived(dftu_series_log10(handle_)); }
Series Series::erf() const { return derived(dftu_series_erf(handle_)); }
Series Series::erfc() const { return derived(dftu_series_erfc(handle_)); }
Series Series::bitwise_count_ones() const {
    return derived(dftu_series_bitwise_count_ones(handle_));
}
Series Series::bitwise_count_zeros() const {
    return derived(dftu_series_bitwise_count_zeros(handle_));
}
Series Series::bitwise_leading_ones() const {
    return derived(dftu_series_bitwise_leading_ones(handle_));
}
Series Series::bitwise_leading_zeros() const {
    return derived(dftu_series_bitwise_leading_zeros(handle_));
}
Series Series::bitwise_trailing_ones() const {
    return derived(dftu_series_bitwise_trailing_ones(handle_));
}
Series Series::bitwise_trailing_zeros() const {
    return derived(dftu_series_bitwise_trailing_zeros(handle_));
}
Scalar Series::bitwise_and() const { return dftu_series_bitwise_and(handle_); }
Scalar Series::bitwise_or() const { return dftu_series_bitwise_or(handle_); }
Scalar Series::bitwise_xor() const { return dftu_series_bitwise_xor(handle_); }
Series Series::dictionary_encode() const {
    return derived(dftu_series_dictionary_encode(handle_));
}
Series Series::null_mask() const {
    return derived(dftu_series_null_mask(handle_));
}
Series Series::valid_mask() const {
    return derived(dftu_series_valid_mask(handle_));
}
Series Series::na_mask() const { return derived(dftu_series_na_mask(handle_)); }
Series Series::notna_mask() const {
    return derived(dftu_series_notna_mask(handle_));
}
Series Series::is_nan() const { return derived(dftu_series_is_nan(handle_)); }
Series Series::is_finite() const {
    return derived(dftu_series_is_finite(handle_));
}
Series Series::is_infinite() const {
    return derived(dftu_series_is_infinite(handle_));
}
Series Series::is_unique() const {
    return derived(dftu_series_is_unique(handle_));
}
Series Series::duplicated(std::int32_t keep) const {
    return derived(dftu_series_duplicated(handle_, keep));
}
Series Series::is_duplicated() const {
    return derived(dftu_series_is_duplicated(handle_));
}
bool Series::is_sorted(bool descending) const {
    return dftu_series_is_sorted(handle_, descending ? 1 : 0) != 0;
}
Series Series::is_in(const Series& values) const {
    return derived(dftu_series_is_in(handle_, values.handle_));
}
Series Series::shift(std::int64_t n) const {
    return derived(dftu_series_shift(handle_, n));
}
Series Series::argsort(bool descending, bool nulls_last) const {
    return derived(dftu_series_argsort_nulls(handle_, descending ? 1 : 0,
                                             nulls_last ? 1 : 0));
}
Series Series::materialize() const {
    return derived(dftu_series_materialize(handle_));
}
Series Series::where(const Series& mask, const Series& other) const {
    if ((has_index() && other.has_index() && !same_labels(*this, other)) ||
        (mask.has_index() && has_index() && !same_labels(*this, mask)) ||
        (mask.has_index() && other.has_index() && !same_labels(other, mask)))
        return Series{};
    Series out =
        derived(dftu_series_where(mask.handle_, handle_, other.handle_));
    if (out.valid() && !out.has_index()) {
        if (other.has_index())
            out = out.with_index_of(other);
        else if (mask.has_index())
            out = out.with_index_of(mask);
    }
    return out;
}

Series Series::str_eq(dstd::StringView rhs) const {
    return derived(dftu_series_str_eq(handle_, rhs.data(),
                                      static_cast<std::int32_t>(rhs.size())));
}
Series Series::str_contains(dstd::StringView needle) const {
    return derived(dftu_series_str_contains(
        handle_, needle.data(), static_cast<std::int32_t>(needle.size())));
}
Series Series::str_starts_with(dstd::StringView prefix) const {
    return derived(dftu_series_str_starts_with(
        handle_, prefix.data(), static_cast<std::int32_t>(prefix.size())));
}
Series Series::str_ends_with(dstd::StringView suffix) const {
    return derived(dftu_series_str_ends_with(
        handle_, suffix.data(), static_cast<std::int32_t>(suffix.size())));
}
Series Series::str_matches(dstd::StringView pattern) const {
    return derived(dftu_series_str_matches(
        handle_, pattern.data(), static_cast<std::int32_t>(pattern.size())));
}
Series Series::str_search(dstd::StringView pattern) const {
    return derived(dftu_series_str_search(
        handle_, pattern.data(), static_cast<std::int32_t>(pattern.size())));
}
Series Series::str_like(dstd::StringView pattern) const {
    return derived(dftu_series_str_like(
        handle_, pattern.data(), static_cast<std::int32_t>(pattern.size())));
}
Series Series::str_len_bytes() const {
    return derived(dftu_series_str_len_bytes(handle_));
}
Series Series::str_len_chars() const {
    return derived(dftu_series_str_len_chars(handle_));
}
Series Series::str_find(dstd::StringView needle) const {
    return derived(dftu_series_str_find(
        handle_, needle.data(), static_cast<std::int32_t>(needle.size())));
}
Series Series::fnv1a() const { return derived(dftu_series_fnv1a(handle_)); }
Series Series::hex64_parse() const {
    return derived(dftu_series_hex64_parse(handle_));
}
Series Series::hex64_format() const {
    return derived(dftu_series_hex64_format(handle_));
}
Series Series::to_lowercase() const {
    return derived(dftu_series_to_lowercase(handle_));
}
Series Series::to_uppercase() const {
    return derived(dftu_series_to_uppercase(handle_));
}
Series Series::str_strip() const {
    return derived(dftu_series_str_strip(handle_));
}
Series Series::str_lstrip() const {
    return derived(dftu_series_str_lstrip(handle_));
}
Series Series::str_rstrip() const {
    return derived(dftu_series_str_rstrip(handle_));
}
Series Series::str_replace(dstd::StringView pat, dstd::StringView repl) const {
    return derived(dftu_series_str_replace(
        handle_, pat.data(), static_cast<std::int32_t>(pat.size()), repl.data(),
        static_cast<std::int32_t>(repl.size())));
}
Series Series::str_replace_all(dstd::StringView pat,
                               dstd::StringView repl) const {
    return derived(dftu_series_str_replace_all(
        handle_, pat.data(), static_cast<std::int32_t>(pat.size()), repl.data(),
        static_cast<std::int32_t>(repl.size())));
}
Series Series::str_slice(std::int64_t start, std::int64_t length) const {
    return derived(dftu_series_str_slice(handle_, start, length));
}
Series Series::str_slice_stop(std::int64_t start, std::int64_t stop) const {
    return derived(dftu_series_str_slice_stop(handle_, start, stop));
}
Series Series::str_pad_start(std::int64_t width, char fill) const {
    return derived(dftu_series_str_pad_start(handle_, width, fill));
}
Series Series::str_pad_end(std::int64_t width, char fill) const {
    return derived(dftu_series_str_pad_end(handle_, width, fill));
}
Series Series::str_zfill(std::int64_t width) const {
    return derived(dftu_series_str_zfill(handle_, width));
}
Series Series::str_split(dstd::StringView sep, std::int64_t max_splits,
                         bool from_right) const {
    return derived(dftu_series_str_split_n(
        handle_, sep.data(), static_cast<std::int32_t>(sep.size()), max_splits,
        from_right ? 1 : 0));
}
Series Series::str_extract(dstd::StringView pattern, std::int64_t group) const {
    return derived(dftu_series_str_extract(
        handle_, pattern.data(), static_cast<std::int32_t>(pattern.size()),
        group));
}
Series Series::str_regex_replace(dstd::StringView pattern,
                                 dstd::StringView to) const {
    return derived(dftu_series_str_regex_replace(
        handle_, pattern.data(), static_cast<std::int32_t>(pattern.size()),
        to.data(), static_cast<std::int32_t>(to.size())));
}
Series Series::list_size() const {
    return derived(dftu_series_list_len(handle_));
}
Series Series::list_get(std::int64_t index) const {
    return derived(dftu_series_list_get(handle_, index));
}
namespace {
std::int32_t sv_size(dstd::StringView s) {
    return static_cast<std::int32_t>(s.size());
}
}  // namespace
Series Series::list_join(dstd::StringView sep) const {
    return derived(dftu_series_list_join(handle_, sep.data(), sv_size(sep)));
}
Series Series::str_case(std::int32_t op) const {
    return derived(dftu_series_str_case(handle_, op));
}
Series Series::str_is(std::int32_t cls) const {
    return derived(dftu_series_str_is(handle_, cls));
}
Series Series::str_count(dstd::StringView pat) const {
    return derived(dftu_series_str_count(handle_, pat.data(), sv_size(pat)));
}
Series Series::str_rfind(dstd::StringView needle) const {
    return derived(
        dftu_series_str_rfind(handle_, needle.data(), sv_size(needle)));
}
Series Series::str_remove_prefix(dstd::StringView prefix) const {
    return derived(
        dftu_series_str_remove_prefix(handle_, prefix.data(), sv_size(prefix)));
}
Series Series::str_remove_suffix(dstd::StringView suffix) const {
    return derived(
        dftu_series_str_remove_suffix(handle_, suffix.data(), sv_size(suffix)));
}
Series Series::str_repeat(std::int64_t n) const {
    return derived(dftu_series_str_repeat(handle_, n));
}
Series Series::str_center(std::int64_t width, char fill) const {
    return derived(dftu_series_str_center(handle_, width, fill));
}
Series Series::str_cat(const Series& other) const {
    if (has_index() && other.has_index() && !same_labels(*this, other))
        return Series{};
    Series out = derived(dftu_series_str_cat(handle_, other.handle_));
    if (out.valid() && !out.has_index() && other.has_index())
        out = out.with_index_of(other);
    return out;
}
Series Series::str_findall(dstd::StringView pattern) const {
    return derived(
        dftu_series_str_findall(handle_, pattern.data(), sv_size(pattern)));
}
Series Series::str_partition(dstd::StringView sep, bool from_right) const {
    return derived(dftu_series_str_partition(handle_, sep.data(), sv_size(sep),
                                             from_right ? 1 : 0));
}
Series Series::str_normalize(std::int32_t form) const {
    return derived(dftu_series_str_normalize(handle_, form));
}
Series Series::str_translate(const Series& from, const Series& to) const {
    return derived(
        dftu_series_str_translate(handle_, from.handle_, to.handle_));
}
Series Series::str_wrap(std::int64_t width, std::int32_t flags) const {
    return derived(dftu_series_str_wrap(handle_, width, flags));
}
Series Series::dt_part(std::int32_t part, std::int32_t unit) const {
    return derived(dftu_series_dt_part(handle_, part, unit));
}
Series Series::dt_round(std::int64_t every, std::int32_t mode) const {
    return derived(dftu_series_dt_round(handle_, every, mode));
}
Series Series::dt_format(dstd::StringView fmt, TimeUnit unit) const {
    return derived(dftu_series_dt_format(handle_, fmt.data(), sv_size(fmt),
                                         static_cast<std::int32_t>(unit)));
}
Series Series::dt_as_unit(TimeUnit unit, std::int32_t mode) const {
    return derived(
        dftu_series_dt_as_unit(handle_, static_cast<std::int32_t>(unit), mode));
}
Series Series::dt_date() const { return derived(dftu_series_dt_date(handle_)); }
Series Series::dt_time() const { return derived(dftu_series_dt_time(handle_)); }
Series Series::with_timezone(dstd::StringView tz) const {
    return derived(dftu_series_with_timezone(
        handle_, tz.data(), static_cast<std::int32_t>(tz.size())));
}
Series Series::tz_localize(dstd::StringView tz, std::int32_t ambiguous,
                           std::int32_t nonexistent, std::int64_t shift) const {
    return derived(dftu_series_tz_localize(handle_, tz.data(),
                                           static_cast<std::int32_t>(tz.size()),
                                           ambiguous, nonexistent, shift));
}
Series Series::floordiv(const Series& other) const {
    return paired(other, [](const dftu_series* a, const dftu_series* b) {
        return dftu_series_floordiv(a, b);
    });
}
Series Series::mod(const Series& other) const {
    return paired(other, [](const dftu_series* a, const dftu_series* b) {
        return dftu_series_mod(a, b);
    });
}
Series Series::pow(const Series& other) const {
    return paired(other, [](const dftu_series* a, const dftu_series* b) {
        return dftu_series_pow(a, b);
    });
}
Series Series::ffill() const { return derived(dftu_series_ffill(handle_)); }
Series Series::bfill() const { return derived(dftu_series_bfill(handle_)); }

Series Series::logical_and(const Series& o) const {
    return paired(o, [](const dftu_series* a, const dftu_series* b) {
        return dftu_series_logical(a, b, DFTU_LOGICAL_AND);
    });
}
Series Series::logical_or(const Series& o) const {
    return paired(o, [](const dftu_series* a, const dftu_series* b) {
        return dftu_series_logical(a, b, DFTU_LOGICAL_OR);
    });
}
Series Series::logical_not() const {
    return derived(dftu_series_logical_not(handle_));
}

}  // namespace dftracer::utils::dataframe
