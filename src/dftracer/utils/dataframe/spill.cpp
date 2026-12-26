// SPDX-License-Identifier: MIT
// The _advanced create functions take the tracked allocator.
#define ZSTD_STATIC_LINKING_ONLY
#include <dftracer/utils/common/config.h>
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/filesystem_info.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/common/spill_dir.h>
#include <dftracer/utils/common/str_format.h>
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/internal/child_range.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/internal/view_builder.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/ascii.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/file_buffer.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/ptr_hash.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/pool.h>
#include <fcntl.h>
#include <sys/mman.h>
#include <unistd.h>
#include <zstd.h>

#include <algorithm>
#include <atomic>
#include <cstring>
#include <stdexcept>
#include <utility>

namespace dftracer::utils::dataframe::spill {

namespace {

template <class T>
void put_pod(dstd::String& out, T v) {
    out.append(reinterpret_cast<const char*>(&v), sizeof(T));
}

// The bytes of a blob being read. A read past the end sets `bad` and gives
// zeros, so the reader checks once per column instead of once per field.
struct In {
    const std::uint8_t*& p;
    const std::uint8_t* end;
    bool bad = false;
};

template <class T>
T get_pod(In& in) {
    if (in.bad || static_cast<std::size_t>(in.end - in.p) < sizeof(T)) {
        in.bad = true;
        return T{};
    }
    T v;
    std::memcpy(&v, in.p, sizeof(T));
    in.p += sizeof(T);
    return v;
}

void put_bytes(dstd::String& out, const void* data, std::size_t n) {
    out.append(static_cast<const char*>(data), n);
}

const std::uint8_t* take_bytes(In& in, std::size_t n) {
    if (in.bad || static_cast<std::size_t>(in.end - in.p) < n) {
        in.bad = true;
        return nullptr;
    }
    const std::uint8_t* start = in.p;
    in.p += n;
    return start;
}

dstd::Unexpected<dstd::Error> truncated_read() {
    return common::make_error<"spill: truncated read">(
        common::ErrorCode::Parse);
}

dstd::Unexpected<dstd::Error> short_run_read() {
    return common::make_error<"spill: short run read">(common::ErrorCode::Io);
}

// Validity bitmap (Arrow layout, 1 = valid) built from per-row null flags.
dstd::Vector<std::uint8_t> validity_bitmap(const Series& s) {
    const std::int64_t n = s.length();
    dstd::Vector<std::uint8_t> bits(static_cast<std::size_t>((n + 7) / 8), 0);
    for (std::int64_t i = 0; i < n; ++i)
        if (!s.is_null(i))
            bits[static_cast<std::size_t>(i >> 3)] |=
                static_cast<std::uint8_t>(1u << (i & 7));
    return bits;
}

}  // namespace

namespace {
void add_new_bytes(const dftu_series* c, BufferExtents& seen,
                   std::size_t& total) {
    auto add = [&](const BufferView& b) {
        if (!b.block()) return;
        auto& extent = seen[b.data()];
        if (b.size() <= extent) return;
        total = dstd::bits::add_sat(total, b.size() - extent);
        extent = b.size();
    };
    add(c->data);
    add(c->offsets);
    add(c->validity);
    // Slices share an immutable list of data buffers. Walk it once.
    if (c->blobs && seen.try_emplace(c->blobs.get(), 0).second)
        for (const auto& b : *c->blobs) add(b);
    for (const auto& n : c->nested)
        if (n.series) add_new_bytes(n.series.get(), seen, total);
}
}  // namespace

std::size_t new_buffer_bytes(dstd::Span<const Series> cols,
                             BufferExtents& seen) {
    std::size_t total = 0;
    for (const Series& c : cols)
        if (c.valid()) add_new_bytes(c.handle(), seen, total);
    return total;
}

std::size_t columns_bytes(dstd::Span<const Series> cols) {
    std::size_t total = 0;
    for (const Series& c : cols) {
        const std::int64_t n = c.length();
        const TypeId t = c.type();
        const bool nested = t == TypeId::List || t == TypeId::LargeList ||
                            t == TypeId::FixedSizeList || t == TypeId::Map ||
                            t == TypeId::Struct;
        if (nested && c.encoding() == Encoding::Constant) {
            // One value for every row, at its bytes once made flat.
            total = dstd::bits::add_sat<std::size_t>(
                total, dstd::bits::mul_sat<std::size_t>(
                           static_cast<std::size_t>(n),
                           static_cast<std::size_t>(
                               dftu_series_buffer_bytes(c.handle()))));
        } else if (c.encoding() == Encoding::Dictionary ||
                   c.encoding() == Encoding::View ||
                   c.encoding() == Encoding::Chunked ||
                   c.encoding() == Encoding::Selection || nested) {
            // A nested column's bytes are mostly in its children.
            total = dstd::bits::add_sat<std::size_t>(
                total,
                static_cast<std::size_t>(dftu_series_buffer_bytes(c.handle())));
        } else if (c.encoding() == Encoding::Constant && n > 0 &&
                   (t == TypeId::String || t == TypeId::Binary ||
                    is_wide_offset_type(t))) {
            // One value for every row, at the bytes each row takes once
            // made flat.
            std::size_t one = 0;
            if (is_wide_offset_type(t)) {
                const std::int64_t* offs = c.offsets64();
                if (offs != nullptr)
                    one = static_cast<std::size_t>(offs[1] - offs[0]);
                one += sizeof(std::int64_t);
            } else {
                const std::int32_t* offs = dftu_series_offsets(c.handle());
                if (offs != nullptr)
                    one = static_cast<std::size_t>(offs[1] - offs[0]);
                one += sizeof(std::int32_t);
            }
            total = dstd::bits::add_sat<std::size_t>(
                total, dstd::bits::mul_sat<std::size_t>(
                           static_cast<std::size_t>(n), one));
        } else if (is_wide_offset_type(t)) {  // LargeString / LargeBinary
            const std::int64_t* offs = c.offsets64();
            total = dstd::bits::add_sat<std::size_t>(
                total, static_cast<std::size_t>(n + 1) * sizeof(std::int64_t) +
                           (n > 0 && offs != nullptr
                                ? static_cast<std::size_t>(offs[n] - offs[0])
                                : 0));
        } else if (t == TypeId::String || t == TypeId::Binary) {
            const std::int32_t* offs = dftu_series_offsets(c.handle());
            total = dstd::bits::add_sat<std::size_t>(
                total, static_cast<std::size_t>(n + 1) * sizeof(std::int32_t) +
                           (n > 0 && offs != nullptr
                                ? static_cast<std::size_t>(offs[n] - offs[0])
                                : 0));
        } else if (t == TypeId::FixedSizeBinary) {
            total = dstd::bits::add_sat<std::size_t>(
                total, dstd::bits::mul_sat<std::size_t>(
                           static_cast<std::size_t>(n),
                           static_cast<std::size_t>(
                               dftu_series_fixed_size(c.handle()))));
        } else {
            total = dstd::bits::add_sat<std::size_t>(total, buffer_bytes(t, n));
        }
    }
    return total;
}

namespace {

// Cursor replaying a Spool: in-memory morsels first, then the spilled run.
class SpoolReader : public Cursor {
   public:
    SpoolReader(const dstd::Vector<Morsel>* mem, dstd::SharedPtr<Reader> disk,
                const dstd::Vector<std::uint64_t>* offsets)
        : mem_(mem), disk_(std::move(disk)), offsets_(offsets) {}
    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        MorselResult mem;
        if (try_next(max_rows, mem)) co_return std::move(mem);
        if (at_ == offsets_->size()) co_return dstd::nullopt;
        const auto sought = disk_->seek((*offsets_)[at_++]);
        if (!sought) co_return sought.error();
        co_return co_await disk_->next(max_rows);
    }

    // True only while replaying the in-memory prefix, which shares buffers and
    // never suspends. Once that is drained the run continues on disk, where
    // next() must do the awaiting.
    bool try_next(std::int64_t, MorselResult& out) override {
        if (pos_ >= mem_->size()) return false;
        const Morsel& m = (*mem_)[pos_++];
        Morsel o;
        o.rows = m.rows;
        o.columns.reserve(m.columns.size());
        for (const Series& c : m.columns) o.columns.push_back(c.share());
        out = std::move(o);
        return true;
    }

   private:
    const dstd::Vector<Morsel>* mem_;
    std::size_t pos_ = 0;
    dstd::SharedPtr<Reader> disk_;
    const dstd::Vector<std::uint64_t>* offsets_;
    std::size_t at_ = 0;
};

// Cursor replaying two spool cursors in turn, the first to its end.
class SpoolRunPair : public Cursor {
   public:
    SpoolRunPair(dstd::UniquePtr<Cursor> first, dstd::UniquePtr<Cursor> second)
        : first_(std::move(first)), second_(std::move(second)) {}

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        if (first_) {
            auto result = co_await first_->next(max_rows);
            if (!result || *result) co_return std::move(result);
            first_.reset();
        }
        co_return co_await second_->next(max_rows);
    }

   private:
    dstd::UniquePtr<Cursor> first_;
    dstd::UniquePtr<Cursor> second_;
};

// Cursor replaying a Spool backwards: the spilled morsels from the last, then
// the in-memory ones from the last.
class SpoolReverseReader : public Cursor {
   public:
    SpoolReverseReader(const dstd::Vector<Morsel>* mem,
                       dstd::SharedPtr<Reader> disk,
                       dstd::Vector<std::uint64_t> offsets)
        : mem_(mem),
          offsets_(std::move(offsets)),
          left_(mem->size()),
          disk_(std::move(disk)) {}
    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        if (!offsets_.empty()) {
            const auto sought = disk_->seek(offsets_.back());
            if (!sought) co_return sought.error();
            offsets_.pop_back();
            co_return co_await disk_->next(max_rows);
        }
        if (left_ == 0) co_return dstd::nullopt;
        const Morsel& m = (*mem_)[--left_];
        Morsel o;
        o.rows = m.rows;
        o.columns.reserve(m.columns.size());
        for (const Series& c : m.columns) o.columns.push_back(c.share());
        co_return std::move(o);
    }

   private:
    const dstd::Vector<Morsel>* mem_;
    dstd::Vector<std::uint64_t> offsets_;
    std::size_t left_;
    dstd::SharedPtr<Reader> disk_;
};

}  // namespace

namespace {

// The first byte holds the JSON flag in bit 0 and, in bit 1, that a name
// follows the time zone, so an unnamed column keeps its bytes.
constexpr std::uint8_t TRAILER_JSON = 1;
constexpr std::uint8_t TRAILER_NAMED = 2;

void put_series_trailer(dstd::String& out, const Series& s) {
    const dftu_series& h = *s.handle();
    const dstd::StringView name = s.name();
    put_pod<std::uint8_t>(
        out, static_cast<std::uint8_t>((h.json() ? TRAILER_JSON : 0) |
                                       (name.empty() ? 0 : TRAILER_NAMED)));
    put_pod<std::int32_t>(out, static_cast<std::int32_t>(h.time_unit()));
    put_pod<std::uint32_t>(out,
                           static_cast<std::uint32_t>(h.timezone().size()));
    put_bytes(out, h.timezone().data(), h.timezone().size());
    if (name.empty()) return;
    put_pod<std::uint32_t>(out, static_cast<std::uint32_t>(name.size()));
    put_bytes(out, name.data(), name.size());
}

// Offsets are written from 0, so a slice that shares its parent's buffers
// costs only its own bytes.
template <class Off>
void put_offsets_and_data(dstd::String& out, const Off* offs, std::int64_t n,
                          const std::uint8_t* data) {
    const Off base = n > 0 ? offs[0] : Off{0};
    const std::int64_t nbytes = n > 0 ? offs[n] - base : 0;
    put_pod<std::int64_t>(out, nbytes);
    for (std::int64_t i = 0; i <= n; ++i)
        put_pod<Off>(out, n > 0 ? static_cast<Off>(offs[i] - base) : Off{0});
    if (nbytes > 0)
        put_bytes(out, data + base, static_cast<std::size_t>(nbytes));
}

}  // namespace

dstd::Result<void> put_series(dstd::String& out, const Series& s_in) {
    Series s =
        s_in.encoding() == Encoding::Flat ? s_in.share() : s_in.materialize();
    const TypeId t = s.type();
    const std::int64_t n = s.length();
    const std::int64_t nulls = s.null_count();
    put_pod<std::int32_t>(out, static_cast<std::int32_t>(t));
    put_pod<std::int64_t>(out, n);
    put_pod<std::int64_t>(out, nulls);
    if (nulls > 0) {
        dstd::Vector<std::uint8_t> v = validity_bitmap(s);
        put_bytes(out, v.data(), v.size());
    }
    if (t == TypeId::FixedSizeList) {
        const std::int32_t width = s.handle()->fixed_size();
        put_pod<std::int32_t>(out, width);
        auto values =
            child_range<false, "spill: cannot gather a {} list child">(
                s.child(0), 0, n * width);
        if (!values) return values.error();
        auto put = put_series(out, *values);
        if (!put) return put;
        put_series_trailer(out, s);
        return {};
    }
    if (t == TypeId::List || t == TypeId::LargeList || t == TypeId::Map) {
        const bool wide = t == TypeId::LargeList;
        dstd::Vector<std::int64_t> offs(static_cast<std::size_t>(n + 1));
        for (std::int64_t i = 0; i <= n; ++i)
            offs[static_cast<std::size_t>(i)] =
                wide ? s.offsets64()[i] : s.offsets()[i];
        const std::int64_t base = offs.front();
        for (auto& o : offs) o -= base;
        for (const std::int64_t o : offs)
            if (wide)
                put_pod<std::int64_t>(out, o);
            else
                put_pod<std::int32_t>(out, static_cast<std::int32_t>(o));
        auto values =
            child_range<false, "spill: cannot gather a {} list child">(
                s.child(0), base, offs.back());
        if (!values) return values.error();
        auto put = put_series(out, *values);
        if (!put) return put;
        put_series_trailer(out, s);
        return {};
    }
    if (t == TypeId::Struct) {
        const std::int64_t fields = s.num_children();
        put_pod<std::int32_t>(out, static_cast<std::int32_t>(fields));
        for (std::int64_t i = 0; i < fields; ++i) {
            const dstd::String name = s.field_name(i);
            put_pod<std::uint32_t>(out,
                                   static_cast<std::uint32_t>(name.size()));
            put_bytes(out, name.data(), name.size());
            auto put = put_series(out, s.child(i));
            if (!put) return put;
        }
        put_series_trailer(out, s);
        return {};
    }
    if (t == TypeId::Decimal128 || t == TypeId::Decimal256) {
        // read_f64 divides by 10^decimal_scale, so it must round-trip too.
        const DataType dt = s.data_type();
        put_pod<std::int32_t>(out, dt.decimal_precision());
        put_pod<std::int32_t>(out, dt.decimal_scale());
        put_bytes(out, dftu_series_data(s.handle()), buffer_bytes(t, n));
    } else if (t == TypeId::FixedSizeBinary) {
        const std::int32_t width = dftu_series_fixed_size(s.handle());
        put_pod<std::int32_t>(out, width);
        put_bytes(
            out, dftu_series_data(s.handle()),
            static_cast<std::size_t>(n) * static_cast<std::size_t>(width));
    } else if (is_wide_offset_type(t)) {  // LargeString / LargeBinary
        put_offsets_and_data(
            out, s.offsets64(), n,
            static_cast<const std::uint8_t*>(dftu_series_data(s.handle())));
    } else if (!byte_width(t)) {  // String / Binary
        put_offsets_and_data(
            out, dftu_series_offsets(s.handle()), n,
            static_cast<const std::uint8_t*>(dftu_series_data(s.handle())));
    } else {
        const std::size_t bytes = buffer_bytes(t, n);
        put_bytes(out, dftu_series_data(s.handle()), bytes);
    }
    put_series_trailer(out, s);
    return {};
}

namespace {

dstd::Result<Series> get_series_data(In& in);

// Gives `col` a copy of the validity bits read for it, when there are nulls.
void set_validity(dftu_series* col, const std::uint8_t* validity,
                  std::int64_t n, std::int64_t nulls) {
    if (validity == nullptr) return;
    col->validity = copy_bitmap(validity, n);
    col->null_count = nulls;
}

dstd::Result<Series> get_series_in(In& in) {
    auto data = get_series_data(in);
    if (!data) return data;
    Series s = std::move(*data);
    const std::uint8_t flags = get_pod<std::uint8_t>(in);
    const bool json = (flags & TRAILER_JSON) != 0;
    const auto unit = static_cast<TimeUnit>(get_pod<std::int32_t>(in));
    const auto zone_bytes = get_pod<std::uint32_t>(in);
    const auto* zone = take_bytes(in, zone_bytes);
    std::uint32_t name_bytes = 0;
    const std::uint8_t* name = nullptr;
    if ((flags & TRAILER_NAMED) != 0) {
        name_bytes = get_pod<std::uint32_t>(in);
        name = take_bytes(in, name_bytes);
    }
    if (in.bad) return truncated_read();
    dftu_series* h = s.handle();
    if (name_bytes > 0)
        h->name = dstd::SharedString{
            dstd::StringView{reinterpret_cast<const char*>(name), name_bytes}};
    h->set_json(json);
    h->set_time_unit(unit);
    h->set_timezone(
        dstd::StringView(reinterpret_cast<const char*>(zone), zone_bytes));
    return s;
}

}  // namespace

dstd::Result<Series> get_series(const std::uint8_t*& p,
                                const std::uint8_t* end) {
    In in{p, end};
    return get_series_in(in);
}

namespace {

dstd::Result<Series> get_series_data(In& in) {
    const auto type = static_cast<TypeId>(get_pod<std::int32_t>(in));
    const std::int64_t n = get_pod<std::int64_t>(in);
    const std::int64_t nulls = get_pod<std::int64_t>(in);
    if (in.bad) return truncated_read();
    const std::uint8_t* validity = nullptr;
    if (nulls > 0)
        validity = take_bytes(in, static_cast<std::size_t>((n + 7) / 8));
    if (in.bad) return truncated_read();
    const auto dt = static_cast<dftu_dtype>(static_cast<std::int32_t>(type));
    if (type == TypeId::FixedSizeList) {
        const auto width = get_pod<std::int32_t>(in);
        if (in.bad) return truncated_read();
        auto child = get_series_in(in);
        if (!child) return child;
        auto* col = new dftu_series();
        col->type = type;
        col->encoding = Encoding::Flat;
        col->length = n;
        col->set_fixed_size(width);
        col->set_child(adopt_series(child->release()));
        set_validity(col, validity, n, nulls);
        return Series{col};
    }
    if (type == TypeId::List || type == TypeId::LargeList ||
        type == TypeId::Map) {
        const bool wide = type == TypeId::LargeList;
        const std::size_t width =
            wide ? sizeof(std::int64_t) : sizeof(std::int32_t);
        const std::size_t off_bytes = static_cast<std::size_t>(n + 1) * width;
        const std::uint8_t* offs = take_bytes(in, off_bytes);
        if (in.bad) return truncated_read();
        auto child = get_series_in(in);
        if (!child) return child;
        auto* col = new dftu_series();
        col->type = type;
        col->encoding = Encoding::Flat;
        col->length = n;
        auto buffer = new_buffer(off_bytes);
        if (off_bytes != 0) std::memcpy(writable(buffer), offs, off_bytes);
        col->offsets = std::move(buffer);
        col->set_child(adopt_series(child->release()));
        set_validity(col, validity, n, nulls);
        return Series{col};
    }
    if (type == TypeId::Struct) {
        const auto fields = get_pod<std::int32_t>(in);
        if (in.bad) return truncated_read();
        auto* col = new dftu_series();
        col->type = type;
        col->encoding = Encoding::Flat;
        col->length = n;
        // Frees the column on a failed read.
        Series owner{col};
        for (std::int32_t i = 0; i < fields; ++i) {
            const auto name_bytes = get_pod<std::uint32_t>(in);
            const auto* name = take_bytes(in, name_bytes);
            if (in.bad) return truncated_read();
            dstd::String field(reinterpret_cast<const char*>(name), name_bytes);
            auto child = get_series_in(in);
            if (!child) return child;
            col->nested.push_back(
                {adopt_series(child->release()), std::move(field)});
        }
        set_validity(col, validity, n, nulls);
        return owner;
    }
    if (type == TypeId::Decimal128 || type == TypeId::Decimal256) {
        const std::int32_t precision = get_pod<std::int32_t>(in);
        const std::int32_t scale = get_pod<std::int32_t>(in);
        const std::size_t bytes = buffer_bytes(type, n);
        const std::uint8_t* data = take_bytes(in, bytes);
        if (in.bad) return truncated_read();
        auto* col = new dftu_series();
        col->type = type;
        col->encoding = Encoding::Flat;
        col->length = n;
        col->set_decimal(precision, scale);
        col->data = copy_buffer(data, bytes);
        set_validity(col, validity, n, nulls);
        return Series{col};
    }
    if (type == TypeId::FixedSizeBinary) {
        const std::int32_t width = get_pod<std::int32_t>(in);
        const std::size_t bytes =
            static_cast<std::size_t>(n) * static_cast<std::size_t>(width);
        const std::uint8_t* data = take_bytes(in, bytes);
        if (in.bad) return truncated_read();
        auto* col = new dftu_series();
        col->type = type;
        col->encoding = Encoding::Flat;
        col->length = n;
        col->set_fixed_size(width);
        col->data = copy_buffer(data, bytes);
        set_validity(col, validity, n, nulls);
        return Series{col};
    }
    if (is_wide_offset_type(type) || !byte_width(type)) {
        // String, Binary, LargeString and LargeBinary. The offsets sit at any
        // byte of the blob, so they are copied, never read in place.
        const std::size_t width = is_wide_offset_type(type)
                                      ? sizeof(std::int64_t)
                                      : sizeof(std::int32_t);
        const std::int64_t nbytes = get_pod<std::int64_t>(in);
        const std::size_t off_bytes = static_cast<std::size_t>(n + 1) * width;
        const std::uint8_t* offs = take_bytes(in, off_bytes);
        const std::uint8_t* data =
            take_bytes(in, static_cast<std::size_t>(nbytes));
        if (in.bad) return truncated_read();
        auto* col = new dftu_series();
        col->type = type;
        col->encoding = Encoding::Flat;
        col->length = n;
        col->offsets = copy_buffer(offs, off_bytes);
        col->data = copy_buffer(data, static_cast<std::size_t>(nbytes));
        set_validity(col, validity, n, nulls);
        return Series{col};
    }
    const std::size_t bytes = buffer_bytes(type, n);
    const std::uint8_t* data = take_bytes(in, bytes);
    if (in.bad) return truncated_read();
    return Series{dftu_series_new_flat(dt, data, n, validity)};
}

}  // namespace

namespace {

constexpr std::size_t REGION_ALIGN = 64;

struct Mapping : dftracer::utils::dstd::HeapObject {
    void* addr;
    std::size_t bytes;
};

void unmap(void* context) {
    auto* m = static_cast<Mapping*>(context);
    ::munmap(m->addr, m->bytes);
    delete m;
}

struct Piece {
    const void* src = nullptr;
    std::size_t bytes = 0;
    std::size_t at = 0;
    dstd::Vector<std::uint8_t> owned;
};

struct ColumnPlan {
    Series flat;
    // Whether the values behind the rows of `flat` stay in memory.
    bool is_shared = false;
    Piece text, validity, offsets, data;
    BufferView rebased_offsets;
};

// The views of a VIEW column, or the row numbers of a selection over one, when
// a flat copy of `c` would take far more than it holds in memory, else an
// invalid Series.
Series repeated_views(const Series& c) {
    constexpr std::size_t FAR_ABOVE = 8;
    constexpr std::int32_t VIEW_BYTES = 16;
    const dftu_series& h = *c.handle();
    const bool is_selection = h.encoding == Encoding::Selection && h.child();
    if ((is_selection ? h.child()->encoding : h.encoding) != Encoding::View ||
        flat_bytes(c) / FAR_ABOVE <=
            static_cast<std::size_t>(dftu_series_buffer_bytes(&h)))
        return Series{};
    Series rows{new_flat_like(
        h, is_selection ? TypeId::Int64 : TypeId::FixedSizeBinary, 0)};
    if (!is_selection) rows.handle()->set_fixed_size(VIEW_BYTES);
    rows.handle()->data = h.data;
    return rows;
}

bool is_one_text(const Series& c) {
    if (c.encoding() != Encoding::View || c.length() < 2 || c.null_count() != 0)
        return false;
    const auto first = c.string_at(0);
    std::int64_t row = 1;
    while (row < c.length() && c.string_at(row) == first) ++row;
    return row == c.length();
}

// The rows of `c`, all one text, as views of one copy of it.
Series views_of_one_text(const Series& c) {
    const Series one = c.slice(0, 1).materialize();
    ViewBuilder views;
    views.reserve(c.length());
    for (std::int64_t i = 0; i < c.length(); ++i)
        views.append_row(*one.handle(), 0);
    Series out = views.finish(c.type(), c.is_json());
    adopt_type_from(*out.handle(), *c.handle());
    return out;
}

}  // namespace

void restore_shared(dftu_series& codes, const dftu_series& original) {
    adopt_type_from(codes, original);
    if (codes.is_chunked()) {
        codes.null_count = 0;
        for (auto& chunk : codes.nested) {
            restore_shared(*chunk.series, original);
            codes.null_count += dftu_series_null_count(chunk.series.get());
        }
    } else {
        codes.encoding = original.encoding;
        codes.arrow_dictionary = original.arrow_dictionary;
        codes.blobs = original.blobs;
        codes.set_child(original.child());
    }
}

PartFile::PartFile(dstd::UniquePtr<common::SpillFile> file)
    : file_(std::move(file)) {}

dstd::Result<dstd::UniquePtr<PartFile>> PartFile::create() {
    auto file = common::SpillFile::create();
    if (!file) return file.error();
    return dstd::make_unique<PartFile>(std::move(*file));
}

PartFile::~PartFile() = default;

dstd::Result<dstd::Vector<Series>> PartFile::append(
    dstd::Span<const Series> cols) {
    dstd::Vector<ColumnPlan> plans(cols.size());
    std::size_t at = 0;
    bool has_one_text = false;
    const auto place = [&at](Piece& p, const void* src, std::size_t bytes) {
        p.src = src;
        p.bytes = bytes;
        p.at = at;
        at = dstd::bits::align_up(at + bytes, REGION_ALIGN);
    };
    for (std::size_t i = 0; i < cols.size(); ++i) {
        const Series& c = cols[i];
        ColumnPlan& cp = plans[i];
        if (is_nested(c.type()) || c.length() == 0 ||
            c.encoding() == Encoding::Constant)
            continue;
        if (is_one_text(c)) {
            cp.flat = views_of_one_text(c);
            has_one_text = true;
            const dftu_series& views = *cp.flat.handle();
            if (!views.blobs->empty())
                place(cp.text, views.blobs->front().data(),
                      views.blobs->front().size());
            place(cp.data, views.data.data(), views.data.size());
            continue;
        }
        if (c.encoding() == Encoding::Dictionary)
            cp.flat = Series{dftu_series_dictionary_codes(c.handle())};
        else
            cp.flat = repeated_views(c);
        cp.is_shared = cp.flat.valid();
        if (!cp.is_shared)
            cp.flat =
                c.encoding() == Encoding::Flat ? c.share() : c.materialize();
        const Series& s = cp.flat;
        const TypeId t = s.type();
        const std::int64_t n = s.length();
        if (s.null_count() > 0) {
            cp.validity.owned = validity_bitmap(s);
            place(cp.validity, cp.validity.owned.data(),
                  cp.validity.owned.size());
        }
        std::size_t nbytes;
        const std::uint8_t* data =
            static_cast<const std::uint8_t*>(dftu_series_data(s.handle()));
        const auto place_offsets = [&](const auto* offs) {
            using Off = std::remove_const_t<
                std::remove_pointer_t<std::remove_reference_t<decltype(offs)>>>;
            place(cp.offsets, offs,
                  static_cast<std::size_t>(n + 1) * sizeof(Off));
            const Off base = offs[0];
            nbytes = static_cast<std::size_t>(offs[n] - base);
            if (base == 0) return;
            cp.rebased_offsets =
                new_buffer(static_cast<std::size_t>(n + 1) * sizeof(Off));
            Off* dst = reinterpret_cast<Off*>(writable(cp.rebased_offsets));
            for (std::int64_t k = 0; k <= n; ++k) dst[k] = offs[k] - base;
            cp.offsets.src = dst;
            data += base;
        };
        if (is_wide_offset_type(t)) {
            place_offsets(s.offsets64());
        } else if (!byte_width(t) && t != TypeId::FixedSizeBinary &&
                   t != TypeId::Decimal128 && t != TypeId::Decimal256) {
            place_offsets(dftu_series_offsets(s.handle()));
        } else if (t == TypeId::FixedSizeBinary) {
            nbytes =
                static_cast<std::size_t>(n) *
                static_cast<std::size_t>(dftu_series_fixed_size(s.handle()));
        } else {
            nbytes = buffer_bytes(t, n);
        }
        place(cp.data, data, nbytes);
    }

    const long page_size = ::sysconf(_SC_PAGESIZE);
    const std::size_t page =
        page_size > 0 ? static_cast<std::size_t>(page_size) : 4096;
    // Padding each compact part to a whole page can exceed the file limit.
    const std::size_t alignment = has_one_text ? REGION_ALIGN : page;
    const std::size_t region_bytes = dstd::bits::align_up(at, alignment);
    dstd::Vector<Series> out;
    out.reserve(cols.size());
    if (region_bytes == 0) {
        for (const Series& c : cols) out.push_back(c.share());
        return out;
    }
    const std::uint64_t base = file_->reserve(region_bytes, alignment);
    {
        coro::BlockingRegion blocking;
        for (const ColumnPlan& cp : plans)
            for (const Piece* p :
                 {&cp.text, &cp.validity, &cp.offsets, &cp.data})
                if (p->bytes != 0) {
                    const auto wrote =
                        file_->write_at(base + p->at, p->src, p->bytes);
                    if (!wrote) return wrote.error();
                }
        // The last bytes may be padding: extend so the mapped pages exist.
        const auto resized = file_->file().resize(base + region_bytes);
        if (!resized)
            return common::spill_error("extend a file in", file_->dir(),
                                       resized.error());
    }
    const std::size_t prefix = has_one_text ? base % page : 0;
    const std::size_t mapped_bytes = prefix + region_bytes;
    void* map = ::mmap(nullptr, mapped_bytes, PROT_READ, MAP_SHARED,
                       file_->file().native_handle(),
                       static_cast<off_t>(base - prefix));
    if (map == MAP_FAILED)
        return common::spill_error("map a file in", file_->dir(),
                                   dstd::internal::errno_error(errno, "mmap"));
    Mapping* mapping = new Mapping{{}, map, mapped_bytes};
    memory::BlockRef region =
        memory::Block::borrow(map, mapped_bytes, unmap, mapping);
    const BufferView whole(std::move(region));
    const auto window = [&](const Piece& p) -> BufferView {
        if (p.bytes == 0) return new_buffer(0);
        return whole.slice(prefix + p.at, p.bytes);
    };
    for (std::size_t i = 0; i < cols.size(); ++i) {
        const ColumnPlan& cp = plans[i];
        if (!cp.flat.valid()) {
            out.push_back(cols[i].share());
            continue;
        }
        const dftu_series& h = *cp.flat.handle();
        auto* col = new dftu_series();
        col->type = h.type;
        col->length = h.length;
        col->encoding = h.encoding;
        if (h.blobs)
            col->blobs = dstd::make_shared<const dstd::Vector<BufferView>>(
                h.blobs->size(), window(cp.text));
        col->null_count = h.null_count;
        col->params = h.params;
        col->data = window(cp.data);
        if (cp.offsets.bytes != 0) col->offsets = window(cp.offsets);
        if (cp.validity.bytes != 0) col->validity = window(cp.validity);
        if (cp.is_shared) restore_shared(*col, *cols[i].handle());
        out.emplace_back(col);
    }
    return out;
}

Dir::Dir(common::ScopedSpillSubdir dir) : dir_(std::move(dir)) {}

dstd::Result<dstd::SharedPtr<Dir>> Dir::create() {
    auto dir = common::ScopedSpillSubdir::create("dftu_lazy");
    if (!dir) return dir.error();
    return dstd::make_shared<Dir>(std::move(*dir));
}

Dir::~Dir() = default;

int Dir::next_run() { return runs_.fetch_add(1); }

void Dir::remove_run(dstd::PathView path) const noexcept {
    const auto size = dstd::fs::file_size(path);
    const std::uint64_t bytes = size.has_value() ? *size : 0;
    const auto removed = dstd::fs::remove(path);
    if (removed.has_value() && *removed && bytes) dir_.charge().release(bytes);
}

dstd::Path Dir::run_path(int id) const {
    return dir_.path() / dstd::fmt<"run_{}.bin">(id);
}

dstd::Result<dstd::File> open_run_file(dstd::PathView path,
                                       dstd::Access access) {
    dstd::OpenOptions options;
    switch (access) {
        case dstd::Access::Read:
            break;
        case dstd::Access::Write:
            options.access = access;
            options.creation = dstd::Creation::AlwaysNew;
            break;
        default:
            dstd::fatal("spill: a run file opens only to read or to write");
    }
    coro::BlockingRegion blocking;
    auto file = dstd::File::open(path, options);
    if (!file)
        return common::spill_error(access == dstd::Access::Read
                                       ? "open a file in"
                                       : "create a file in",
                                   path.parent(), file.error());
    return file;
}

dstd::Result<dstd::File> open_whole_run(dstd::PathView path,
                                        std::uint64_t written) {
    auto file = open_run_file(path, dstd::Access::Read);
    if (!file) return file;
    coro::BlockingRegion blocking;
    const auto size = file->size();
    if (!size)
        return common::spill_error("read a file in", path.parent(),
                                   size.error());
    auto whole = common::check_spill_size(path, written, *size);
    if (!whole) return whole.error();
    return file;
}

dstd::Result<std::size_t> read_full(const dstd::File& file, dstd::PathView path,
                                    std::uint64_t offset,
                                    dstd::Span<std::uint8_t> out) {
    coro::BlockingRegion blocking;
    std::size_t got = 0;
    while (got < out.size()) {
        auto read = file.read_at(offset + got, out.subspan(got));
        if (!read)
            return common::spill_error("read a file in", path.parent(),
                                       read.error());
        if (*read == 0) break;
        got += *read;
    }
    return got;
}

namespace {

bool spill_compression_on(dstd::CStringView path) {
    const auto v = common::Env::get(common::constants::SPILL_COMPRESS_ENV);
    const auto is = [&](dstd::StringView a, dstd::StringView b = {},
                        dstd::StringView c = {}) {
        return v &&
               (::dftracer::utils::dstd::ascii_iequals(*v, a) ||
                (!b.empty() && ::dftracer::utils::dstd::ascii_iequals(*v, b)) ||
                (!c.empty() && ::dftracer::utils::dstd::ascii_iequals(*v, c)));
    };
    if (is("off", "0")) return false;
    if (is("on", "1", "zstd")) return true;
    return common::is_network_filesystem(common::filesystem_kind(path));
}

// A morsel smaller than this is not worth a compression call.
constexpr std::size_t COMPRESS_MIN_BYTES = 4096;
constexpr int COMPRESS_LEVEL = 1;

// Compresses `raw` into `out` and returns the bytes there. 0 when they would
// not be fewer or the memory is not there: the morsel then goes to disk raw.
// A morsel is one whole frame, so an open file holds no zstd state.
std::size_t compress(dstd::StringView raw, BufferView& out) {
    const std::size_t bound = ZSTD_compressBound(raw.size());
    const std::size_t state_bytes = ZSTD_estimateCCtxSize_usingCParams(
        ZSTD_getCParams(COMPRESS_LEVEL, raw.size(), 0));
    memory::Reservation room;
    if (memory::explicit_hard_cap() != 0) {
        room = memory::detail::current_pool().try_reserve(
            dstd::bits::add_sat(bound, state_bytes));
        if (!room) return 0;
    }
    BufferView state = try_new_buffer(state_bytes);
    out = try_new_buffer(bound);
    if (!state.block() || !out.block()) return 0;
    // The heap counts both now.
    room.release();
    const std::size_t n = ZSTD_compressCCtx(
        ZSTD_initStaticCCtx(writable(state), state_bytes), writable(out), bound,
        raw.data(), raw.size(), COMPRESS_LEVEL);
    return ZSTD_isError(n) || n >= raw.size() ? 0 : n;
}

// An aggregation run holds many small group states, so they are written
// through a buffer.
constexpr std::size_t AGG_RUN_WRITE_BUFFER_BYTES = 64 * 1024;

template <class T>
dstd::Span<std::uint8_t> bytes_of(T& value) {
    return {reinterpret_cast<std::uint8_t*>(&value), sizeof(T)};
}

}  // namespace

std::size_t decompress_bytes(std::size_t stored) {
    return dstd::bits::add_sat(stored, ZSTD_estimateDCtxSize());
}

Writer::Writer(dstd::File file, dstd::Path path)
    : file_(std::move(file)),
      path_(std::move(path)),
      charge_(common::ScopedSpillSubdir::charge_for(path_)) {}

dstd::Result<Writer> Writer::open(dstd::CStringView path) {
    auto file = open_run_file(path, dstd::Access::Write);
    if (!file) return file.error();
    Writer w(std::move(*file), dstd::Path(path));
    w.is_compressed_ = spill_compression_on(path);
    return w;
}

Writer::Writer(Writer&&) noexcept = default;
Writer& Writer::operator=(Writer&&) noexcept = default;
Writer::~Writer() = default;

// Each morsel is [stored bytes][raw bytes][payload]; the payload is zstd when
// the two differ.
dstd::Result<void> Writer::write(dstd::Span<const Series> cols,
                                 std::int64_t rows) {
    // Under the hard cap the encoded morsel is asked first. That is a column
    // made FLAT, the blob and the one twice its size as it grows, and for a
    // nested column the gather of its children too. A nested column also builds
    // an 8 B index for each child value when it is made FLAT and again when its
    // children are written, the 8 B offsets of each level it writes and of
    // its own rows, which can pass its bytes when the values are narrow.
    memory::Reservation room;
    if (memory::explicit_hard_cap() != 0) {
        std::size_t need = 0;
        constexpr std::size_t BLOB_COPIES = 3;
        constexpr std::size_t FLAT_COPY = 1;
        constexpr std::size_t CHILD_GATHER = 2;
        constexpr std::size_t FLAT_INDEXES = 2;
        constexpr std::size_t MADE_FLAT_INDEXES = 3;
        for (const Series& c : cols) {
            const bool nested = is_nested(c.type());
            const bool flat = c.encoding() == Encoding::Flat;
            const std::size_t copies = BLOB_COPIES + (flat ? 0 : FLAT_COPY) +
                                       (nested ? CHILD_GATHER : 0);
            need = dstd::bits::add_sat(
                need, dstd::bits::mul_sat(flat_bytes(c), copies));
            const bool repeated = nested && c.encoding() == Encoding::Constant;
            const auto column_rows = static_cast<std::size_t>(c.length());
            if (repeated) {
                constexpr std::size_t ROW_INDEXES = 2;
                need = dstd::bits::add_sat(
                    need, dstd::bits::mul_sat(
                              column_rows, ROW_INDEXES * sizeof(std::int64_t)));
            }
            if (nested)
                need = dstd::bits::add_sat(
                    need, dstd::bits::add_sat(
                              dstd::bits::mul_sat(
                                  dstd::bits::mul_sat(
                                      child_index_bytes(c),
                                      repeated ? column_rows : std::size_t{1}),
                                  flat ? FLAT_INDEXES : MADE_FLAT_INDEXES),
                              dstd::bits::mul_sat(
                                  static_cast<std::size_t>(c.length()) + 1,
                                  sizeof(std::int64_t))));
        }
        room = memory::detail::current_pool().try_reserve(need);
        if (!room)
            return dstd::Unexpected(
                dstd::Error::from_format<"spill: no memory for {} bytes to "
                                         "write a morsel">(
                    dstd::Condition::OutOfMemory, need));
    }
    blob_.clear();
    put_pod<std::int64_t>(blob_, rows);
    put_pod<std::int32_t>(blob_, static_cast<std::int32_t>(cols.size()));
    for (const Series& c : cols) {
        auto put = put_series(blob_, c);
        if (!put) return put;
    }
    const char* payload = blob_.data();
    std::int64_t stored = static_cast<std::int64_t>(blob_.size());
    const std::int64_t raw = stored;
    // The heap counts the blob now, so the compressor asks for its own room.
    room.release();
    BufferView packed;
    if (is_compressed_ && blob_.size() >= COMPRESS_MIN_BYTES) {
        const std::size_t n = compress(blob_, packed);
        if (n != 0) {
            payload = reinterpret_cast<const char*>(packed.data());
            stored = static_cast<std::int64_t>(n);
        }
    }
    const std::size_t payload_bytes = static_cast<std::size_t>(stored);
    max_raw_ = std::max(max_raw_, static_cast<std::size_t>(raw));
    if (stored != raw)
        max_compressed_ = std::max(max_compressed_, payload_bytes);
    const dstd::ByteView parts[] = {
        {reinterpret_cast<const char*>(&stored), sizeof(stored)},
        {reinterpret_cast<const char*>(&raw), sizeof(raw)},
        {payload, payload_bytes}};
    coro::BlockingRegion blocking;
    if (auto wrote = file_.write_all_vectored_at(written_, parts); !wrote)
        return common::spill_error("write a file in", path_.view().parent(),
                                   wrote.error());
    const std::uint64_t n =
        sizeof(stored) + sizeof(raw) + static_cast<std::uint64_t>(stored);
    written_ += n;
    if (charge_) charge_->add(n);
    return {};
}

dstd::Result<void> Writer::close() {
    coro::BlockingRegion blocking;
    if (auto closed = file_.close(); !closed)
        return common::spill_error("finish a file in", path_.view().parent(),
                                   closed.error());
    return {};
}

std::size_t columns_child_index_bytes(dstd::Span<const Series> cols) {
    std::size_t n = 0;
    for (const Series& c : cols)
        n = dstd::bits::add_sat(n, child_index_bytes(c));
    return n;
}

namespace {

// With `offsets`, a piece that finds no room is cut in halves, and the start of
// each piece goes there.
dstd::Result<RunSize> write_pieces(Writer& w, dstd::Span<const Series> cols,
                                   std::int64_t rows,
                                   std::int64_t rows_per_morsel,
                                   dstd::Vector<std::uint64_t>* offsets) {
    RunSize largest;
    rows_per_morsel = std::max<std::int64_t>(rows_per_morsel, 1);
    // A frame slice gathers the columns a plain slice cannot cut (constant
    // and nested). Other runs slice each column in place.
    const bool has_gathered =
        std::any_of(cols.begin(), cols.end(), [](auto& c) {
            return c.encoding() == Encoding::Constant || is_nested(c.type());
        });
    DataFrame whole;
    if (has_gathered) {
        whole.names.assign(cols.size(), dstd::SharedString());
        for (const Series& c : cols) whole.columns.push_back(c.without_index());
    }
    std::int64_t off = 0;
    while (off < rows) {
        const std::int64_t len = std::min(rows_per_morsel, rows - off);
        dstd::Vector<Series> piece;
        piece.reserve(cols.size());
        // Under the hard cap a slice made FLAT is asked first.
        memory::Reservation room;
        if (memory::explicit_hard_cap() != 0) {
            std::size_t need = 0;
            for (const Series& c : cols)
                if (c.encoding() != Encoding::Flat || is_nested(c.type()))
                    need = dstd::bits::add_sat(
                        need,
                        dstd::bits::add_sat(
                            part_flat_bytes(c, static_cast<std::size_t>(len),
                                            static_cast<std::size_t>(rows)),
                            child_index_bytes(c)));
            // A gathered column also needs the slice's row index.
            if (need != 0)
                need = dstd::bits::add_sat(
                    need, dstd::bits::mul_sat(static_cast<std::size_t>(len),
                                              sizeof(std::int64_t)));
            // A slice that does not start on a byte repacks its bits: a Bool
            // column's values and a nullable column's validity. A CHUNKED
            // column slices each chunk, which rounds its own bitmap up, and
            // builds a new chunk start table.
            const std::size_t bits = (static_cast<std::size_t>(len) + 7) / 8;
            for (const Series& c : cols) {
                const Encoding e = c.encoding();
                if (e != Encoding::Flat && e != Encoding::Chunked) continue;
                const bool chunked = e == Encoding::Chunked;
                const std::size_t chunks =
                    chunked ? c.handle()->nested.size() : 0;
                const std::size_t each = dstd::bits::add_sat(bits, chunks);
                if (c.type() == TypeId::Bool)
                    need = dstd::bits::add_sat(need, each);
                if (chunked || c.handle()->validity.block())
                    need = dstd::bits::add_sat(need, each);
                if (chunked)
                    need = dstd::bits::add_sat(
                        need, dstd::bits::mul_sat(
                                  dstd::bits::add_sat(chunks, std::size_t{1}),
                                  sizeof(std::int64_t)));
            }
            if (need != 0) {
                room = memory::detail::current_pool().try_reserve(need);
                if (!room && offsets && len > 1) {
                    rows_per_morsel = len / 2;
                    continue;
                }
                if (!room)
                    return dstd::Unexpected(
                        dstd::Error::from_format<"spill: no memory for {} "
                                                 "bytes to write a run">(
                            dstd::Condition::OutOfMemory, need));
            }
        }
        if (has_gathered) {
            DataFrame part = whole.slice(off, len);
            for (const Series& c : part.columns)
                piece.push_back(c.materialize());
        } else {
            for (const Series& c : cols)
                piece.push_back(
                    c.without_index().slice(off, len).materialize());
        }
        room.release();
        const auto start = w.bytes();
        auto wrote = w.write(piece, len);
        if (!wrote && offsets && len > 1 &&
            wrote.error().is(dstd::Condition::OutOfMemory)) {
            rows_per_morsel = len / 2;
            continue;
        }
        if (!wrote) return wrote.error();
        if (offsets) offsets->push_back(start);
        largest.bytes =
            std::max<std::uint64_t>(largest.bytes, columns_bytes(piece));
        largest.child_index = std::max<std::uint64_t>(
            largest.child_index, columns_child_index_bytes(piece));
        off += len;
    }
    return largest;
}

}  // namespace

dstd::Result<RunSize> write_run(Writer& w, dstd::Span<const Series> cols,
                                std::int64_t rows,
                                std::int64_t rows_per_morsel) {
    return write_pieces(w, cols, rows, rows_per_morsel, nullptr);
}

void Writer::drop_scratch(std::size_t most) {
    if (blob_.capacity() > most) dstd::String().swap(blob_);
}

namespace {
// The most that a partition keeps of its write buffers between two morsels.
constexpr std::size_t MOST_KEPT_SCRATCH = 256 << 10;
}  // namespace

HashPartitions::HashPartitions(std::size_t parts)
    : bytes_(parts, 0), rows_(parts, 0) {
    paths_.reserve(parts);
    writers_.reserve(parts);
}

dstd::Result<HashPartitions> HashPartitions::make(Dir& dir, std::size_t parts) {
    HashPartitions out(parts);
    for (std::size_t p = 0; p < parts; ++p) {
        out.paths_.push_back(dir.run_path(dir.next_run()));
        auto writer = Writer::open(out.paths_.back());
        if (!writer) return writer.error();
        out.writers_.push_back(std::move(*writer));
    }
    return out;
}

dstd::Result<void> HashPartitions::write(std::size_t p,
                                         dstd::Span<const Series> cols,
                                         std::int64_t rows) {
    bytes_[p] += columns_bytes(cols);
    rows_[p] += rows;
    auto wrote = writers_[p].write(cols, rows);
    writers_[p].drop_scratch(MOST_KEPT_SCRATCH);
    return wrote;
}

dstd::Result<void> HashPartitions::close() {
    for (Writer& w : writers_) {
        auto closed = w.close();
        if (!closed) return closed;
    }
    return {};
}

Reader::Reader(dstd::File file, common::RunFile run)
    : file_(std::move(file)), run_(std::move(run)) {}

dstd::Result<dstd::UniquePtr<Reader>> Reader::open(const common::RunFile& run) {
    auto file = open_whole_run(run.path, run.bytes);
    if (!file) return file.error();
    return dstd::make_unique<Reader>(std::move(*file), run);
}

Reader::~Reader() = default;

dstd::Result<void> Reader::seek(std::uint64_t pos) {
    if (pos > run_.bytes)
        return common::make_error<"spill: cannot seek in a run file">(
            common::ErrorCode::Io);
    pos_ = pos;
    return {};
}

coro::CoroTask<MorselResult> Reader::next(std::int64_t /*max_rows*/) {
    if (pos_ == run_.bytes) co_return dstd::nullopt;
    std::int64_t sizes[2] = {0, 0};
    if (run_.bytes - pos_ < sizeof(sizes)) co_return short_run_read();
    const auto got_sizes = read_full(file_, run_.path, pos_, bytes_of(sizes));
    if (!got_sizes) co_return got_sizes.error();
    if (*got_sizes != sizeof(sizes)) co_return short_run_read();
    const std::uint64_t at = pos_ + sizeof(sizes);
    if (sizes[0] < 0 || sizes[1] < 0 ||
        static_cast<std::uint64_t>(sizes[0]) > run_.bytes - at)
        co_return common::make_error<
            "spill: corrupt run file (bad morsel size)">(
            common::ErrorCode::Parse);
    const auto stored = static_cast<std::size_t>(sizes[0]);
    const auto raw = static_cast<std::size_t>(sizes[1]);
    // Under the hard cap a read asks room for the buffers it grows and the
    // columns it decodes, about one raw copy, and drops it once they exist. The
    // stored bytes and the decompressor go before the columns are made.
    memory::Reservation room;
    // A buffer too small for this morsel goes first, so its bytes are room too.
    if (raw > raw_cap_) {
        raw_.reset();
        raw_cap_ = 0;
    }
    if (memory::explicit_hard_cap() != 0) {
        std::size_t need = raw;
        if (stored != raw) need = std::max(need, decompress_bytes(stored));
        if (raw > raw_cap_) need = dstd::bits::add_sat(need, raw);
        room = memory::detail::current_pool().try_reserve(need);
        if (!room)
            co_return dstd::Unexpected(
                dstd::Error::from_format<"spill: no memory for {} bytes to "
                                         "read a run">(
                    dstd::Condition::OutOfMemory, need));
    }
    const auto grow_raw = [&] {
        if (raw <= raw_cap_) return;
        raw_ = dstd::make_unique_for_overwrite<char[]>(raw);
        raw_cap_ = raw;
    };
    const auto read_payload = [&](void* to) -> dstd::Result<void> {
        const auto got = read_full(file_, run_.path, at,
                                   {static_cast<std::uint8_t*>(to), stored});
        if (!got) return dstd::Unexpected(got.error());
        if (*got != stored) return short_run_read();
        return {};
    };
    if (stored == raw) {
        grow_raw();
        if (auto read = read_payload(raw_.get()); !read) co_return read.error();
    } else {
        BufferView packed = new_buffer(stored);
        if (auto read = read_payload(writable(packed)); !read)
            co_return read.error();
        if (ZSTD_getFrameContentSize(packed.data(), stored) != raw)
            co_return common::make_error<
                "spill: corrupt run file (bad compressed size)">(
                common::ErrorCode::Parse);
        grow_raw();
        // Under the default cap nothing is reserved, and the heap can refuse
        // the decompressor. zstd then takes it from the system.
        const std::size_t state_bytes = ZSTD_estimateDCtxSize();
        BufferView state = try_new_buffer(state_bytes);
        const std::size_t got =
            state.block()
                ? ZSTD_decompressDCtx(
                      ZSTD_initStaticDCtx(writable(state), state_bytes),
                      raw_.get(), raw, packed.data(), stored)
                : ZSTD_decompress(raw_.get(), raw, packed.data(), stored);
        if (got != raw)
            co_return common::make_error<"spill: corrupt compressed morsel">(
                common::ErrorCode::Parse);
    }
    pos_ = at + stored;
    const auto* p = reinterpret_cast<const std::uint8_t*>(raw_.get());
    const std::uint8_t* pend = p + raw;
    In in{p, pend};
    Morsel m;
    m.rows = get_pod<std::int64_t>(in);
    const std::int32_t ncols = get_pod<std::int32_t>(in);
    if (in.bad || ncols < 0 || static_cast<std::size_t>(ncols) > raw)
        co_return truncated_read();
    m.columns.reserve(static_cast<std::size_t>(ncols));
    for (std::int32_t c = 0; c < ncols; ++c) {
        auto column = get_series(p, pend);
        if (!column) co_return column.error();
        m.columns.push_back(std::move(*column));
    }
    co_return std::move(m);
}

RunFiles::RunFiles(dstd::SharedPtr<Dir> dir, std::size_t max_files,
                   std::uint64_t memory)
    : dir_(std::move(dir)), max_files_(max_files), memory_(memory) {}

RunFiles::~RunFiles() {
    for (File& f : files_) {
        f.writer.reset();
        dir_->remove_run(f.path);
    }
}

dstd::Result<std::size_t> RunFiles::take() {
    const std::size_t at = taken_ % max_files_;
    if (at == files_.size()) {
        dstd::Path path = dir_->run_path(dir_->next_run());
        auto writer = Writer::open(path);
        if (!writer) return writer.error();
        files_.push_back({std::move(path),
                          dstd::make_unique<Writer>(std::move(*writer)),
                          nullptr});
    }
    ++taken_;
    return at;
}

dstd::Result<dstd::SharedPtr<Reader>> RunFiles::reader(std::size_t file) {
    File& f = files_[file];
    if (!f.reader) {
        auto closed = f.writer->close();
        if (!closed) return closed.error();
        const std::uint64_t bytes = f.writer->bytes();
        f.writer.reset();
        auto opened = Reader::open({f.path, bytes});
        if (!opened) return opened.error();
        f.reader = dstd::to_shared_ptr(std::move(*opened));
    }
    return f.reader;
}

Spool::Spool(std::uint64_t budget, dstd::SharedPtr<Dir> dir)
    : budget_(budget), dir_(std::move(dir)) {}

Spool::Spool(std::uint64_t budget, dstd::SharedPtr<RunFiles> files)
    : budget_(budget), files_(std::move(files)) {}

void Spool::drop() noexcept {
    mem_ = dstd::Vector<Morsel>();
    offsets_ = dstd::Vector<std::uint64_t>();
    splits_ = dstd::Vector<dstd::Pair<std::size_t, std::size_t>>();
    if (files_) files_->held_ -= bytes_;
    files_.reset();
    bytes_ = 0;
    prefix_.reset();
    writer_.reset();
    if (!run_.path.empty()) dir_->remove_run(run_.path);
    run_ = {};
    dir_.reset();
}

dstd::Result<void> Spool::write(Writer& writer,
                                dstd::Span<const Series> columns,
                                std::int64_t rows) {
    std::int64_t piece_rows = rows;
#if DFTRACER_UTILS_TEST_PROBES
    const auto limit = g_spool_row_limit.load(std::memory_order_relaxed);
    if (limit > 0) piece_rows = std::min(rows, limit);
#endif
    if (piece_rows == rows) {
        const auto start = writer.bytes();
        auto wrote = writer.write(columns, rows);
        if (wrote) {
            offsets_.push_back(start);
            return {};
        }
        if (rows <= 1 || !wrote.error().is(dstd::Condition::OutOfMemory))
            return wrote;
        piece_rows = rows / 2;
    }
    const auto first = offsets_.size();
    auto split = write_pieces(writer, columns, rows, piece_rows, &offsets_);
    if (!split) return split.error();
    splits_.emplace_back(first, offsets_.size());
#if DFTRACER_UTILS_TEST_PROBES
    ++g_spool_split_count;
#endif
    return {};
}

dstd::Result<void> Spool::add(dstd::Vector<Series> columns, std::int64_t rows) {
    if (read_) dstd::fatal("spool: a morsel was added after a reader");
    const std::size_t bytes = columns_bytes(columns);
    total_bytes_ += bytes;
    if (!spilling_ && files_ && files_->held_ + bytes > files_->memory_) {
        auto opened = open_run();
        if (!opened) return opened;
    }
    if (!spilling_) {
        bytes_ += bytes;
        if (files_) files_->held_ += bytes;
        Morsel m;
        m.rows = rows;
        m.columns = std::move(columns);
        mem_.push_back(std::move(m));
        if (bytes_ > budget_) return open_run();  // later morsels go to disk
        return {};
    }
    Writer* const writer =
        files_ ? files_->files_[file_].writer.get() : writer_.get();
    if (!writer) dstd::fatal("spool: a run file was read before its last add");
    return write(*writer, columns, rows);
}

dstd::Result<void> Spool::open_run() {
    if (files_) {
        auto file = files_->take();
        if (!file) return file.error();
        file_ = *file;
        spilling_ = true;
        return {};
    }
    if (!dir_) {
        auto dir = Dir::create();
        if (!dir) return dir.error();
        dir_ = std::move(*dir);
    }
    run_.path = dir_->run_path(dir_->next_run());
    auto writer = Writer::open(run_.path);
    if (!writer) return writer.error();
    writer_ = dstd::make_unique<Writer>(std::move(*writer));
    spilling_ = true;
    return {};
}

dstd::Result<std::uint64_t> Spool::spill() {
    if (read_ || files_ || (spilling_ && mem_.empty())) return std::uint64_t{0};
    auto prefix = dstd::make_unique<Spool>(0, dir_);
    auto opened = prefix->open_run();
    if (!opened) return opened.error();
    for (const Morsel& m : mem_) {
        auto wrote = prefix->write(*prefix->writer_, m.columns, m.rows);
        if (!wrote) return wrote.error();
    }
    if (spilling_) {
        auto closed = prefix->close_run();
        if (!closed) return closed.error();
        prefix_ = std::move(prefix);
    } else {
        dir_ = prefix->dir_;
        std::swap(run_, prefix->run_);
        writer_ = std::move(prefix->writer_);
        offsets_ = std::move(prefix->offsets_);
        splits_ = std::move(prefix->splits_);
        spilling_ = true;
    }
    mem_.clear();
    const std::uint64_t freed = bytes_;
    bytes_ = 0;
    return freed;
}

dstd::Result<void> Spool::close_run() {
    auto closed = writer_->close();
    if (!closed) return closed;
    run_.bytes = writer_->bytes();
    writer_.reset();
    return {};
}

dstd::Result<dstd::SharedPtr<Reader>> Spool::open_disk() {
    // The run is closed by the first reader; any number of readers may follow.
    read_ = true;
    if (files_ && spilling_) return files_->reader(file_);
    if (writer_) {
        auto closed = close_run();
        if (!closed) return closed.error();
    }
    if (run_.path.empty()) return dstd::SharedPtr<Reader>();
    auto opened = Reader::open(run_);
    if (!opened) return opened.error();
    return dstd::to_shared_ptr(std::move(*opened));
}

dstd::Result<dstd::UniquePtr<Cursor>> Spool::reader() {
    auto disk = open_disk();
    if (!disk) return disk.error();
    dstd::UniquePtr<Cursor> suffix =
        dstd::make_unique<SpoolReader>(&mem_, std::move(*disk), &offsets_);
    if (!prefix_) return suffix;
    auto first = prefix_->reader();
    if (!first) return first.error();
    return dstd::UniquePtr<Cursor>(
        dstd::make_unique<SpoolRunPair>(std::move(*first), std::move(suffix)));
}

dstd::Result<dstd::UniquePtr<Cursor>> Spool::reverse_reader(Reverse order) {
    auto disk = open_disk();
    if (!disk) return disk.error();
    auto offsets = offsets_;
    if (order == Reverse::Blocks) {
        for (const auto& [first, end] : splits_)
            std::reverse(offsets.begin() + first, offsets.begin() + end);
    }
    dstd::UniquePtr<Cursor> suffix = dstd::make_unique<SpoolReverseReader>(
        &mem_, std::move(*disk), std::move(offsets));
    if (!prefix_) return suffix;
    auto last = prefix_->reverse_reader(order);
    if (!last) return last.error();
    return dstd::UniquePtr<Cursor>(
        dstd::make_unique<SpoolRunPair>(std::move(suffix), std::move(*last)));
}

dstd::Result<common::RunFile> write_agg_run(AggState& state, dstd::Path path) {
    agg_sort_groups(state);
    if (dstd::Result<void> checked = agg_check(state); !checked)
        return checked.error();
    auto file = open_run_file(path, dstd::Access::Write);
    if (!file) return file.error();
    // Under the hard cap the write buffer is asked first.
    memory::Reservation room;
    if (memory::explicit_hard_cap() != 0) {
        room = memory::detail::current_pool().try_reserve(
            AGG_RUN_WRITE_BUFFER_BYTES);
        if (!room)
            return dstd::Unexpected(
                dstd::Error::from_format<"agg spill: no memory for {} bytes "
                                         "to write a run">(
                    dstd::Condition::OutOfMemory, AGG_RUN_WRITE_BUFFER_BYTES));
    }
    dstd::NoFillVector<std::uint8_t> buffer(AGG_RUN_WRITE_BUFFER_BYTES);
    room.release();
    dstd::FileWriter out(*file, buffer);
    const dstd::SharedPtr<common::SpillCharge> charge =
        common::ScopedSpillSubdir::charge_for(path);
    const std::int64_t ng = agg_group_count(state);
    for (std::int64_t g = 0; g < ng; ++g) {
        const AggStatePtr one = agg_extract_group(state, g);
        const dstd::String blob = agg_serialize(*one, true);
        if (dstd::Result<void> checked = agg_check(*one); !checked)
            return checked.error();
        if (blob.size() > std::numeric_limits<std::uint32_t>::max())
            dstd::fatal("agg spill: a group state is over 4 GiB");
        const std::uint32_t len = static_cast<std::uint32_t>(blob.size());
        coro::BlockingRegion blocking;
        auto wrote =
            out.write({reinterpret_cast<const char*>(&len), sizeof(len)});
        if (wrote) wrote = out.write(dstd::ByteView(blob));
        if (!wrote)
            return common::spill_error("write a file in", path.view().parent(),
                                       wrote.error());
        if (charge) charge->add(sizeof(len) + blob.size());
    }
    coro::BlockingRegion blocking;
    auto ended = out.flush();
    if (ended) ended = file->close();
    if (!ended)
        return common::spill_error("write a file in", path.view().parent(),
                                   ended.error());
    return common::RunFile{std::move(path), out.offset()};
}

AggRunReader::AggRunReader(dstd::File file, common::RunFile run,
                           std::size_t group_fixed)
    : file_(std::move(file)),
      run_(std::move(run)),
      group_fixed_(group_fixed),
      in_(file_, buffer_) {}

dstd::Result<dstd::UniquePtr<AggRunReader>> AggRunReader::open(
    const common::RunFile& run, std::size_t group_fixed) {
    auto file = open_whole_run(run.path, run.bytes);
    if (!file) return file.error();
    auto reader =
        dstd::make_unique<AggRunReader>(std::move(*file), run, group_fixed);
    auto first = reader->advance();
    if (!first) return first.error();
    return reader;
}

dstd::Result<void> AggRunReader::advance() {
    const std::uint64_t pos = in_.offset();
    if (pos == run_.bytes) {
        valid_ = false;
        return {};
    }
    std::uint32_t len = 0;
    if (run_.bytes - pos < sizeof(len))
        return common::make_error<"agg spill: truncated run">(
            common::ErrorCode::Io);
    {
        coro::BlockingRegion blocking;
        if (auto read = in_.read_into(bytes_of(len)); !read)
            return common::spill_error("read a file in",
                                       run_.path.view().parent(), read.error());
    }
    if (len > run_.bytes - in_.offset())
        return common::make_error<"agg spill: corrupt run (bad state size)">(
            common::ErrorCode::Parse);
    // Under the hard cap the blob and the one-group state it builds are asked
    // first and held until the state exists. Dyn cells grow the most when
    // read back, so every blob is asked as if it held them.
    memory::Reservation room;
    if (memory::explicit_hard_cap() != 0) {
        const std::size_t need = dstd::bits::add_sat(
            dstd::bits::mul_sat(std::size_t{len}, 1 + DYN_GROWTH),
            group_fixed_);
        room = memory::detail::current_pool().try_reserve(need);
        if (!room)
            return dstd::Unexpected(
                dstd::Error::from_format<"agg spill: no memory for {} bytes "
                                         "to read a state">(
                    dstd::Condition::OutOfMemory, need));
    }
    dstd::String blob(len, '\0');
    {
        coro::BlockingRegion blocking;
        if (auto read = in_.read_into(
                {reinterpret_cast<std::uint8_t*>(blob.data()), blob.size()});
            !read)
            return common::spill_error("read a file in",
                                       run_.path.view().parent(), read.error());
    }
    auto state = agg_deserialize(blob, true, cur_.get());
    if (!state) return state.error();
    cur_ = std::move(*state);
    room.release();
    valid_ = true;
    return {};
}

}  // namespace dftracer::utils::dataframe::spill
