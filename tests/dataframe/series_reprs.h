// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DATAFRAME_SERIES_REPRS_H
#define DFTRACER_UTILS_TESTS_DATAFRAME_SERIES_REPRS_H

#include <dataframe/series_bit.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstdint>

// Row `i` of `in` as text, so two columns compare by value whatever their
// encoding is.
inline dftracer::utils::dstd::String repr(
    const dftracer::utils::dataframe::Series& in, std::int64_t i) {
    using dftracer::utils::dataframe::TypeId;
    using dftracer::utils::dstd::to_string;
    if (in.is_null(i)) return "<null>";
    // A Float16 is told apart by its bits.
    switch (dftracer::utils::dataframe::physical_type(in.type())) {
        case TypeId::Int8:
            return to_string(std::int64_t{in.data<std::int8_t>()[i]});
        case TypeId::Int16:
            return to_string(std::int64_t{in.data<std::int16_t>()[i]});
        case TypeId::Int32:
            return to_string(std::int64_t{in.data<std::int32_t>()[i]});
        case TypeId::Int64:
            return to_string(in.data<std::int64_t>()[i]);
        case TypeId::Uint8:
            return to_string(std::uint64_t{in.data<std::uint8_t>()[i]});
        case TypeId::Uint16:
        case TypeId::Float16:
            return to_string(std::uint64_t{in.data<std::uint16_t>()[i]});
        case TypeId::Uint32:
            return to_string(std::uint64_t{in.data<std::uint32_t>()[i]});
        case TypeId::Uint64:
            return to_string(in.data<std::uint64_t>()[i]);
        case TypeId::Float32:
            return to_string(static_cast<double>(in.data<float>()[i]));
        case TypeId::Float64:
            return to_string(in.data<double>()[i]);
        case TypeId::Bool:
            return bit(in, i) ? "T" : "F";
        default: {
            const dftracer::utils::dstd::StringView text = in.string_at(i);
            // So that the text "<null>" is not taken for a null.
            return text.starts_with('<')
                       ? dftracer::utils::dstd::fmt<"<{}">(text)
                       : dftracer::utils::dstd::String(text);
        }
    }
}

// Every row of `in` as text, a chunked or encoded column read flat.
inline dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> reprs(
    const dftracer::utils::dataframe::Series& in) {
    dftracer::utils::dataframe::Series flat =
        in.is_flat() ? in.share() : in.materialize();
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> out;
    for (std::int64_t i = 0; i < flat.length(); ++i)
        out.push_back(repr(flat, i));
    return out;
}

// Every row of `in` as text, a list or struct row value by value.
inline dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> cell_texts(
    const dftracer::utils::dataframe::Series& in) {
    using dftracer::utils::dataframe::TypeId;
    using dftracer::utils::dstd::fmt_append;
    using Texts = dftracer::utils::dstd::Vector<dftracer::utils::dstd::String>;
    if (in.type() != TypeId::List && in.type() != TypeId::Struct)
        return reprs(in);
    const dftracer::utils::dataframe::Series flat =
        in.is_flat() ? in.share() : in.materialize();
    Texts out(static_cast<std::size_t>(flat.length()));
    const std::int64_t fields =
        flat.type() == TypeId::List ? 1 : flat.num_children();
    for (std::int64_t f = 0; f < fields; ++f) {
        const Texts cells = cell_texts(flat.child(f));
        for (std::int64_t r = 0; r < flat.length(); ++r) {
            auto& row = out[static_cast<std::size_t>(r)];
            if (flat.is_null(r)) {
                row = "<null>";
            } else if (flat.type() == TypeId::Struct) {
                fmt_append<"{};">(row, cells[static_cast<std::size_t>(r)]);
            } else {
                for (std::int32_t j = flat.offsets()[r];
                     j < flat.offsets()[r + 1]; ++j)
                    fmt_append<"[{}]">(row, cells[static_cast<std::size_t>(j)]);
            }
        }
    }
    return out;
}

#endif  // DFTRACER_UTILS_TESTS_DATAFRAME_SERIES_REPRS_H
