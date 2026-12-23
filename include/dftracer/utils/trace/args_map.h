// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_ARGS_MAP_H
#define DFTRACER_UTILS_TRACE_ARGS_MAP_H

#include <dftracer/utils/dstd/detail/narrow_get.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/transparent_string_hash.h>
#include <dftracer/utils/dstd/variant.h>

#include <cstdint>
#include <limits>
#include <type_traits>
#include <variant>

namespace dftracer::utils::trace {

using ArgsValue = dstd::Variant<dstd::Monostate, dstd::String, std::int64_t,
                                std::uint64_t, double, bool>;

class ArgsValueProxy {
    const ArgsValue* val_;

   public:
    explicit ArgsValueProxy(const ArgsValue* v = nullptr) : val_(v) {}

    bool exists() const {
        return val_ != nullptr &&
               !std::holds_alternative<dstd::Monostate>(*val_);
    }
    explicit operator bool() const { return exists(); }
    bool is_null() const { return !exists(); }
    bool is_string() const {
        return val_ && std::holds_alternative<dstd::String>(*val_);
    }
    bool is_uint() const {
        return val_ && std::holds_alternative<std::uint64_t>(*val_);
    }
    bool is_int() const {
        return val_ && std::holds_alternative<std::int64_t>(*val_);
    }
    bool is_number() const {
        return val_ && (std::holds_alternative<std::int64_t>(*val_) ||
                        std::holds_alternative<std::uint64_t>(*val_) ||
                        std::holds_alternative<double>(*val_));
    }
    bool is_bool() const { return val_ && std::holds_alternative<bool>(*val_); }
    bool is_object() const { return false; }
    bool is_array() const { return false; }

    template <typename T>
    T get(const T& default_val = T{}) const {
        if (!val_ || std::holds_alternative<dstd::Monostate>(*val_))
            return default_val;

        if constexpr (std::is_same_v<T, bool> ||
                      std::is_same_v<T, dstd::String> ||
                      std::is_same_v<T, dstd::StringView> ||
                      std::is_same_v<T, double>) {
            return get_optional<T>().value_or(default_val);
        } else if constexpr (std::is_same_v<T, std::uint64_t>) {
            if (auto v = get_optional<std::uint64_t>()) return *v;
            if (auto* p = std::get_if<double>(val_)) {
                if (*p >= 0 &&
                    *p <= static_cast<double>(
                              std::numeric_limits<std::uint64_t>::max()))
                    return static_cast<std::uint64_t>(*p);
            }
            return default_val;
        } else if constexpr (std::is_same_v<T, std::int64_t>) {
            if (auto v = get_optional<std::int64_t>()) return *v;
            if (auto* p = std::get_if<double>(val_)) {
                return static_cast<std::int64_t>(*p);
            }
            return default_val;
        } else {
            return dstd::detail::narrow_get<T>(*this, default_val);
        }
    }

    template <typename T>
    dstd::Optional<T> get_optional() const {
        if (!val_ || std::holds_alternative<dstd::Monostate>(*val_))
            return dstd::nullopt;

        if constexpr (std::is_same_v<T, dstd::String>) {
            if (auto* p = std::get_if<dstd::String>(val_)) return *p;
            return dstd::nullopt;
        } else if constexpr (std::is_same_v<T, dstd::StringView>) {
            if (auto* p = std::get_if<dstd::String>(val_))
                return dstd::StringView(*p);
            return dstd::nullopt;
        } else if constexpr (std::is_same_v<T, std::uint64_t>) {
            if (auto* p = std::get_if<std::uint64_t>(val_)) return *p;
            if (auto* p = std::get_if<std::int64_t>(val_)) {
                if (*p >= 0) return static_cast<std::uint64_t>(*p);
            }
            return dstd::nullopt;
        } else if constexpr (std::is_same_v<T, std::int64_t>) {
            if (auto* p = std::get_if<std::int64_t>(val_)) return *p;
            if (auto* p = std::get_if<std::uint64_t>(val_)) {
                if (*p <= static_cast<std::uint64_t>(
                              std::numeric_limits<std::int64_t>::max()))
                    return static_cast<std::int64_t>(*p);
            }
            return dstd::nullopt;
        } else if constexpr (std::is_same_v<T, double>) {
            if (auto* p = std::get_if<double>(val_)) return *p;
            if (auto* p = std::get_if<std::int64_t>(val_))
                return static_cast<double>(*p);
            if (auto* p = std::get_if<std::uint64_t>(val_))
                return static_cast<double>(*p);
            return dstd::nullopt;
        } else if constexpr (std::is_same_v<T, bool>) {
            if (auto* p = std::get_if<bool>(val_)) return *p;
            return dstd::nullopt;
        } else {
            static_assert(
                !sizeof(T),
                "Unsupported type for ArgsValueProxy::get_optional<T>()");
        }
    }
};

class ArgsMap {
    // Keys are interned views into the process-lifetime key_intern() pool (see
    // insert): each interned string lives in a heap node that is never moved or
    // freed until exit, so the view stays valid for the map's whole life,
    // including long-lived maps stored in call-tree nodes. Storing the view
    // (not a copy) is what makes interning actually reduce memory.
    // INVARIANT: only insert a view from key_intern().intern(); a transient
    // string_view would dangle.
    using Map = dftracer::utils::dstd::InternedStringViewMap<ArgsValue>;
    Map data_;
    bool valid_ = false;

    static dftracer::utils::dstd::StringIntern& key_intern() {
        static dftracer::utils::dstd::StringIntern instance;
        return instance;
    }

   public:
    ArgsMap() = default;

    bool exists() const { return valid_; }
    explicit operator bool() const { return valid_; }

    void set_valid(bool v) { valid_ = v; }

    void insert(dstd::StringView key, ArgsValue value) {
        // Store the interned view directly (permanent storage); no key copy.
        data_.emplace(key_intern().intern(key), std::move(value));
    }

    void clear() {
        data_.clear();
        valid_ = false;
    }

    ArgsValueProxy operator[](dstd::StringView key) const {
        if (!valid_) return ArgsValueProxy{};
        auto it = data_.find(key);
        return it != data_.end() ? ArgsValueProxy{&it->second}
                                 : ArgsValueProxy{};
    }

    ArgsValueProxy at(dstd::StringView key) const { return (*this)[key]; }

    template <typename Fn>
    void for_each_member(Fn&& fn) const {
        if (!valid_) return;
        for (const auto& [k, v] : data_) {
            fn(dstd::StringView(k), ArgsValueProxy{&v});
        }
    }

    const Map& raw() const { return data_; }

    /// Hands each key and its value, to move from, to `fn`, then clears the
    /// map as @ref clear does.
    template <typename Fn>
    void drain(Fn&& fn) {
        for (auto& [k, v] : data_) fn(dstd::StringView(k), v);
        clear();
    }
};

}  // namespace dftracer::utils::trace

#endif  // DFTRACER_UTILS_TRACE_ARGS_MAP_H
