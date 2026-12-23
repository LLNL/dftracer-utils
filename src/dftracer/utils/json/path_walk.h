// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_JSON_PATH_WALK_H
#define DFTRACER_UTILS_JSON_PATH_WALK_H

#include <dftracer/utils/common/test_probes.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/json/path_index.h>
#include <simdjson.h>

#include <atomic>
#include <cstddef>
#include <cstdint>

namespace dftracer::utils::json {
class JsonValue;
}  // namespace dftracer::utils::json

namespace dftracer::utils::json::detail {

/// One key of a joined path, as a span of the joined text.
struct PathKey {
    std::size_t begin;
    std::size_t end;
};

#if DFTRACER_UTILS_TEST_PROBES
/// Calls of join_path, for tests.
inline std::atomic<std::uint64_t> g_path_joins{0};
#endif

/// The keys `path` names, joined by dots into `joined` and listed in `keys`.
/// A list step `[n]` joins as `.n`, so it reads an item, a member "n" or a
/// dotted key. With `column`, `path` is a column name: a key holds escaped
/// brackets, decoded through `scratch`. The text splits at each dot, so
/// "a..b" and ".a" hold an empty key, and an empty path holds none. With
/// `rest`, `path` is the tail after a first key and its leading dot only ends
/// that key. False when a bracket holds no digit.
bool join_path(dstd::StringView path, bool column, bool rest,
               dstd::String& joined, dstd::Vector<PathKey>& keys,
               dstd::String& scratch);

/// The value that `keys` of `joined`, as @ref join_path made them for a
/// column, reach below `root`: JsonValue::at_column with no join.
JsonValue walk_keys(const JsonValue& root, dstd::StringView joined,
                    dstd::Span<const PathKey> keys);

/// Whether `path` is one key as written: not empty, with no dot, list step,
/// backslash or quote. Such a path is its own joined form with one key, so a
/// caller can walk it with no join.
inline bool plain_key(dstd::StringView path) {
    if (path.empty()) return false;
    for (const char c : path)
        if (c == '.' || c == '[' || c == '\\' || c == '"') return false;
    return true;
}

/// How a walk of on-demand values ends.
enum class WalkStep : std::uint8_t { Found, Missing, Error };

/// A member a walk tries after the shorter names: the key it ends at and its
/// place in its object.
struct PendingMember {
    std::size_t key;
    std::size_t member;
};

/// Finds the value the keys of a joined path reach below an on-demand value,
/// in the order JsonValue::at_column tries them: a shorter member name first,
/// same-named members in line order, and a miss below a member backtracks to
/// the next one. An array takes a key with no leading zero that fits in
/// std::size_t as an index. `name(field)` gives a decoded member name, or
/// nothing on an error; `pending` is scratch the walk restores. With
/// `raw_names`, no member name holds an escape and no key a quote, so the
/// walk looks a member up by its raw text first.
template <class Name>
class OnDemandPathWalk {
   public:
    OnDemandPathWalk(dstd::StringView joined, dstd::Span<const PathKey> keys,
                     Name& name, dstd::Vector<PendingMember>& pending,
                     bool raw_names = false)
        : joined_(joined),
          keys_(keys),
          name_(name),
          pending_(pending),
          raw_names_(raw_names) {}

    /// The value keys[i..] reach below `node`. With `start_object`, the object
    /// `node` opens is kept there, and `opened` says that it was.
    WalkStep descend(simdjson::ondemand::value node, std::size_t i,
                     simdjson::ondemand::value& out,
                     simdjson::ondemand::object* start_object = nullptr,
                     bool* opened = nullptr) {
        if (i == keys_.size()) {
            out = node;
            return WalkStep::Found;
        }
        simdjson::ondemand::json_type type;
        if (const auto code = node.type().get(type)) return fail(code);
        if (type == simdjson::ondemand::json_type::array) {
            std::size_t index = 0;
            const PathKey& k = keys_[i];
            if (!read_digit_key(joined_.substr(k.begin, k.end - k.begin),
                                index))
                return WalkStep::Missing;
            simdjson::ondemand::array array;
            if (const auto code = node.get_array().get(array))
                return fail(code);
            simdjson::ondemand::value item;
            if (const auto code = array.at(index).get(item)) return fail(code);
            return descend(item, i + 1, out);
        }
        if (type != simdjson::ondemand::json_type::object)
            return WalkStep::Missing;
        simdjson::ondemand::object local;
        simdjson::ondemand::object& object =
            start_object ? *start_object : local;
        if (const auto code = node.get_object().get(object)) return fail(code);
        if (opened) *opened = true;
        if (raw_names_) return find_raw(object, i, out);
        const std::size_t base = pending_.size();
        const WalkStep step = members(object, i, out, base);
        pending_.resize(base);
        return step;
    }

   private:
    static constexpr std::size_t NONE = static_cast<std::size_t>(-1);

    static WalkStep fail(simdjson::error_code code) {
        return code == simdjson::NO_SUCH_FIELD ||
                       code == simdjson::INCORRECT_TYPE ||
                       code == simdjson::INDEX_OUT_OF_BOUNDS
                   ? WalkStep::Missing
                   : WalkStep::Error;
    }

    // The walk of keys[i..] below `object` by raw member names, shorter names
    // first. The first member of a name is its value.
    WalkStep find_raw(simdjson::ondemand::object& object, std::size_t i,
                      simdjson::ondemand::value& out) {
        for (std::size_t j = i; j < keys_.size(); ++j) {
            if (j > i) {
                if (const auto code = object.reset().error()) return fail(code);
            }
            simdjson::ondemand::value child;
            const auto code =
                object
                    .find_field_unordered(joined_.substr(
                        keys_[i].begin, keys_[j].end - keys_[i].begin))
                    .get(child);
            if (code == simdjson::NO_SUCH_FIELD) continue;
            if (code) return fail(code);
            const WalkStep step = descend(child, j + 1, out);
            if (step != WalkStep::Missing) return step;
        }
        return WalkStep::Missing;
    }

    // The key at or after `i` that member name `name` ends at, or NONE.
    std::size_t key_of(dstd::StringView name, std::size_t i) const {
        const std::size_t from = keys_[i].begin;
        if (joined_.substr(from, name.size()) != name) return NONE;
        const std::size_t end = from + name.size();
        for (std::size_t j = i; j < keys_.size() && keys_[j].end <= end; ++j)
            if (keys_[j].end == end) return j;
        return NONE;
    }

    // The members of `object` for keys[i..]: a member of the shortest name is
    // walked as it is read; a longer one waits in pending_ for its turn. The
    // first member of a name is its value.
    WalkStep members(simdjson::ondemand::object& object, std::size_t i,
                     simdjson::ondemand::value& out, std::size_t base) {
        std::size_t at = 0;
        bool shortest = false;
        for (auto member : object) {
            simdjson::ondemand::field field;
            if (const auto code = std::move(member).get(field))
                return fail(code);
            const std::size_t place = at++;
            const auto name = name_(field);
            if (!name) return WalkStep::Error;
            const std::size_t j = key_of(*name, i);
            if (j == NONE) continue;
            if (j > i) {
                pending_.push_back({j, place});
                continue;
            }
            if (shortest) continue;
            shortest = true;
            const WalkStep step = descend(field.value(), i + 1, out);
            if (step != WalkStep::Missing) return step;
        }
        // Shorter names first. Members of one key share a name, so the first
        // in line is the one. A key is a step of the path, so this loop needs
        // no sort and no buffer.
        const std::size_t end = pending_.size();
        for (std::size_t j = i + 1; j < keys_.size() && end > base; ++j) {
            std::size_t p = base;
            while (p < end && pending_[p].key != j) ++p;
            if (p == end) continue;
            const std::size_t member = pending_[p].member;
            if (const auto code = object.reset().error()) return fail(code);
            std::size_t place = 0;
            for (auto item : object) {
                if (place++ != member) continue;
                simdjson::ondemand::field field;
                if (const auto code = std::move(item).get(field))
                    return fail(code);
                const WalkStep step = descend(field.value(), j + 1, out);
                if (step != WalkStep::Missing) return step;
                break;
            }
        }
        return WalkStep::Missing;
    }

    dstd::StringView joined_;
    dstd::Span<const PathKey> keys_;
    Name& name_;
    dstd::Vector<PendingMember>& pending_;
    bool raw_names_;
};

}  // namespace dftracer::utils::json::detail

#endif  // DFTRACER_UTILS_JSON_PATH_WALK_H
