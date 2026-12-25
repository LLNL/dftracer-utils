// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/column_name.h>
#include <dftracer/utils/dstd/big_endian.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/trace/index/extensions/chunk_dimension_stats.h>
#include <dftracer/utils/trace/index/plan/file_index_data.h>
#include <dftracer/utils/trace/index/record_schema.h>
#include <dftracer/utils/trace/index/tables.h>

namespace dftracer::utils::trace::index::plan {

bool unrecorded(dstd::StringView path) {
    const dstd::StringView head = path.substr(0, path.find('.'));
    return head == "pid" || head == "tid" || head == "ts" || head == "dur" ||
           head == "ph" || head == "id";
}

bool under(dstd::StringView path, dstd::StringView base) {
    return path.size() > base.size() && path.starts_with(base) &&
           path[base.size()] == '.';
}

const dstd::StringViewMap<std::uint64_t>* GranuleCounts::get() const {
    if (!values && !compressed.empty())
        values = trace::index::extensions::CountsBuilder::decompress(
            compressed.data(), compressed.size());
    return values ? &*values : nullptr;
}

bool FileIndexData::current(IndexExtension ext) {
    const auto key = static_cast<std::uint16_t>(ext);
    auto it = current_.find(key);
    if (it != current_.end()) return it->second;
    const bool ok = snapshot && file &&
                    trace::index::extension_current(*snapshot, *file, ext);
    current_.emplace(key, ok);
    return ok;
}

bool FileIndexData::has_catalog() { return current(IndexExtension::Catalog); }

const dstd::Optional<FileIndexData::PathStat>& FileIndexData::path_stat(
    dstd::StringView path) {
    auto it = path_stats_.find(path);
    if (it != path_stats_.end()) return it->second;
    dstd::Optional<PathStat> stat;
    if (current(IndexExtension::Catalog)) {
        auto found = trace::index::catalog_path(*snapshot, *file, path);
        if (found)
            stat = *found;
        else
            fail(std::move(found).error());
    }
    return path_stats_.emplace(path, stat).first->second;
}

bool FileIndexData::has_below(dstd::StringView path) {
    auto it = has_below_.find(path);
    if (it != has_below_.end()) return it->second;
    bool found = false;
    for_each_below(path, [&](dstd::StringView, const PathStat&) {
        found = true;
        return false;
    });
    has_below_.emplace(path, found);
    return found;
}

void FileIndexData::for_each_below(
    dstd::StringView path,
    dstd::FunctionRef<bool(dstd::StringView, const PathStat&)> fn) {
    if (!current(IndexExtension::Catalog)) return;
    auto read =
        trace::index::for_each_catalog_path_below(*snapshot, *file, path, fn);
    if (!read) fail(std::move(read).error());
}

bool FileIndexData::fixed_field(dstd::StringView path) const {
    if (by_path) return false;
    return path == "name" || path == "cat" || path == "pid" || path == "tid" ||
           path == "pid_tid" || path == "hhash" || path == "fhash" ||
           path == "shash" || path == "ts" || path == "dur" || path == "te";
}

bool FileIndexData::is_computed(dstd::StringView path) const {
    return !by_path && (path == "pid_tid" || path == "shash" || path == "te");
}

bool FileIndexData::is_hash_arg(dstd::StringView path) const {
    return !by_path && (path == "args.fhash" || path == "args.hhash");
}

bool FileIndexData::is_shadowed_arg(dstd::StringView path) const {
    return path.starts_with("args.") && fixed_field(path.substr(5)) &&
           !is_hash_arg(path);
}

bool FileIndexData::may_hold(dstd::StringView key) {
    return !has_catalog() || path_stat(key) || has_below(key) || is_hidden(key);
}

bool FileIndexData::is_hidden(dstd::StringView key) {
    for (std::size_t dot = key.find('.'); dot != dstd::StringView::npos;
         dot = key.find('.', dot + 1)) {
        const auto& stat = path_stat(key.substr(0, dot));
        if (stat && stat->may_hide_paths()) return true;
    }
    return false;
}

namespace {

using trace::index::store::PathType;

dataframe::TypeId type_of(PathType type) {
    using dataframe::TypeId;
    switch (type) {
        case PathType::Bool:
        case PathType::Int:
            return TypeId::Int64;
        case PathType::Uint:
            return TypeId::Uint64;
        case PathType::Double:
            return TypeId::Float64;
        case PathType::String:
            return TypeId::String;
        default:
            return TypeId::Unknown;
    }
}

// Whether every value is text or null.
bool is_text(const FileIndexData::PathStat& stat) {
    constexpr auto TEXT_BITS =
        (1U << static_cast<unsigned>(PathType::String)) |
        (1U << static_cast<unsigned>(PathType::NullValue));
    return (stat.seen & ~TEXT_BITS) == 0 &&
           (stat.type == PathType::String || stat.type == PathType::NullValue);
}

}  // namespace

bool FileIndexData::covers_fixed(dstd::StringView path) {
    // Computed values, which a record's own field of the name is not.
    if (is_computed(path)) return false;
    if (!has_catalog()) return false;
    const bool hash = path == "fhash" || path == "hhash";
    const bool text = hash || path == "name" || path == "cat";
    const dstd::String arg = dstd::fmt<"args.{}">(path);
    // Where the evidence looked, and where else the evaluator does.
    const dstd::StringView seen = hash ? dstd::StringView(arg) : path;
    const dstd::StringView other = hash ? path : dstd::StringView(arg);
    // The arg is read only where the event has no text of its own.
    if ((path_stat(other) || has_below(other)) &&
        (hash || !text || !fills_events(path)))
        return false;
    return !text || holds_text(seen);
}

bool FileIndexData::fills_events(dstd::StringView name) {
    const auto stats = trace::index::scalar_stats(*snapshot, *file);
    if (!stats.has_value()) {
        fail(stats.error());
        return false;
    }
    if (!*stats) return false;
    std::uint64_t events = 0;
    for (const auto& [granule, zone] : zones_of(name)) {
        if (!zone.present || *zone.present != zone.observed) return false;
        events += zone.observed;
    }
    return events == (*stats)->stats.total_events;
}

bool FileIndexData::holds_text(dstd::StringView path) {
    if (!has_catalog() || has_below(path)) return false;
    const auto& stat = path_stat(path);
    return !stat || is_text(*stat);
}

bool FileIndexData::is_converted(dstd::StringView name) {
    using trace::index::store::PathType;
    if (!converted_by) return false;
    const auto* field = converted_by->field_at(name);
    if (!field) return false;
    if (!has_catalog()) return true;
    const auto& stat = path_stat(name);
    const auto bit = [](PathType t) { return 1U << static_cast<unsigned>(t); };
    unsigned as_written = bit(PathType::NullValue);
    switch (field->type) {
        case FieldType::Bool:
            as_written |= bit(PathType::Bool);
            break;
        case FieldType::Int:
            as_written |= bit(PathType::Int) | bit(PathType::Uint);
            // Only a whole number is converted, and it stays the same.
            if (stat && (stat->seen & bit(PathType::Double)) &&
                holds_all(name, stat->count))
                as_written |= bit(PathType::Double);
            break;
        case FieldType::Float:
            as_written |= bit(PathType::Double);
            if (stat &&
                (stat->seen & (bit(PathType::Int) | bit(PathType::Uint))) &&
                holds_exact_doubles(name, stat->count))
                as_written |= bit(PathType::Int) | bit(PathType::Uint);
            break;
        case FieldType::String:
            // A time is stored as its microseconds.
            if (field->role != Role::Time) as_written |= bit(PathType::String);
            break;
        case FieldType::Json:
            // Its scalars are stored as JSON text; the paths below it are not
            // declared, so they are stored as written. An empty list or object
            // has no scalar.
            return stat &&
                   (stat->may_hide_paths() ||
                    (stat->seen &
                     ~(as_written | trace::index::store::LISTED_WHOLE)) != 0);
    }
    return stat &&
           ((stat->seen & ~as_written) != 0 || !(as_written & bit(stat->type)));
}

bool FileIndexData::holds_all(dstd::StringView name, std::uint64_t count) {
    std::uint64_t seen = 0;
    for (const auto& [granule, zone] : zones_of(name)) {
        if (!zone.present) return false;
        seen += *zone.present;
    }
    return seen >= count;
}

bool FileIndexData::holds_exact_doubles(dstd::StringView name,
                                        std::uint64_t count) {
    constexpr double EXACT = 9007199254740992;  // 2^53
    for (const auto& [granule, zone] : zones_of(name)) {
        if (!zone.present || *zone.present == 0) continue;
        const auto lo = zone.min_double();
        const auto hi = zone.max_double();
        if (!lo || !hi || *lo <= -EXACT || *hi >= EXACT) return false;
    }
    return holds_all(name, count);
}

dstd::Vector<dstd::String> FileIndexData::sources(dstd::StringView path) {
    auto name = common::decode_column_key(path, true);
    dstd::Vector<dstd::String> out;
    if (!path.starts_with("args.") && (!by_path || args_fallback))
        if (auto arg = dstd::fmt<"args.{}">(name); may_hold(arg))
            out.push_back(std::move(arg));
    if ((by_path || path.starts_with("args.")) && may_hold(name))
        out.push_back(std::move(name));
    return out;
}

bool FileIndexData::has_column(dstd::StringView path,
                               dstd::Span<const dstd::String> columns) {
    if (is_computed(path)) return false;
    const auto takes = [&](dstd::StringView name) {
        for (const auto& column : columns)
            if (column == "*" || column == name) return true;
        return false;
    };
    if (fixed_field(path)) return takes(path);
    if (is_hash_arg(path)) return takes(path.substr(5));
    for (const dstd::String& name : sources(path))
        if (takes(name)) return true;
    return false;
}

dstd::Optional<dstd::String> FileIndexData::written_name(
    dstd::StringView path) {
    auto places = sources(path);
    if (places.size() > 1) return dstd::nullopt;
    dstd::Optional<dstd::String> name =
        places.empty() ? common::decode_column_key(path, true)
                       : std::move(places.front());
    if (is_hidden(*name)) name.reset();
    return name;
}

const dstd::Optional<dstd::String>& FileIndexData::evidence_name(
    dstd::StringView path) {
    auto it = evidence_names_.find(path);
    if (it != evidence_names_.end()) return it->second;
    dstd::Optional<dstd::String> name;
    // The index records the flattened keys a column name spells.
    if (fixed_field(path)) {
        if (covers_fixed(path)) name = path;
    } else if (by_path) {
        name = written_name(path);
        if (name && is_converted(*name)) name.reset();
    } else if (path.starts_with("args.")) {
        if (!fixed_field(dstd::StringView(path).substr(5)))
            name = common::decode_column_key(path.substr(5), true);
    } else if (!unrecorded(path)) {
        name = common::decode_column_key(path, true);
        if (may_hold(*name)) name.reset();
    }
    return evidence_names_.emplace(path, std::move(name)).first->second;
}

bool FileIndexData::may_hold_strings(dstd::StringView path) {
    const auto& name = evidence_name(path);
    if (!name) return true;
    if (fixed_field(*name))
        return *name != "pid" && *name != "tid" && *name != "ts" &&
               *name != "dur" && *name != "te";
    const dstd::String leaf = by_path ? *name : "args." + *name;
    const auto& stat = path_stat(leaf);
    if (!stat) return true;
    constexpr auto STRING_BIT =
        1U << static_cast<unsigned>(trace::index::store::PathType::String);
    return (stat->seen & STRING_BIT) != 0 ||
           stat->type == trace::index::store::PathType::String ||
           stat->type == trace::index::store::PathType::Mixed;
}

dataframe::TypeId FileIndexData::path_type(dstd::StringView path) {
    using dataframe::TypeId;
    if (is_computed(path)) return TypeId::Unknown;
    if (fixed_field(path)) {
        const bool number =
            path == "pid" || path == "tid" || path == "ts" || path == "dur";
        // A value of another kind, in either place the evaluator looks.
        const dstd::String arg = dstd::fmt<"args.{}">(path);
        for (const dstd::StringView place : {path, dstd::StringView(arg)}) {
            if (number && place == path) continue;
            if (has_below(place)) return TypeId::Unknown;
            const auto& stat = path_stat(place);
            if (stat && !(number ? type_of(stat->type) == TypeId::Int64
                                 : is_text(*stat)))
                return TypeId::Unknown;
        }
        return number ? TypeId::Int64 : TypeId::String;
    }
    if (!by_path) {
        const auto& name = evidence_name(path);
        if (!name) return TypeId::Unknown;
        const auto& stat = path_stat("args." + *name);
        return stat ? type_of(stat->type) : TypeId::Unknown;
    }
    // The type as written, also of a field that the reader converts.
    dstd::Optional<TypeId> type;
    for (const dstd::String& name : sources(path)) {
        const auto& stat = path_stat(name);
        const TypeId found =
            stat && !is_hidden(name) ? type_of(stat->type) : TypeId::Unknown;
        if (type && *type != found) return TypeId::Unknown;
        type = found;
    }
    return type.value_or(TypeId::Unknown);
}

template <class Entry, class Fill>
void FileIndexData::read_granules(Entry& out, dstd::StringView name,
                                  IndexExtension ext, Fill fill) {
    if (!current(ext)) return;
    auto listed = trace::index::granules(*snapshot, *file, ext, name);
    if (!listed) return fail(std::move(listed).error());
    for (auto& [granule, bytes] : *listed) fill(out, granule, bytes);
}

template <class Cache, class Fill>
const auto& FileIndexData::evidence(Cache& cache, dstd::StringView path,
                                    IndexExtension ext, Fill fill) {
    auto it = cache.find(path);
    if (it != cache.end()) return it->second;
    auto& out = cache[path];
    if (const auto& name = evidence_name(path))
        read_granules(out, *name, ext, fill);
    return out;
}

const FileIndexData::Zones& FileIndexData::zones(dstd::StringView path) {
    if (const auto& name = evidence_name(path)) return zones_of(*name);
    // The zones of `dur` bound it under args too.
    if (!by_path && path == "dur" && has_catalog() && !has_below("args.dur"))
        return zones_of(path);
    return no_zones_;
}

const FileIndexData::Zones& FileIndexData::zones_of(dstd::StringView name) {
    auto it = zones_.find(name);
    if (it != zones_.end()) return it->second;
    auto& out = zones_[name];
    read_granules(
        out, name, IndexExtension::Zonemap,
        [](Zones& to, std::uint64_t granule, const auto& bytes) {
            if (auto zone = trace::index::extensions::kinds::decode_zone(bytes))
                to.emplace(granule, std::move(*zone));
        });
    return out;
}

const FileIndexData::Counts& FileIndexData::counts(dstd::StringView path) {
    return evidence(
        counts_, path, IndexExtension::Counts,
        [](Counts& out, std::uint64_t granule, const auto& bytes) {
            auto counts = trace::index::extensions::kinds::decode_counts(bytes);
            if (!counts || !counts->compressed) return;
            auto& g = out[granule];
            g.observed = counts->observed;
            g.compressed = std::move(*counts->compressed);
        });
}

const FileIndexData::Blooms& FileIndexData::blooms(dstd::StringView path) {
    return evidence(
        blooms_, path, IndexExtension::Bloom,
        [](Blooms& out, std::uint64_t granule, const auto& bytes) {
            if (auto bloom =
                    trace::index::extensions::kinds::decode_bloom(bytes))
                out.emplace(granule, std::move(*bloom));
        });
}

const trace::index::extensions::ScalableBloomFilter* FileIndexData::file_bloom(
    dstd::StringView path) {
    auto it = file_blooms_.find(path);
    if (it == file_blooms_.end()) {
        dstd::Optional<trace::index::extensions::ScalableBloomFilter> bloom;
        const auto& name = evidence_name(path);
        if (name && current(IndexExtension::Bloom)) {
            auto bytes = trace::index::path_file(*snapshot, *file,
                                                 IndexExtension::Bloom, *name);
            if (!bytes)
                fail(std::move(bytes).error());
            else if (*bytes)
                bloom = trace::index::extensions::kinds::decode_bloom(**bytes);
        }
        it = file_blooms_.emplace(path, std::move(bloom)).first;
    }
    return it->second ? &*it->second : nullptr;
}

namespace {

dstd::String posting_key(dstd::StringView path, std::uint64_t value_hash) {
    dstd::String key;
    key.reserve(path.size() + 1 + 8);
    key.append(path);
    key.push_back('\0');
    dstd::append_u64_be(key, value_hash);
    return key;
}

}  // namespace

const dstd::Set<std::uint64_t>& FileIndexData::posting_chunks(
    dstd::StringView path, std::uint64_t value_hash) {
    auto key = posting_key(path, value_hash);
    auto it = posting_chunks_.find(key);
    if (it != posting_chunks_.end()) return it->second;
    auto& out = posting_chunks_[key];
    const auto& name = evidence_name(path);
    if (name && current(IndexExtension::Postings)) {
        auto granules =
            trace::index::posting_granules(*snapshot, *file, *name, value_hash);
        if (!granules) {
            fail(std::move(granules).error());
            return out;
        }
        for (auto g : *granules) out.insert(g);
    }
    return out;
}

dstd::Optional<bool> FileIndexData::posting_contains(dstd::StringView path,
                                                     std::uint64_t value_hash) {
    const auto& name = evidence_name(path);
    if (!name || !current(IndexExtension::Postings)) return dstd::nullopt;
    auto has = has_postings_.find(path);
    if (has == has_postings_.end()) {
        const auto found = trace::index::has_postings(*snapshot, *file, *name);
        if (!found.has_value()) {
            fail(found.error());
            return dstd::nullopt;
        }
        has = has_postings_.emplace(path, *found).first;
    }
    if (!has->second) return dstd::nullopt;
    auto key = posting_key(path, value_hash);
    auto it = posting_membership_.find(key);
    if (it != posting_membership_.end()) return it->second;
    const auto present =
        trace::index::has_posting(*snapshot, *file, *name, value_hash);
    if (!present.has_value()) {
        fail(present.error());
        return dstd::nullopt;
    }
    posting_membership_.emplace(key, *present);
    return *present;
}

}  // namespace dftracer::utils::trace::index::plan
