// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/big_endian.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/hash/value_hash.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/scope_exit.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/trace/index/extensions/kinds/payloads.h>
#include <dftracer/utils/trace/index/index_internal.h>
#include <dftracer/utils/trace/index/record_schema.h>
#include <dftracer/utils/trace/index/store/internal/index_decoding.h>
#include <dftracer/utils/trace/index/store/internal/index_encoding.h>
#include <dftracer/utils/trace/index/store/internal/statistics_codec.h>
#include <dftracer/utils/trace/index/store/layout.h>
#include <dftracer/utils/trace/index/store/store_layout.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/views/view_duql_internal.h>

#include <algorithm>

namespace dftracer::utils::trace::index {

using store::layout::Ext;

namespace store {

ColumnType merge_column_type(ColumnType a, ColumnType b) {
    if (a == b) return a;
    if (a == ColumnType::Unknown) return b;
    if (b == ColumnType::Unknown) return a;
    if ((a == ColumnType::Int64 && b == ColumnType::Float64) ||
        (a == ColumnType::Float64 && b == ColumnType::Int64))
        return ColumnType::Float64;
    return ColumnType::Json;
}

const char* column_type_name(ColumnType t) {
    switch (t) {
        case ColumnType::Int64:
            return "int64";
        case ColumnType::Float64:
            return "float64";
        case ColumnType::String:
            return "string";
        case ColumnType::Json:
            return "json";
        case ColumnType::Unknown:
            return "";
    }
    return "";
}

ColumnType seen_column_type(std::uint8_t seen) {
    auto has = [seen](PathType t) {
        return (seen >> static_cast<unsigned>(t)) & 1U;
    };
    const bool other = has(PathType::Uint) || has(PathType::Double) ||
                       has(PathType::Bool) || has(PathType::Int);
    if (has(PathType::Mixed) || (has(PathType::String) && other))
        return ColumnType::Json;
    if (has(PathType::String)) return ColumnType::String;
    if (has(PathType::Uint) || has(PathType::Double))
        return ColumnType::Float64;
    if (has(PathType::Bool) || has(PathType::Int)) return ColumnType::Int64;
    return ColumnType::Unknown;
}

}  // namespace store

namespace {

// A key is [kind][tail]. Its namespace names the extension and its scope
// names the file.
dstd::String kind_key(std::uint8_t kind) {
    return dstd::String(1, static_cast<char>(kind));
}

dstd::String file_key(std::uint8_t kind) { return kind_key(kind); }

dstd::String file_key(std::uint8_t kind, dstd::StringView tail) {
    dstd::String key = kind_key(kind);
    key.append(tail);
    return key;
}

dstd::String granule_key(std::uint8_t kind, std::uint64_t granule) {
    dstd::String key = kind_key(kind);
    dstd::append_u32_be(key, static_cast<std::uint32_t>(granule));
    return key;
}

dstd::String path_prefix(std::uint8_t kind, dstd::StringView path) {
    dstd::String key = kind_key(kind);
    key.append(path);
    key.push_back('\0');
    return key;
}

dstd::String path_granule_key(dstd::StringView path, std::uint64_t granule) {
    dstd::String key = path_prefix(store::layout::path_kind::DATA, path);
    dstd::append_u32_be(key, static_cast<std::uint32_t>(granule));
    return key;
}

dstd::String agg_partial_key(std::uint64_t chunk, std::uint32_t cat_id,
                             std::uint32_t name_id, std::uint32_t host_id,
                             std::uint32_t extra_id, std::uint8_t kind) {
    dstd::String key = granule_key(store::layout::agg_kind::PARTIAL, chunk);
    dstd::append_u32_be(key, cat_id);
    dstd::append_u32_be(key, name_id);
    dstd::append_u32_be(key, host_id);
    dstd::append_u32_be(key, extra_id);
    key.push_back(static_cast<char>(kind));
    return key;
}

dstd::String agg_file_partial_key(std::uint64_t chunk, std::uint32_t file_id,
                                  std::uint8_t kind) {
    dstd::String key =
        granule_key(store::layout::agg_kind::FILE_PARTIAL, chunk);
    dstd::append_u32_be(key, file_id);
    key.push_back(static_cast<char>(kind));
    return key;
}

dstd::StringView as_text(dstd::ByteView bytes) {
    return dstd::StringView(bytes.as<char>(), bytes.size());
}

dstd::String own(dstd::StringView bytes) {
    return dstd::String(bytes.data(), bytes.size());
}

std::uint32_t tail_u32(dstd::StringView key, std::size_t offset) {
    return store::layout::read_u32(key.substr(offset));
}

dstd::Unexpected<dstd::Error> bad_chunk_key() {
    return dstd::Unexpected<dstd::Error>(
        dstd::Error(dstd::Condition::Parse, "chunk record: malformed key"));
}

constexpr std::size_t CHUNK_KEY_BYTES = 1 + sizeof(std::uint32_t);

template <class T>
struct ResultValue {
    using type = T;
};
template <class T>
struct ResultValue<dstd::Result<T>> {
    using type = T;
};
template <class T>
inline constexpr bool IS_RESULT = false;
template <class T>
inline constexpr bool IS_RESULT<dstd::Result<T>> = true;

dftracer::utils::store::Namespace read_ns(
    const dftracer::utils::store::NamespaceSpec& spec) {
    dftracer::utils::store::Namespace ns;
    ns.spec = spec;
    return ns;
}

dftracer::utils::store::Namespace read_ns(Ext ext) {
    return read_ns(ext_spec(ext));
}

bool ready(const Snapshot& snapshot, const FileRef& file, Ext ext) {
    const dftracer::utils::store::Snapshot* snap =
        IndexAccess::store_snapshot(snapshot);
    if (snap == nullptr) return false;
    return snap->copy_info(read_ns(ext), IndexAccess::scope(file)).state ==
           dftracer::utils::store::ScopeState::Ready;
}

/// Calls step(cursor) at each record under `prefix`. step returns false to
/// stop, or a dstd::Result<bool> whose error ends the scan.
template <class Step>
dstd::Result<void> scan_cursor(const Snapshot& snapshot, const FileRef& file,
                               const dftracer::utils::store::Namespace& ns,
                               dstd::StringView prefix, Step&& step) {
    const dftracer::utils::store::Snapshot* snap =
        IndexAccess::store_snapshot(snapshot);
    if (snap == nullptr) return {};
    dftracer::utils::store::Cursor cursor =
        snap->scan(ns, IndexAccess::scope(file), dstd::ByteView(prefix));
    for (; !cursor.at_end(); cursor.next()) {
        auto more = step(cursor);
        if (!more.has_value()) return more.error();
        if (!*more) break;
    }
    if (cursor.error()) return dstd::Unexpected<dstd::Error>(*cursor.error());
    return {};
}

/// Calls fn(key, value) for each record under `prefix`. fn returns false to
/// stop. fn returns either bool or a dstd::Result<bool>, whose error ends the
/// scan.
template <class Fn>
dstd::Result<void> scan_payloads(const Snapshot& snapshot, const FileRef& file,
                                 const dftracer::utils::store::Namespace& ns,
                                 dstd::StringView prefix, Fn&& fn) {
    return scan_cursor(
        snapshot, file, ns, prefix,
        [&](dftracer::utils::store::Cursor& cursor) -> dstd::Result<bool> {
            auto value = cursor.value();
            if (!value) return dstd::Unexpected<dstd::Error>(value.error());
            const dstd::StringView body = as_text(*value);
            auto step = fn(as_text(cursor.key()), body);
            if constexpr (IS_RESULT<decltype(step)>) {
                if (!step.has_value()) return step.error();
                return *step;
            } else {
                return step;
            }
        });
}

/// Calls fn(chunk, value) for each chunk record of `kind` in `ext`. An error
/// of fn, a dstd::Result<void>, ends the scan.
template <class Fn>
dstd::Result<void> scan_chunks(const Snapshot& snapshot, const FileRef& file,
                               Ext ext, std::uint8_t kind, Fn&& fn) {
    return scan_payloads(
        snapshot, file, read_ns(ext), kind_key(kind),
        [&](dstd::StringView key, dstd::StringView body) -> dstd::Result<bool> {
            if (key.size() != CHUNK_KEY_BYTES) return bad_chunk_key();
            auto taken = fn(tail_u32(key, 1), body);
            if (!taken) return taken.error();
            return true;
        });
}

/// Calls fn(inner key) for each record under `prefix`, whatever its value. fn
/// returns false to stop.
template <class Fn>
dstd::Result<void> scan_keys(const Snapshot& snapshot, const FileRef& file,
                             const dftracer::utils::store::Namespace& ns,
                             dstd::StringView prefix, Fn&& fn) {
    return scan_cursor(
        snapshot, file, ns, prefix,
        [&](dftracer::utils::store::Cursor& cursor) -> dstd::Result<bool> {
            return fn(as_text(cursor.key()));
        });
}

/// fn(value) of the record at `key`, which returns the decoded value or a
/// dstd::Result of it. Empty when the key is absent.
template <class Fn>
auto get_decoded(const Snapshot& snapshot, const FileRef& file,
                 const dftracer::utils::store::Namespace& ns,
                 dstd::StringView key, Fn&& fn)
    -> dstd::Result<dstd::Optional<
        typename ResultValue<decltype(fn(dstd::StringView{}))>::type>> {
    using Raw = decltype(fn(dstd::StringView{}));
    using Out = typename ResultValue<Raw>::type;
    const dftracer::utils::store::Snapshot* snap =
        IndexAccess::store_snapshot(snapshot);
    if (snap == nullptr) return dstd::Optional<Out>{};
    auto found = snap->get(ns, IndexAccess::scope(file), dstd::ByteView(key));
    if (!found) return dstd::Unexpected<dstd::Error>(found.error());
    if (!*found) return dstd::Optional<Out>{};
    auto decoded = fn(as_text((*found)->bytes()));
    if constexpr (IS_RESULT<Raw>) {
        if (!decoded) return decoded.error();
        return dstd::Optional<Out>(std::move(*decoded));
    } else {
        return dstd::Optional<Out>(std::move(decoded));
    }
}

dstd::Result<dstd::Optional<dstd::String>> get_string(const Snapshot& snapshot,
                                                      const FileRef& file,
                                                      Ext ext,
                                                      dstd::StringView key) {
    return get_decoded(snapshot, file, read_ns(ext), key,
                       [](dstd::StringView body) { return own(body); });
}

/// The highest format version of each plugin namespace the store declares.
dstd::Result<dstd::Map<dstd::String, std::uint32_t>> plugin_versions(
    const dftracer::utils::store::Snapshot& snap) {
    const dstd::StringView prefix(store::store_layout::PLUGIN_NAMESPACE_PREFIX);
    auto declared = snap.namespaces();
    if (!declared) return dstd::Unexpected<dstd::Error>(declared.error());
    dstd::Map<dstd::String, std::uint32_t> versions;
    for (const dftracer::utils::store::NamespaceDecl& entry : *declared) {
        const dstd::StringView name(entry.name.data(), entry.name.size());
        if (!name.starts_with(prefix)) continue;
        std::uint32_t& known =
            versions[dstd::String(name.substr(prefix.size()))];
        known = std::max(known, entry.format_version);
    }
    return versions;
}

/// The plugin namespace the file holds a copy of. Nullopt when it holds none.
dstd::Result<dstd::Optional<dftracer::utils::store::Namespace>>
plugin_namespace(const Snapshot& snapshot, const FileRef& file,
                 dstd::StringView name) {
    const dftracer::utils::store::Snapshot* snap =
        IndexAccess::store_snapshot(snapshot);
    if (snap == nullptr)
        return dstd::Optional<dftracer::utils::store::Namespace>{};
    auto versions = plugin_versions(*snap);
    if (!versions) return dstd::Unexpected<dstd::Error>(versions.error());
    const auto known = versions->find(dstd::String(name));
    if (known == versions->end())
        return dstd::Optional<dftracer::utils::store::Namespace>{};
    const dftracer::utils::store::Namespace ns =
        read_ns(plugin_spec(name, known->second));
    const dftracer::utils::store::CopyInfo info =
        snap->copy_info(ns, IndexAccess::scope(file));
    if (info.state != dftracer::utils::store::ScopeState::Ready &&
        info.state != dftracer::utils::store::ScopeState::Failed)
        return dstd::Optional<dftracer::utils::store::Namespace>{};
    return dstd::Optional<dftracer::utils::store::Namespace>(ns);
}

void put_value(FileBuild& build, Ext ext, dstd::StringView key,
               dstd::StringView body) {
    IndexAccess::put(build, ext, dstd::ByteView(key), dstd::ByteView(body));
}

void put_bare(FileBuild& build, Ext ext, dstd::StringView key) {
    IndexAccess::put(build, ext, dstd::ByteView(key), dstd::ByteView());
}

bool builtin(FileBuild& build, store::IndexExtension ext) {
    if (ext != Ext::Plugin) return true;
    IndexAccess::record_error(build,
                              dstd::Error(dstd::Condition::InvalidArgument,
                                          "index: not a built-in extension"));
    return false;
}

constexpr std::uint32_t AGG_META_VERSION = 0;

bool builtin_ext(Ext ext) { return ext != Ext::Plugin; }

dstd::Result<void> invalid_result(dstd::StringView message) {
    return dstd::Unexpected<dstd::Error>(
        dstd::Error(dstd::Condition::InvalidArgument, message));
}

dstd::Expected<schemas::dft::agg::ChunkColumns, dstd::Error> decode_block(
    dstd::StringView body) {
    auto block =
        schemas::dft::agg::decode_chunk_columns(dstd::Span<const std::uint8_t>(
            reinterpret_cast<const std::uint8_t*>(body.data()), body.size()));
    if (!block)
        return dstd::Unexpected<dstd::Error>(dstd::Error(
            dstd::Condition::Parse, "chunk columns: malformed record"));
    return std::move(*block);
}

/// An id the file holds no entry for gets the empty text.
void fill_texts(const dstd::HashMap<std::uint32_t, dstd::String>& texts,
                schemas::dft::agg::ChunkColumns& block) {
    block.texts.resize(block.ids.size());
    for (std::size_t i = 0; i < block.ids.size(); ++i) {
        const auto at = texts.find(block.ids[i]);
        if (at != texts.end()) block.texts[i] = at->second;
    }
}

/// The payload of each granule record of `path` in `ns`, by granule id.
dstd::Result<GranuleList> collect_granules(
    const Snapshot& snapshot, const FileRef& file,
    const dftracer::utils::store::Namespace& ns, dstd::StringView path) {
    GranuleList out;
    const dstd::String prefix =
        path_prefix(store::layout::path_kind::DATA, path);
    auto scanned = scan_payloads(
        snapshot, file, ns, prefix,
        [&](dstd::StringView key, dstd::StringView body) {
            if (key.size() == prefix.size() + 4)
                out.emplace_back(tail_u32(key, prefix.size()), own(body));
            return true;
        });
    if (!scanned) return dstd::Unexpected<dstd::Error>(scanned.error());
    return out;
}

}  // namespace

dftracer::utils::store::NamespaceSpec ext_spec(store::IndexExtension ext) {
    dftracer::utils::store::NamespaceSpec spec;
    const dstd::String name = store::store_layout::namespace_name(ext);
    spec.name.assign(name.data(), name.size());
    spec.format_version = store::layout::ext_version(ext);
    // A grown file adds a copy of only its new keys, so a build replaces older
    // copies by asking for it at publish.
    spec.shared = true;
    return spec;
}

dftracer::utils::store::NamespaceSpec agg_meta_spec(dstd::StringView name) {
    dftracer::utils::store::NamespaceSpec spec;
    const dstd::String full = store::store_layout::agg_meta_namespace_name(
        dstd::StringView(name.data(), name.size()));
    spec.name.assign(full.data(), full.size());
    spec.format_version = AGG_META_VERSION;
    return spec;
}

dstd::String agg_meta_key(dstd::StringView name) {
    return file_key(store::layout::agg_kind::META, name);
}

dftracer::utils::store::NamespaceSpec plugin_spec(dstd::StringView name,
                                                  std::uint32_t version) {
    dftracer::utils::store::NamespaceSpec spec;
    const dstd::String full = store::store_layout::plugin_namespace_name(name);
    spec.name.assign(full.data(), full.size());
    spec.format_version = version;
    return spec;
}

dstd::Result<dstd::Vector<gzip::GzipMemberRecord>> members(
    const Snapshot& snapshot, const FileRef& file) {
    dstd::Vector<gzip::GzipMemberRecord> out;
    if (!ready(snapshot, file, Ext::Members)) return out;
    auto scanned = scan_chunks(
        snapshot, file, Ext::Members, store::layout::members::MEMBER,
        [&](std::uint32_t chunk, dstd::StringView body) -> dstd::Result<void> {
            auto member =
                store::internal::decoding::decode_gzip_member(chunk, body);
            if (!member) return member.error();
            out.push_back(std::move(*member));
            return {};
        });
    if (!scanned) return dstd::Unexpected<dstd::Error>(scanned.error());
    return out;
}

dstd::Result<dstd::Vector<gzip::ChunkSpan>> spans(const Snapshot& snapshot,
                                                  const FileRef& file) {
    auto found = members(snapshot, file);
    if (!found) return dstd::Unexpected<dstd::Error>(found.error());
    dstd::Vector<gzip::ChunkSpan> out;
    out.reserve(found->size());
    for (const auto& member : *found) {
        out.push_back({member.uc_offset, member.uc_size, member.first_line_num,
                       member.last_line_num, member.opens_mid_line});
    }
    return out;
}

dstd::Result<dstd::Optional<dstd::String>> restart_window(
    const Snapshot& snapshot, const FileRef& file, std::uint64_t member_idx) {
    return get_string(snapshot, file, Ext::Members,
                      granule_key(store::layout::members::RESTART, member_idx));
}

dstd::Result<dstd::Optional<store::FileMetadataResult>> file_metadata(
    const Snapshot& snapshot, const FileRef& file) {
    return get_decoded(
        snapshot, file, read_ns(Ext::Members),
        file_key(store::layout::members::METADATA), [](dstd::StringView body) {
            return store::internal::decoding::decode_metadata_record(body);
        });
}

dstd::Result<dstd::Vector<schemas::dft::ChunkStatisticsResult>> chunk_stats(
    const Snapshot& snapshot, const FileRef& file) {
    dstd::Vector<schemas::dft::ChunkStatisticsResult> out;
    if (!extension_current(snapshot, file, Ext::Stats)) return out;
    auto scanned = scan_chunks(
        snapshot, file, Ext::Stats, store::layout::stats_kind::CHUNK_STATS,
        [&](std::uint32_t chunk, dstd::StringView body) -> dstd::Result<void> {
            auto stats =
                store::internal::decoding::decode_chunk_statistics_value(body);
            if (!stats) return stats.error();
            out.push_back({chunk, std::move(*stats)});
            return {};
        });
    if (!scanned) return dstd::Unexpected<dstd::Error>(scanned.error());
    return out;
}

dstd::Result<dstd::Optional<schemas::dft::MergedStatisticsResult>> scalar_stats(
    const Snapshot& snapshot, const FileRef& file) {
    if (!extension_current(snapshot, file, Ext::Stats))
        return dstd::Optional<schemas::dft::MergedStatisticsResult>{};
    return get_decoded(
        snapshot, file, read_ns(Ext::Stats),
        file_key(store::layout::stats_kind::FILE_SCALAR_STATS),
        [](dstd::StringView body) {
            return store::internal::decode_file_scalar_stats_value(body);
        });
}

dstd::Result<dstd::Optional<dstd::StringViewMap<std::uint64_t>>> pid_tid_counts(
    const Snapshot& snapshot, const FileRef& file) {
    if (!extension_current(snapshot, file, Ext::Stats))
        return dstd::Optional<dstd::StringViewMap<std::uint64_t>>{};
    return get_decoded(
        snapshot, file, read_ns(Ext::Stats),
        file_key(store::layout::stats_kind::FILE_PID_TID_COUNTS),
        [](dstd::StringView body) {
            return store::internal::decoding::decode_count_map_value(body);
        });
}

dstd::Result<dstd::Optional<dstd::HashMap<std::uint64_t, store::ChunkMetadata>>>
chunk_meta(const Snapshot& snapshot, const FileRef& file) {
    using Map = dstd::HashMap<std::uint64_t, store::ChunkMetadata>;
    if (!extension_current(snapshot, file, Ext::Metadata))
        return dstd::Optional<Map>{};
    Map out;
    auto scanned = scan_chunks(
        snapshot, file, Ext::Metadata, store::layout::metadata_kind::CHUNK,
        [&](std::uint32_t chunk, dstd::StringView body) -> dstd::Result<void> {
            if (auto metadata = store::layout::decode_chunk_metadata(body))
                out.emplace(chunk, std::move(*metadata));
            return {};
        });
    if (!scanned) return dstd::Unexpected<dstd::Error>(scanned.error());
    return dstd::Optional<Map>(std::move(out));
}

dstd::Result<dstd::Vector<dstd::Pair<dstd::String, store::PathStat>>> catalog(
    const Snapshot& snapshot, const FileRef& file) {
    dstd::Vector<dstd::Pair<dstd::String, store::PathStat>> out;
    if (!extension_current(snapshot, file, Ext::Catalog)) return out;
    auto read = for_each_catalog_path(
        snapshot, file,
        [&](dstd::StringView path, const store::PathStat& stat) {
            out.emplace_back(own(path), stat);
        });
    if (!read) return dstd::Unexpected<dstd::Error>(read.error());
    return out;
}

dstd::Result<dstd::Optional<store::PathStat>> catalog_path(
    const Snapshot& snapshot, const FileRef& file, dstd::StringView path) {
    auto body = get_string(snapshot, file, Ext::Catalog,
                           file_key(store::layout::catalog_kind::PATH, path));
    if (!body) return body.error();
    if (!*body) return dstd::Optional<store::PathStat>{};
    return store::layout::decode_path_stat(**body);
}

dstd::Result<void> for_each_catalog_path_below(
    const Snapshot& snapshot, const FileRef& file, dstd::StringView base,
    dstd::FunctionRef<bool(dstd::StringView path, const store::PathStat& stat)>
        fn) {
    dstd::String prefix = file_key(store::layout::catalog_kind::PATH, base);
    if (!base.empty()) prefix.push_back('.');
    return scan_payloads(snapshot, file, read_ns(Ext::Catalog), prefix,
                         [&](dstd::StringView key, dstd::StringView body) {
                             const auto stat =
                                 store::layout::decode_path_stat(body);
                             return !stat || fn(key.substr(1), *stat);
                         });
}

dstd::Result<void> for_each_catalog_path(
    const Snapshot& snapshot, const FileRef& file,
    dstd::FunctionRef<void(dstd::StringView path, const store::PathStat& stat)>
        fn) {
    return for_each_catalog_path_below(
        snapshot, file, "",
        [&](dstd::StringView path, const store::PathStat& stat) {
            fn(path, stat);
            return true;
        });
}

dstd::Result<dstd::Optional<dstd::String>> schema(const Snapshot& snapshot,
                                                  const FileRef& file) {
    if (!ready(snapshot, file, Ext::Profile))
        return dstd::Optional<dstd::String>{};
    return get_string(snapshot, file, Ext::Profile,
                      file_key(store::layout::profile_kind::ID));
}

dstd::Result<bool> made_with(const Snapshot& snapshot, const FileRef& file,
                             const RecordSchema& wanted) {
    const auto state = extension_state(snapshot, file, Ext::Profile);
    if (!state || state->params_hash != wanted.params_hash()) return false;
    const auto id = schema(snapshot, file);
    if (!id) return id.error();
    return !*id || dstd::StringView(**id) == dstd::StringView(wanted.id);
}

dstd::Result<const RecordSchema*> made_schema(const Snapshot& snapshot,
                                              const FileRef& file) {
    // Only the schema that the index names can match.
    const auto id = schema(snapshot, file);
    if (!id) return id.error();
    dstd::Vector<const RecordSchema*> known;
    if (*id) {
        const auto named = find_schema(**id);
        if (!named) return named.error();
        if (*named) known.push_back(*named);
    } else {
        auto all = registered_schemas();
        if (!all) return all.error();
        known = std::move(*all);
    }
    for (const RecordSchema* one : known) {
        const auto same = made_with(snapshot, file, *one);
        if (!same.has_value()) return same.error();
        if (*same) return one;
    }
    return nullptr;
}

dstd::Result<bool> shares_metadata(const Snapshot& snapshot,
                                   const FileRef& file,
                                   const RecordSchema& wanted) {
    if (wanted.decoder != Decoder::Dftracer) return false;
    const auto made = made_schema(snapshot, file);
    if (!made.has_value()) return made.error();
    return *made && (*made)->decoder == Decoder::Dftracer;
}

dstd::Result<bool> shares_fields(const Snapshot& snapshot, const FileRef& file,
                                 const RecordSchema& wanted,
                                 const dstd::StringViewSet& fields) {
    const auto made = made_schema(snapshot, file);
    if (!made.has_value()) return made.error();
    if (!*made) return false;
    const RecordSchema& own = **made;
    if (own.decoder != wanted.decoder || own.data != wanted.data ||
        own.args_fallback != wanted.args_fallback)
        return false;
    dstd::Vector<dstd::String> read;
    for (const dstd::String& field : fields) {
        read.push_back(common::decode_column_key(field, true));
        read.push_back(dstd::fmt<"args.{}">(read.back()));
    }
    const auto is_at_or_below = [](dstd::StringView path,
                                   dstd::StringView base) {
        return path.starts_with(base) &&
               (path.size() == base.size() || path[base.size()] == '.');
    };
    // Whether no field that only `one` declares this way changes the read.
    const auto keeps = [&](const RecordSchema& one, const RecordSchema& other) {
        for (const auto& [path, at] : one.fields_by_path) {
            const FieldSpec& a = one.fields[at];
            const FieldSpec* b = other.field_at(path);
            if (b && a.type == b->type && a.role == b->role &&
                a.unit == b->unit)
                continue;
            // The dftracer decoder reads the roles of every schema alike.
            if (own.decoder == Decoder::Path && a.role != Role::None)
                return false;
            for (const dstd::String& key : read)
                if (is_at_or_below(key, path) || is_at_or_below(path, key))
                    return false;
        }
        return true;
    };
    return keeps(own, wanted) && keeps(wanted, own);
}

dstd::Result<bool> shares_times(const Snapshot& snapshot, const FileRef& file,
                                const RecordSchema& wanted) {
    const auto made = made_schema(snapshot, file);
    if (!made.has_value()) return made.error();
    if (!*made) return false;
    const RecordSchema& own = **made;
    if (own.decoder != wanted.decoder) return false;
    // The dftracer decoder reads the times of every schema alike.
    if (own.decoder == Decoder::Dftracer) return true;
    const auto is_same = [&](dstd::StringView path, dstd::StringView other) {
        const FieldSpec* a = own.field_at(path);
        const FieldSpec* b = wanted.field_at(other);
        return path == other && (a ? a->type : FieldType::Json) ==
                                    (b ? b->type : FieldType::Json);
    };
    return own.data == wanted.data &&
           own.roles.time_unit == wanted.roles.time_unit &&
           own.roles.duration_unit == wanted.roles.duration_unit &&
           is_same(own.roles.time, wanted.roles.time) &&
           is_same(own.roles.duration, wanted.roles.duration);
}

namespace {

// Whether the index says which schema the evidence of the file is made with.
// The mark of a scan that read other contents of the file says nothing. An id
// is of the file itself, whatever it holds.
dstd::Result<bool> has_evidence_schema(const Snapshot& snapshot,
                                       const FileRef& file) {
    if (extension_current(snapshot, file, Ext::Profile)) return true;
    const auto id = schema(snapshot, file);
    if (!id.has_value()) return id.error();
    return id->has_value();
}

}  // namespace

bool lacks_scan_copy(const Snapshot& snapshot, const FileRef& file,
                     store::IndexExtension ext) {
    if (!extension_current(snapshot, file, ext)) return true;
    if (ext != Ext::Stats) return false;
    const auto has = has_evidence_schema(snapshot, file);
    return has.has_value() && !*has;
}

dstd::Result<ScanEvidence> scan_evidence(
    const Snapshot& snapshot, const FileRef& file, store::IndexExtension ext,
    const RecordSchema& schema, dstd::FunctionRef<bool()> is_own_schema) {
    const auto has = has_evidence_schema(snapshot, file);
    if (!has.has_value()) return has.error();
    if (*has) {
        const auto same = made_with(snapshot, file, schema);
        if (!same.has_value()) return same.error();
        return *same ? ScanEvidence::Same : ScanEvidence::Refused;
    }
    if (!is_own_schema()) return ScanEvidence::Refused;
    // A catalog alone does not vouch for the evidence next to it.
    return ext == Ext::Stats || !extension_current(snapshot, file, Ext::Stats)
               ? ScanEvidence::First
               : ScanEvidence::Same;
}

dstd::Result<dstd::Optional<dstd::String>> rowset(const Snapshot& snapshot,
                                                  const FileRef& file,
                                                  dstd::StringView name) {
    if (!extension_current(snapshot, file, Ext::Rowset))
        return dstd::Optional<dstd::String>{};
    return get_string(snapshot, file, Ext::Rowset,
                      path_prefix(store::layout::rowset_kind::FRAME, name));
}

dstd::Result<dstd::Optional<store::FormatRecord>> format_record(
    const Snapshot& snapshot, const FileRef& file) {
    if (!extension_current(snapshot, file, Ext::Format))
        return dstd::Optional<store::FormatRecord>{};
    auto body = get_string(snapshot, file, Ext::Format,
                           file_key(store::layout::format_kind::RECORD));
    if (!body) return dstd::Unexpected<dstd::Error>(body.error());
    if (!*body) return dstd::Optional<store::FormatRecord>{};
    auto record = store::layout::decode_format_record(**body);
    if (!record)
        return dstd::Unexpected<dstd::Error>(dstd::Error(
            dstd::Condition::Parse, "format record: malformed value"));
    return dstd::Optional<store::FormatRecord>(std::move(*record));
}

dstd::Result<dstd::Vector<dstd::String>> paths(const Snapshot& snapshot,
                                               const FileRef& file,
                                               store::IndexExtension ext) {
    dstd::Vector<dstd::String> out;
    if (ext == Ext::Plugin) return out;
    auto scanned = scan_keys(snapshot, file, read_ns(ext),
                             kind_key(store::layout::path_kind::PATHS),
                             [&](dstd::StringView key) {
                                 out.push_back(own(key.substr(1)));
                                 return true;
                             });
    if (!scanned) return dstd::Unexpected<dstd::Error>(scanned.error());
    return out;
}

dstd::Result<GranuleList> granules(const Snapshot& snapshot,
                                   const FileRef& file,
                                   store::IndexExtension ext,
                                   dstd::StringView path) {
    if (ext == Ext::Plugin) return GranuleList{};
    return collect_granules(snapshot, file, read_ns(ext), path);
}

dstd::Result<dstd::Optional<dstd::String>> path_file(const Snapshot& snapshot,
                                                     const FileRef& file,
                                                     store::IndexExtension ext,
                                                     dstd::StringView path) {
    if (ext == Ext::Plugin) return dstd::Optional<dstd::String>{};
    return get_string(snapshot, file, ext,
                      file_key(store::layout::path_kind::FILE, path));
}

dstd::Result<bool> has_postings(const Snapshot& snapshot, const FileRef& file,
                                dstd::StringView path) {
    bool found = false;
    auto scanned =
        scan_keys(snapshot, file, read_ns(Ext::Postings),
                  path_prefix(store::layout::path_kind::IN_FILE, path),
                  [&](dstd::StringView) {
                      found = true;
                      return false;
                  });
    if (!scanned) return dstd::Unexpected<dstd::Error>(scanned.error());
    if (!found) return false;
    const dftracer::utils::store::Snapshot* snap =
        IndexAccess::store_snapshot(snapshot);
    if (snap == nullptr) return false;
    const dstd::String marker = file_key(store::layout::path_kind::PATHS, path);
    auto body = snap->get(read_ns(Ext::Postings), IndexAccess::scope(file),
                          dstd::ByteView(marker));
    if (!body) return dstd::Unexpected<dstd::Error>(body.error());
    if (!body->has_value()) return false;
    const dstd::StringView version = as_text((*body)->bytes());
    return version.size() == 1 && static_cast<std::uint8_t>(version[0]) ==
                                      dstd::hash::VALUE_HASH_VERSION;
}

dstd::Result<bool> has_posting(const Snapshot& snapshot, const FileRef& file,
                               dstd::StringView path,
                               std::uint64_t value_hash) {
    const dftracer::utils::store::Snapshot* snap =
        IndexAccess::store_snapshot(snapshot);
    if (snap == nullptr) return false;
    dstd::String key = path_prefix(store::layout::path_kind::IN_FILE, path);
    dstd::append_u64_be(key, value_hash);
    auto found = snap->get(read_ns(Ext::Postings), IndexAccess::scope(file),
                           dstd::ByteView(key));
    if (!found) return dstd::Unexpected<dstd::Error>(found.error());
    return found->has_value();
}

dstd::Result<dstd::Vector<SummaryRow>> summary_rows(const Snapshot& snapshot,
                                                    const FileRef& file) {
    dstd::Vector<SummaryRow> out;
    for (auto ext : {Ext::Zonemap, Ext::Bloom, Ext::Counts}) {
        auto listed = paths(snapshot, file, ext);
        if (!listed) return dstd::Unexpected<dstd::Error>(listed.error());
        std::sort(listed->begin(), listed->end());
        for (const dstd::String& path : *listed) {
            auto stored = granules(snapshot, file, ext, path);
            if (!stored) return dstd::Unexpected<dstd::Error>(stored.error());
            for (const auto& [chunk, payload] : *stored) {
                SummaryRow row;
                row.path = path;
                row.chunk = chunk;
                row.summary = dstd::String(store::extension_name(ext));
                row.bytes = payload.size();
                if (ext == Ext::Bloom) {
                    if (auto bloom = extensions::kinds::decode_bloom(payload))
                        row.hash_version = bloom->hash_version();
                }
                out.push_back(std::move(row));
            }
        }
    }
    auto listed = paths(snapshot, file, Ext::Postings);
    if (!listed) return dstd::Unexpected<dstd::Error>(listed.error());
    std::sort(listed->begin(), listed->end());
    for (const dstd::String& path : *listed) {
        dstd::Map<std::uint64_t, std::uint64_t> per_chunk;
        const dstd::String prefix =
            path_prefix(store::layout::path_kind::IN_GRANULE, path);
        auto scanned =
            scan_keys(snapshot, file, read_ns(Ext::Postings), prefix,
                      [&](dstd::StringView key) {
                          if (key.size() == prefix.size() + 8 + 4)
                              ++per_chunk[tail_u32(key, prefix.size() + 8)];
                          return true;
                      });
        if (!scanned) return dstd::Unexpected<dstd::Error>(scanned.error());
        const dftracer::utils::store::Snapshot* snap =
            IndexAccess::store_snapshot(snapshot);
        std::uint32_t version = 0;
        if (snap != nullptr) {
            const dstd::String marker =
                file_key(store::layout::path_kind::PATHS, path);
            auto body =
                snap->get(read_ns(Ext::Postings), IndexAccess::scope(file),
                          dstd::ByteView(marker));
            if (!body) return dstd::Unexpected<dstd::Error>(body.error());
            if (body->has_value()) {
                const dstd::StringView text = as_text((*body)->bytes());
                if (text.size() == 1)
                    version = static_cast<std::uint8_t>(text[0]);
            }
        }
        for (const auto& [chunk, count] : per_chunk) {
            SummaryRow row;
            row.path = path;
            row.chunk = chunk;
            row.summary = "postings";
            row.bytes = count * 8;
            row.hash_version = version;
            out.push_back(std::move(row));
        }
    }
    return out;
}

dataframe::DataFrame summary_frame(dstd::Span<const SummaryRow> rows) {
    const std::size_t n = rows.size();
    dstd::Vector<dstd::StringView> paths;
    dstd::Vector<dstd::StringView> names;
    dstd::Vector<std::int64_t> chunks;
    dstd::Vector<std::int64_t> bytes;
    dstd::Vector<std::int64_t> versions;
    dstd::Vector<std::uint8_t> valid((n + 7) / 8, 0);
    for (std::size_t i = 0; i < n; ++i) {
        paths.push_back(rows[i].path);
        names.push_back(rows[i].summary);
        chunks.push_back(static_cast<std::int64_t>(rows[i].chunk));
        bytes.push_back(static_cast<std::int64_t>(rows[i].bytes));
        versions.push_back(rows[i].hash_version ? static_cast<std::int64_t>(
                                                      *rows[i].hash_version)
                                                : 0);
        if (rows[i].hash_version)
            valid[i / 8] =
                static_cast<std::uint8_t>(valid[i / 8] | (1U << (i % 8)));
    }
    const auto count = static_cast<std::int64_t>(n);
    dataframe::DataFrame frame;
    const auto add = [&](dstd::StringView name, dataframe::Series column) {
        frame.names.emplace_back(name);
        frame.columns.push_back(std::move(column));
    };
    add("path", dataframe::Series::strings(
                    dstd::Span<const dstd::StringView>(paths.data(), n)));
    add("chunk", dataframe::Series::flat_i64(chunks.data(), count));
    add("summary", dataframe::Series::strings(
                       dstd::Span<const dstd::StringView>(names.data(), n)));
    add("bytes", dataframe::Series::flat_i64(bytes.data(), count));
    add("hash_version",
        dataframe::Series::flat_i64(versions.data(), count, valid.data()));
    return frame;
}

dstd::Result<dstd::Vector<std::uint64_t>> posting_granules(
    const Snapshot& snapshot, const FileRef& file, dstd::StringView path,
    std::uint64_t value_hash) {
    dstd::Vector<std::uint64_t> out;
    dstd::String prefix =
        path_prefix(store::layout::path_kind::IN_GRANULE, path);
    dstd::append_u64_be(prefix, value_hash);
    auto scanned =
        scan_keys(snapshot, file, read_ns(Ext::Postings), prefix,
                  [&](dstd::StringView key) {
                      if (key.size() == prefix.size() + 4)
                          out.push_back(tail_u32(key, prefix.size()));
                      return true;
                  });
    if (!scanned) return dstd::Unexpected<dstd::Error>(scanned.error());
    return out;
}

dstd::Result<dstd::Vector<PluginCopy>> plugins(const Snapshot& snapshot,
                                               const FileRef& file) {
    dstd::Vector<PluginCopy> out;
    const dftracer::utils::store::Snapshot* snap =
        IndexAccess::store_snapshot(snapshot);
    if (snap == nullptr) return out;
    auto versions = plugin_versions(*snap);
    if (!versions) return dstd::Unexpected<dstd::Error>(versions.error());
    for (const auto& [name, version] : *versions) {
        const dftracer::utils::store::CopyInfo info = snap->copy_info(
            read_ns(plugin_spec(name, version)), IndexAccess::scope(file));
        if (info.state != dftracer::utils::store::ScopeState::Ready &&
            info.state != dftracer::utils::store::ScopeState::Failed)
            continue;
        out.push_back({own(name), version, info.params_hash,
                       IndexAccess::copy_current(info, file, false)});
    }
    return out;
}

dstd::Result<dstd::Optional<PluginData>> plugin(const Snapshot& snapshot,
                                                const FileRef& file,
                                                dstd::StringView name) {
    auto granules = plugin_granules(snapshot, file, name);
    if (!granules) return dstd::Unexpected<dstd::Error>(granules.error());
    if (!*granules) return dstd::Optional<PluginData>{};
    auto whole = plugin_file(snapshot, file, name);
    if (!whole) return dstd::Unexpected<dstd::Error>(whole.error());
    return dstd::Optional<PluginData>(
        PluginData{std::move(**granules), std::move(*whole)});
}

dstd::Result<dstd::Optional<GranuleList>> plugin_granules(
    const Snapshot& snapshot, const FileRef& file, dstd::StringView name) {
    auto ns = plugin_namespace(snapshot, file, name);
    if (!ns) return dstd::Unexpected<dstd::Error>(ns.error());
    if (!*ns) return dstd::Optional<GranuleList>{};
    auto out = collect_granules(snapshot, file, **ns, name);
    if (!out) return dstd::Unexpected<dstd::Error>(out.error());
    return dstd::Optional<GranuleList>(std::move(*out));
}

dstd::Result<dstd::Optional<dstd::String>> plugin_file(const Snapshot& snapshot,
                                                       const FileRef& file,
                                                       dstd::StringView name) {
    auto ns = plugin_namespace(snapshot, file, name);
    if (!ns) return dstd::Unexpected<dstd::Error>(ns.error());
    if (!*ns) return dstd::Optional<dstd::String>{};
    return get_decoded(snapshot, file, **ns,
                       file_key(store::layout::path_kind::FILE, name),
                       [](dstd::StringView body) { return own(body); });
}

namespace {

// Calls fn(tail, kind, bytes) for each record under `prefix`: a key tail of
// `record_bytes` ending in the partial's kind byte. `what` names the record in
// an error.
template <class Fn>
dstd::Result<void> scan_agg_partials(const Snapshot& snapshot,
                                     const FileRef& file,
                                     dstd::StringView prefix,
                                     std::size_t record_bytes,
                                     dstd::StringView what, Fn&& fn) {
    dstd::Optional<dstd::Error> failed;
    auto scanned = scan_payloads(
        snapshot, file, read_ns(Ext::Agg), prefix,
        [&](dstd::StringView key, dstd::StringView body) {
            const dstd::StringView tail = key.substr(prefix.size());
            if (tail.size() != record_bytes) {
                failed = dstd::Error(dstd::Condition::Parse,
                                     dstd::fmt<"{}: malformed record">(what));
                return false;
            }
            const auto kind = static_cast<std::uint8_t>(tail[record_bytes - 1]);
            if (kind > static_cast<std::uint8_t>(
                           schemas::dft::agg::PartialKind::Aggregated)) {
                failed = dstd::Error(dstd::Condition::Parse,
                                     dstd::fmt<"{}: unknown kind">(what));
                return false;
            }
            const dstd::Span<const std::uint8_t> bytes(
                reinterpret_cast<const std::uint8_t*>(body.data()),
                body.size());
            return fn(tail, static_cast<schemas::dft::agg::PartialKind>(kind),
                      bytes);
        });
    if (failed) return dstd::Unexpected<dstd::Error>(*failed);
    if (!scanned) return dstd::Unexpected<dstd::Error>(scanned.error());
    return {};
}

}  // namespace

dstd::Result<void> for_each_agg_partial(const Snapshot& snapshot,
                                        const FileRef& file,
                                        const AggPartialFn& fn) {
    constexpr std::size_t RECORD_BYTES =
        5 * sizeof(std::uint32_t) + sizeof(std::uint8_t);
    return scan_agg_partials(
        snapshot, file, kind_key(store::layout::agg_kind::PARTIAL),
        RECORD_BYTES, "aggregation partial",
        [&](dstd::StringView tail, schemas::dft::agg::PartialKind kind,
            dstd::Span<const std::uint8_t> bytes) {
            return fn(tail_u32(tail, 0), tail_u32(tail, 4), tail_u32(tail, 8),
                      tail_u32(tail, 12), tail_u32(tail, 16), kind, bytes);
        });
}

dstd::Result<void> for_each_agg_file_partial(const Snapshot& snapshot,
                                             const FileRef& file,
                                             const AggFilePartialFn& fn) {
    constexpr std::size_t RECORD_BYTES =
        2 * sizeof(std::uint32_t) + sizeof(std::uint8_t);
    return scan_agg_partials(
        snapshot, file, kind_key(store::layout::agg_kind::FILE_PARTIAL),
        RECORD_BYTES, "aggregation file partial",
        [&](dstd::StringView tail, schemas::dft::agg::PartialKind kind,
            dstd::Span<const std::uint8_t> bytes) {
            return fn(tail_u32(tail, 0), tail_u32(tail, 4), kind, bytes);
        });
}

dstd::Result<void> for_each_agg_chunk_columns(const Snapshot& snapshot,
                                              const FileRef& file,
                                              const AggChunkColumnsFn& fn) {
    constexpr std::size_t RECORD_BYTES = sizeof(std::uint32_t);
    dstd::Optional<dstd::Error> failed;
    const dstd::String prefix = kind_key(store::layout::agg_kind::COLUMNS);
    dstd::HashMap<std::uint32_t, dstd::String> texts;
    bool texts_read = false;
    auto scanned = scan_payloads(
        snapshot, file, read_ns(Ext::Agg), prefix,
        [&](dstd::StringView key, dstd::StringView body) {
            if (key.size() != prefix.size() + RECORD_BYTES) {
                failed = dstd::Error(dstd::Condition::Parse,
                                     "chunk columns: bad key");
                return false;
            }
            if (!texts_read) {
                auto loaded = agg_file_texts(snapshot, file, texts);
                if (!loaded) {
                    failed = loaded.error();
                    return false;
                }
                texts_read = true;
            }
            auto block = decode_block(body);
            if (!block) {
                failed = block.error();
                return false;
            }
            block->chunk = tail_u32(key, prefix.size());
            fill_texts(texts, *block);
            return fn(block->chunk, *block);
        });
    if (failed) return dstd::Unexpected<dstd::Error>(*failed);
    if (!scanned) return dstd::Unexpected<dstd::Error>(scanned.error());
    return {};
}

dstd::Result<dstd::Optional<schemas::dft::agg::ChunkColumns>> agg_chunk_columns(
    const Snapshot& snapshot, const FileRef& file, std::uint64_t chunk) {
    const dftracer::utils::store::Snapshot* snap =
        IndexAccess::store_snapshot(snapshot);
    if (snap == nullptr)
        return dstd::Optional<schemas::dft::agg::ChunkColumns>{};
    const dstd::String key =
        granule_key(store::layout::agg_kind::COLUMNS, chunk);
    auto found = snap->get(read_ns(Ext::Agg), IndexAccess::scope(file),
                           dstd::ByteView(key));
    if (!found) return dstd::Unexpected<dstd::Error>(found.error());
    if (!*found) return dstd::Optional<schemas::dft::agg::ChunkColumns>{};
    auto block = decode_block(as_text((*found)->bytes()));
    if (!block) return dstd::Unexpected<dstd::Error>(block.error());
    block->chunk = chunk;
    dstd::HashMap<std::uint32_t, dstd::String> texts;
    auto loaded = agg_file_texts(snapshot, file, texts);
    if (!loaded) return dstd::Unexpected<dstd::Error>(loaded.error());
    fill_texts(texts, *block);
    return dstd::Optional<schemas::dft::agg::ChunkColumns>(std::move(*block));
}

dstd::Result<void> agg_file_texts(
    const Snapshot& snapshot, const FileRef& file,
    dstd::HashMap<std::uint32_t, dstd::String>& texts) {
    dstd::Optional<dstd::Error> failed;
    const dstd::String prefix = kind_key(store::layout::agg_kind::DICT);
    auto scanned = scan_payloads(
        snapshot, file, read_ns(Ext::Agg), prefix,
        [&](dstd::StringView key, dstd::StringView text) {
            if (key.size() != prefix.size() + sizeof(std::uint32_t)) {
                failed = dstd::Error(dstd::Condition::Parse,
                                     "aggregation dictionary: malformed entry");
                return false;
            }
            texts.try_emplace(tail_u32(key, prefix.size()), own(text));
            return true;
        });
    if (failed) return dstd::Unexpected<dstd::Error>(*failed);
    if (!scanned) return dstd::Unexpected<dstd::Error>(scanned.error());
    return {};
}

dstd::Result<dstd::Optional<dstd::String>> agg_meta(const Snapshot& snapshot,
                                                    dstd::StringView name) {
    const dftracer::utils::store::Snapshot* snap =
        IndexAccess::store_snapshot(snapshot);
    if (snap == nullptr) return dstd::Optional<dstd::String>{};
    const dstd::String key = agg_meta_key(name);
    auto found = snap->get(read_ns(agg_meta_spec(name)),
                           dftracer::utils::store::ScopeKey::root(),
                           dstd::ByteView(key));
    if (!found) return dstd::Unexpected<dstd::Error>(found.error());
    if (!*found) return dstd::Optional<dstd::String>{};
    return dstd::Optional<dstd::String>(own(as_text((*found)->bytes())));
}

dstd::Optional<std::uint64_t> file_hash(const Snapshot& snapshot,
                                        const FileRef& file) {
    const dftracer::utils::store::Snapshot* snap =
        IndexAccess::store_snapshot(snapshot);
    if (snap == nullptr) return dstd::Optional<std::uint64_t>{};
    const dftracer::utils::store::CopyInfo info =
        snap->copy_info(read_ns(Ext::Members), IndexAccess::scope(file));
    if (info.sources.empty()) return dstd::Optional<std::uint64_t>{};
    return dstd::Optional<std::uint64_t>(info.sources[0].hash);
}

dstd::Optional<store::ExtensionState> extension_state(
    const Snapshot& snapshot, const FileRef& file, store::IndexExtension ext) {
    if (!builtin_ext(ext)) return dstd::Optional<store::ExtensionState>{};
    const dftracer::utils::store::Snapshot* snap =
        IndexAccess::store_snapshot(snapshot);
    if (snap == nullptr) return dstd::Optional<store::ExtensionState>{};
    const dftracer::utils::store::CopyInfo info =
        snap->copy_info(read_ns(ext), IndexAccess::scope(file));
    if (info.state != dftracer::utils::store::ScopeState::Ready &&
        info.state != dftracer::utils::store::ScopeState::Failed)
        return dstd::Optional<store::ExtensionState>{};
    return dstd::Optional<store::ExtensionState>(store::ExtensionState{
        store::layout::ext_version(ext), info.params_hash,
        info.state == dftracer::utils::store::ScopeState::Ready});
}

bool extension_current(const Snapshot& snapshot, const FileRef& file,
                       store::IndexExtension ext) {
    if (!builtin_ext(ext)) return false;
    const dftracer::utils::store::Snapshot* snap =
        IndexAccess::store_snapshot(snapshot);
    if (snap == nullptr) return false;
    return IndexAccess::copy_current(
        snap->copy_info(read_ns(ext), IndexAccess::scope(file)), file,
        ext == Ext::Catalog);
}

dstd::Result<dstd::Vector<dstd::Pair<dstd::String, store::ColumnType>>>
file_column_types(const Snapshot& snapshot, const FileRef& file) {
    dstd::Vector<dstd::Pair<dstd::String, store::ColumnType>> out;
    auto listed = catalog(snapshot, file);
    if (!listed) return dstd::Unexpected<dstd::Error>(listed.error());
    for (auto& [path, stat] : *listed) {
        const store::ColumnType type = store::seen_column_type(stat.seen);
        if (type == store::ColumnType::Unknown) continue;
        out.emplace_back(std::move(path), type);
    }
    return out;
}

void put_file_metadata(FileBuild& build, std::uint64_t checkpoint_size,
                       std::uint64_t total_lines, std::uint64_t total_uc_size,
                       bool truncated, bool has_open_line,
                       std::uint64_t next_member_idx, bool has_mid_line_chunk,
                       bool table_rows_complete) {
    put_value(
        build, Ext::Members, file_key(store::layout::members::METADATA),
        store::internal::encoding::encode_metadata_record(
            checkpoint_size, total_lines, total_uc_size,
            (truncated ? store::internal::encoding::METADATA_FLAG_TRUNCATED
                       : 0) |
                (has_open_line
                     ? store::internal::encoding::METADATA_FLAG_OPEN_LINE
                     : 0) |
                (has_mid_line_chunk
                     ? store::internal::encoding::METADATA_FLAG_MID_LINE_CHUNK
                     : 0) |
                (table_rows_complete ? store::internal::encoding::
                                           METADATA_FLAG_TABLE_ROWS_COMPLETE
                                     : 0),
            next_member_idx));
}

void put_gzip_member(FileBuild& build, const gzip::GzipMemberRecord& member) {
    put_value(build, Ext::Members,
              granule_key(store::layout::members::MEMBER, member.member_idx),
              store::internal::encoding::encode_gzip_member_value(member));
}

void put_restart_window(FileBuild& build, std::uint64_t member_idx,
                        dstd::StringView window) {
    put_value(build, Ext::Members,
              granule_key(store::layout::members::RESTART, member_idx), window);
}

void PutLog::put(store::IndexExtension ext, dstd::StringView key,
                 dstd::StringView value) {
    // Small blocks double up to BLOCK_BYTES, so a small log stays small.
    constexpr std::size_t FIRST_BLOCK_BYTES = std::size_t{4} << 10;
    constexpr std::size_t BLOCK_BYTES = std::size_t{256} << 10;
    const std::size_t size = key.size() + value.size();
    const bool opened = open_ < blocks_.size();
    std::size_t at = open_;
    auto open_block = [&](std::size_t bytes) {
        dstd::String& made = blocks_.emplace_back();
        made.reserve(bytes);
        held_ += made.capacity();
    };
    if (size >= BLOCK_BYTES) {
        at = blocks_.size();
        open_block(size);
    } else if (!opened || blocks_[at].capacity() - blocks_[at].size() < size) {
        std::size_t made =
            opened ? std::min(2 * blocks_[at].capacity(), BLOCK_BYTES)
                   : FIRST_BLOCK_BYTES;
        while (made < size) made *= 2;
        at = open_ = blocks_.size();
        open_block(made);
    }
    dstd::String& block = blocks_[at];
    constexpr std::size_t FIRST_ENTRIES = 16;
    if (entries_.size() == entries_.capacity()) {
        const std::size_t before = entries_.capacity();
        entries_.reserve(std::max(FIRST_ENTRIES, 2 * before));
        held_ += (entries_.capacity() - before) * sizeof(Entry);
    }
    entries_.push_back({ext, static_cast<std::uint32_t>(key.size()),
                        static_cast<std::uint32_t>(value.size()),
                        static_cast<std::uint32_t>(at), block.size()});
    block.append(key);
    block.append(value);
}

void PutLog::replay(FileBuild& build) {
    dstd::Vector<std::size_t> last(blocks_.size(), 0);
    for (std::size_t n = 0; n < entries_.size(); ++n)
        last[entries_[n].block] = n;
    for (std::size_t n = 0; n < entries_.size(); ++n) {
        const Entry& e = entries_[n];
        const char* at = blocks_[e.block].data() + e.at;
        const dstd::StringView key(at, e.key_size);
        const dstd::StringView value(at + e.key_size, e.value_size);
        if (builtin(build, e.ext)) put_value(build, e.ext, key, value);
        if (last[e.block] != n) continue;
        held_ -= blocks_[e.block].capacity();
        dstd::String().swap(blocks_[e.block]);
    }
    dstd::Vector<std::size_t>().swap(last);
    entries_.clear();
    open_ = std::numeric_limits<std::size_t>::max();
}

namespace {

void put_value(PutLog& log, Ext ext, dstd::StringView key,
               dstd::StringView body) {
    log.put(ext, key, body);
}

template <class Sink>
void put_chunk_statistics_to(Sink& sink, std::uint64_t checkpoint_idx,
                             const schemas::dft::ChunkStatistics& stats) {
    put_value(
        sink, Ext::Stats,
        granule_key(store::layout::stats_kind::CHUNK_STATS, checkpoint_idx),
        store::internal::encoding::encode_chunk_statistics_value(stats));
}

template <class Sink>
void put_chunk_metadata_to(Sink& sink, std::uint64_t checkpoint_idx,
                           const store::ChunkMetadata& metadata) {
    put_value(sink, Ext::Metadata,
              granule_key(store::layout::metadata_kind::CHUNK, checkpoint_idx),
              store::layout::encode_chunk_metadata(metadata));
}

template <class Sink>
void put_posting_granule_to(Sink& sink, dstd::StringView path,
                            std::uint64_t value_hash, std::uint64_t granule) {
    dstd::String key = path_prefix(store::layout::path_kind::IN_GRANULE, path);
    dstd::append_u64_be(key, value_hash);
    dstd::append_u32_be(key, static_cast<std::uint32_t>(granule));
    put_value(sink, Ext::Postings, key, {});
}

}  // namespace

void put_chunk_statistics(FileBuild& build, std::uint64_t checkpoint_idx,
                          const schemas::dft::ChunkStatistics& stats) {
    put_chunk_statistics_to(build, checkpoint_idx, stats);
}

void put_chunk_statistics(PutLog& log, std::uint64_t checkpoint_idx,
                          const schemas::dft::ChunkStatistics& stats) {
    put_chunk_statistics_to(log, checkpoint_idx, stats);
}

void put_chunk_metadata(FileBuild& build, std::uint64_t checkpoint_idx,
                        const store::ChunkMetadata& metadata) {
    put_chunk_metadata_to(build, checkpoint_idx, metadata);
}

void put_chunk_metadata(PutLog& log, std::uint64_t checkpoint_idx,
                        const store::ChunkMetadata& metadata) {
    put_chunk_metadata_to(log, checkpoint_idx, metadata);
}

void put_file_scalar_stats(FileBuild& build,
                           const schemas::dft::ChunkStatistics& stats,
                           std::uint64_t chunk_count) {
    put_value(
        build, Ext::Stats,
        file_key(store::layout::stats_kind::FILE_SCALAR_STATS),
        store::internal::encode_file_scalar_stats_value(stats, chunk_count));
}

void put_file_pid_tid_counts(FileBuild& build,
                             const dstd::StringViewMap<std::uint64_t>& counts) {
    put_value(build, Ext::Stats,
              file_key(store::layout::stats_kind::FILE_PID_TID_COUNTS),
              store::internal::encoding::encode_count_map_value(counts));
}

void put_profile(FileBuild& build, dstd::StringView profile_id) {
    put_value(build, Ext::Profile, file_key(store::layout::profile_kind::ID),
              profile_id);
}

void put_evidence_schema(FileBuild& build, const RecordSchema& schema) {
    build.finish(Ext::Profile, schema.params_hash());
}

void put_catalog_path(FileBuild& build, dstd::StringView path,
                      const store::PathStat& stat) {
    put_value(build, Ext::Catalog,
              file_key(store::layout::catalog_kind::PATH, path),
              store::layout::encode_path_stat(stat));
}

void put_rowset(FileBuild& build, dstd::StringView name,
                dstd::StringView frame) {
    put_value(build, Ext::Rowset,
              path_prefix(store::layout::rowset_kind::FRAME, name), frame);
}

void put_format_record(FileBuild& build, const store::FormatRecord& record) {
    put_value(build, Ext::Format, file_key(store::layout::format_kind::RECORD),
              store::layout::encode_format_record(record));
}

void put_path(FileBuild& build, store::IndexExtension ext,
              dstd::StringView path) {
    if (!builtin(build, ext)) return;
    // The postings of a path are keys without values, so the path's marker
    // carries the version of the hash they are keyed by.
    const char version = static_cast<char>(dstd::hash::VALUE_HASH_VERSION);
    const dstd::StringView body = ext == Ext::Postings
                                      ? dstd::StringView(&version, 1)
                                      : dstd::StringView();
    put_value(build, ext, file_key(store::layout::path_kind::PATHS, path),
              body);
}

void put_path_granule(FileBuild& build, store::IndexExtension ext,
                      dstd::StringView path, std::uint64_t granule,
                      dstd::StringView payload) {
    if (!builtin(build, ext)) return;
    put_value(build, ext, path_granule_key(path, granule), payload);
}

void put_path_granule(PutLog& log, store::IndexExtension ext,
                      dstd::StringView path, std::uint64_t granule,
                      dstd::StringView payload) {
    log.put(ext, path_granule_key(path, granule), payload);
}

void erase_path(FileBuild& build, store::IndexExtension ext,
                dstd::StringView path) {
    if (!builtin(build, ext)) return;
    const dftracer::utils::store::NamespaceSpec& spec = ext_spec(ext);
    // A key is NUL free, so one NUL past it bounds exactly that key.
    const auto erase_key = [&](dstd::String key) {
        dstd::String end = key;
        end.push_back('\0');
        IndexAccess::erase(build, spec, dstd::ByteView(key),
                           dstd::ByteView(end));
    };
    erase_key(file_key(store::layout::path_kind::PATHS, path));
    erase_key(file_key(store::layout::path_kind::FILE, path));
    const dstd::String data = path_prefix(store::layout::path_kind::DATA, path);
    const dstd::String end = store::layout::prefix_end(data);
    IndexAccess::erase(build, spec, dstd::ByteView(data), dstd::ByteView(end));
}

void put_path_file(FileBuild& build, store::IndexExtension ext,
                   dstd::StringView path, dstd::StringView payload) {
    if (!builtin(build, ext)) return;
    put_value(build, ext, file_key(store::layout::path_kind::FILE, path),
              payload);
}

void put_posting(FileBuild& build, dstd::StringView path,
                 std::uint64_t value_hash) {
    dstd::String key = path_prefix(store::layout::path_kind::IN_FILE, path);
    dstd::append_u64_be(key, value_hash);
    put_bare(build, Ext::Postings, key);
}

void put_posting_granule(FileBuild& build, dstd::StringView path,
                         std::uint64_t value_hash, std::uint64_t granule) {
    put_posting_granule_to(build, path, value_hash, granule);
}

void put_posting_granule(PutLog& log, dstd::StringView path,
                         std::uint64_t value_hash, std::uint64_t granule) {
    put_posting_granule_to(log, path, value_hash, granule);
}

void put_agg_partial(FileBuild& build, std::uint64_t chunk,
                     std::uint32_t cat_id, std::uint32_t name_id,
                     std::uint32_t host_id, std::uint32_t extra_id,
                     std::uint8_t kind, dstd::StringView payload) {
    put_value(build, Ext::Agg,
              agg_partial_key(chunk, cat_id, name_id, host_id, extra_id, kind),
              payload);
}

void put_agg_partial_value(FileBuild& build, std::uint64_t chunk,
                           std::uint32_t cat_id, std::uint32_t name_id,
                           std::uint32_t host_id, std::uint32_t extra_id,
                           std::uint8_t kind, dstd::StringView value) {
    const dstd::String key =
        agg_partial_key(chunk, cat_id, name_id, host_id, extra_id, kind);
    IndexAccess::put(build, Ext::Agg, dstd::ByteView(key),
                     dstd::ByteView(value.data(), value.size()));
}

void put_agg_file_partial(FileBuild& build, std::uint64_t chunk,
                          std::uint32_t file_id, std::uint8_t kind,
                          dstd::StringView payload) {
    put_value(build, Ext::Agg, agg_file_partial_key(chunk, file_id, kind),
              payload);
}

void put_agg_file_partial_value(FileBuild& build, std::uint64_t chunk,
                                std::uint32_t file_id, std::uint8_t kind,
                                dstd::StringView value) {
    const dstd::String key = agg_file_partial_key(chunk, file_id, kind);
    IndexAccess::put(build, Ext::Agg, dstd::ByteView(key),
                     dstd::ByteView(value.data(), value.size()));
}

void put_agg_chunk_columns_value(FileBuild& build, std::uint64_t chunk,
                                 dstd::StringView value) {
    const dstd::String key =
        granule_key(store::layout::agg_kind::COLUMNS, chunk);
    IndexAccess::put(build, Ext::Agg, dstd::ByteView(key),
                     dstd::ByteView(value.data(), value.size()));
}

void put_agg_chunk_columns(FileBuild& build, std::uint64_t chunk,
                           dstd::StringView payload) {
    put_value(build, Ext::Agg,
              granule_key(store::layout::agg_kind::COLUMNS, chunk), payload);
}

void put_agg_dictionary_entry(FileBuild& build, std::uint32_t id,
                              dstd::StringView text) {
    dstd::String key = file_key(store::layout::agg_kind::DICT);
    dstd::append_u32_be(key, id);
    put_value(build, Ext::Agg, key, text);
}

namespace {

template <class Granules, class File>
void write_plugin(FileBuild& build, dstd::StringView name,
                  std::uint32_t version, std::uint64_t params_hash,
                  const Granules& granules, const File& file) {
    const dftracer::utils::store::NamespaceSpec spec =
        plugin_spec(name, version);
    const dstd::String listed = file_key(store::layout::path_kind::PATHS, name);
    IndexAccess::put(build, spec, dstd::ByteView(listed), dstd::ByteView());
    for (const auto& [granule, payload] : granules) {
        const dstd::String key = path_granule_key(name, granule);
        IndexAccess::put(build, spec, dstd::ByteView(key),
                         dstd::ByteView(payload.data(), payload.size()));
    }
    if (file) {
        const dstd::String key = file_key(store::layout::path_kind::FILE, name);
        IndexAccess::put(build, spec, dstd::ByteView(key),
                         dstd::ByteView(file->data(), file->size()));
    }
    IndexAccess::finish(build, spec, params_hash);
}

}  // namespace

void put_plugin(FileBuild& build, dstd::StringView name, std::uint32_t version,
                std::uint64_t params_hash, const GranuleList& granules,
                const dstd::Optional<dstd::String>& file) {
    write_plugin(build, name, version, params_hash, granules, file);
}

void put_plugin_views(FileBuild& build, dstd::StringView name,
                      std::uint32_t version, std::uint64_t params_hash,
                      const GranuleViews& granules,
                      const dstd::Optional<dstd::StringView>& file) {
    write_plugin(build, name, version, params_hash, granules, file);
}

void fail_plugin(FileBuild& build, dstd::StringView name, std::uint32_t version,
                 std::uint64_t params_hash) {
    IndexAccess::fail(build, plugin_spec(name, version), params_hash);
}

void clear_unwritten(FileBuild& build,
                     dstd::Span<const store::IndexExtension> keep) {
    dstd::Vector<dftracer::utils::store::NamespaceSpec> specs;
    for (const store::IndexExtension ext : keep)
        if (builtin_ext(ext)) specs.push_back(ext_spec(ext));
    IndexAccess::drop_unwritten(
        build, dstd::Span<const dftracer::utils::store::NamespaceSpec>(
                   specs.data(), specs.size()));
}

void clear_chunk_copies(FileBuild& build) {
    constexpr store::IndexExtension PER_FILE[] = {
        store::IndexExtension::Catalog, store::IndexExtension::Profile,
        store::IndexExtension::Rowset};
    clear_unwritten(build, PER_FILE);
}

dstd::Result<FileBuild> rebuild(const Index& index, dstd::StringView path) {
    auto snapshot = index.snapshot();
    if (!snapshot) return dstd::Unexpected<dstd::Error>(snapshot.error());
    const auto file = snapshot->file(path);
    if (!file)
        return dstd::Unexpected<dstd::Error>(dstd::Error(
            dstd::Condition::NotFound, "index: the file is not indexed"));
    return index.build(path, file->stat());
}

void fail_extension(FileBuild& build, store::IndexExtension ext,
                    std::uint64_t params_hash) {
    if (!builtin(build, ext)) return;
    IndexAccess::fail(build, ext_spec(ext), params_hash);
}

coro::CoroTask<dstd::Result<void>> put_agg_meta(const Index& index,
                                                dstd::StringView name,
                                                dstd::StringView payload) {
    auto opened = IndexAccess::open_store(index);
    if (!opened) co_return dstd::Unexpected<dstd::Error>(opened.error());
    dftracer::utils::store::Store store = std::move(*opened);
    auto registered = store.ns(agg_meta_spec(name));
    if (!registered)
        co_return dstd::Unexpected<dstd::Error>(registered.error());
    const dftracer::utils::store::Namespace ns = *registered;
    const dftracer::utils::store::ScopeKey scope =
        dftracer::utils::store::ScopeKey::root();
    const dstd::String key = agg_meta_key(name);
    // Its own build, so two writes of one record never share a copy.
    const std::uint64_t build = dftracer::utils::store::Store::new_build();
    auto settled = dstd::defer([&store, build] { store.abandon(build); });
    dftracer::utils::store::Batch batch =
        store.building_batch(ns, scope, build);
    batch.put(dstd::ByteView(key),
              dstd::ByteView(payload.data(), payload.size()));
    auto written = co_await store.commit(std::move(batch));
    if (!written) co_return dstd::Unexpected<dstd::Error>(written.error());
    const dftracer::utils::store::OwnedPublish target{
        dftracer::utils::store::Publish{&ns, &scope, 0, nullptr}, build};
    auto published = co_await store.publish_owned(
        dstd::Span<const dftracer::utils::store::OwnedPublish>(&target, 1));
    if (!published) co_return dstd::Unexpected<dstd::Error>(published.error());
    co_return dstd::Result<void>{};
}

namespace {

struct StoreNamespace {
    dftracer::utils::store::Store store;
    dftracer::utils::store::Namespace ns;
};

/// The namespace of `make_spec()` in the store of `index`, or nothing when the
/// store does not exist on disk. The spec is made only for a store that exists.
template <class MakeSpec>
dstd::Result<dstd::Optional<StoreNamespace>> find_namespace(
    const Index& index, MakeSpec make_spec) {
    auto found = IndexAccess::find_store(index);
    if (!found) return dstd::Unexpected<dstd::Error>(found.error());
    if (!*found) return dstd::Optional<StoreNamespace>{};
    auto registered = (*found)->ns(make_spec());
    if (!registered) return dstd::Unexpected<dstd::Error>(registered.error());
    return dstd::Optional<StoreNamespace>(
        StoreNamespace{std::move(**found), std::move(*registered)});
}

}  // namespace

coro::CoroTask<dstd::Result<void>> delete_agg_meta(const Index& index,
                                                   dstd::StringView name) {
    auto target = find_namespace(index, [&] { return agg_meta_spec(name); });
    if (!target) co_return dstd::Unexpected<dstd::Error>(target.error());
    if (!*target) co_return dstd::Result<void>{};
    const PickDrops pick =
        [](void* context, dftracer::utils::store::Store&,
           const dftracer::utils::store::Snapshot& fenced,
           FencedDrops& drops) -> dstd::Expected<void, dstd::Error> {
        const dftracer::utils::store::Namespace& meta =
            *static_cast<const dftracer::utils::store::Namespace*>(context);
        const dftracer::utils::store::ScopeKey scope =
            dftracer::utils::store::ScopeKey::root();
        if (fenced.copy_info(meta, scope).state !=
            dftracer::utils::store::ScopeState::Absent)
            drops.add(meta, scope);
        return {};
    };
    auto dropping = drop_in_fence((*target)->store, pick, &(*target)->ns);
    co_return co_await dropping;
}

namespace {

/// The namespace and files of a drop of file scopes. With `plugin` set the
/// namespace is the newest version of that plugin, read inside the fence.
struct FileScopeDrops {
    dstd::Optional<dftracer::utils::store::Namespace> ns;
    dstd::StringView plugin;
    dstd::Span<const dstd::StringView> paths;
};

dstd::Expected<void, dstd::Error> pick_file_scopes(
    void* context, dftracer::utils::store::Store& store,
    const dftracer::utils::store::Snapshot& fenced, FencedDrops& drops) {
    FileScopeDrops& want = *static_cast<FileScopeDrops*>(context);
    if (!want.plugin.empty()) {
        auto versions = plugin_versions(fenced);
        if (!versions) return dstd::Unexpected<dstd::Error>(versions.error());
        const auto known = versions->find(dstd::String(want.plugin));
        if (known == versions->end()) return {};
        auto registered = store.ns(plugin_spec(want.plugin, known->second));
        if (!registered)
            return dstd::Unexpected<dstd::Error>(registered.error());
        want.ns = *registered;
    }
    for (const dstd::StringView path : want.paths) {
        dftracer::utils::store::ScopeKey scope =
            dftracer::utils::store::ScopeKey::file(path);
        if (fenced.copy_info(*want.ns, scope).state ==
            dftracer::utils::store::ScopeState::Absent)
            continue;
        drops.add(*want.ns, std::move(scope));
    }
    return {};
}

}  // namespace

coro::CoroTask<dstd::Result<void>> remove_extension(
    const Index& index, store::IndexExtension ext,
    dstd::Span<const dstd::StringView> paths) {
    if (!builtin_ext(ext))
        co_return invalid_result("index: not a built-in extension");
    auto target = find_namespace(index, [&] { return ext_spec(ext); });
    if (!target) co_return dstd::Unexpected<dstd::Error>(target.error());
    if (!*target) co_return dstd::Result<void>{};
    FileScopeDrops want;
    want.ns = (*target)->ns;
    want.paths = paths;
    auto dropping = drop_in_fence((*target)->store, &pick_file_scopes, &want);
    co_return co_await dropping;
}

coro::CoroTask<dstd::Result<void>> remove_plugin(
    const Index& index, dstd::StringView name,
    dstd::Span<const dstd::StringView> paths) {
    auto found = IndexAccess::find_store(index);
    if (!found) co_return dstd::Unexpected<dstd::Error>(found.error());
    if (!*found) co_return dstd::Result<void>{};
    if (name.empty()) co_return invalid_result("index: the plugin is empty");
    FileScopeDrops want;
    want.plugin = name;
    want.paths = paths;
    auto dropping = drop_in_fence(**found, &pick_file_scopes, &want);
    co_return co_await dropping;
}

}  // namespace dftracer::utils::trace::index
