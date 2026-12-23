// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/input_stat.h>
#include <dftracer/utils/dstd/ascii.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/dir.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/hash/xxh3.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/query.h>
#include <dftracer/utils/duql/subsumption.h>
#include <dftracer/utils/json/json_escape.h>
#include <dftracer/utils/trace/index/cache/mv_store.h>
#include <dftracer/utils/trace/index/cache/rollup_store.h>
#include <dftracer/utils/trace/index/index.h>
#include <dftracer/utils/trace/index/record_schema.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/views/view_plan.h>
#include <simdjson.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <string>
#include <vector>

namespace dftracer::utils::trace::index::cache {

namespace {

constexpr const char* MANIFEST_NAME = "manifest";
constexpr const char* LAST_USED_NAME = "last_used";
constexpr int MANIFEST_VERSION = 0;
constexpr std::size_t SLUG_MAX = 80;

struct BaseId {
    dstd::String path;
    std::uint64_t size = 0;
    std::int64_t mtime = 0;
};

dstd::Optional<BaseId> stat_base(dstd::PathView path) {
    dftracer::utils::common::InputFileStat st;
    if (!dftracer::utils::common::stat_input(path, st)) return dstd::nullopt;
    return BaseId{dstd::String(path.str()), st.size, st.mtime};
}

// Base-file identities of the plan, sorted by path so the identity hash and
// the freshness comparison are order-independent.
dstd::Vector<BaseId> plan_bases(const trace::views::detail::ViewPlan& plan) {
    dstd::Vector<BaseId> out;
    for (const auto& f : plan.files)
        if (auto b = stat_base(f.file_path)) out.push_back(*b);
    std::sort(out.begin(), out.end(),
              [](const BaseId& a, const BaseId& b) { return a.path < b.path; });
    return out;
}

bool allowed(char c) { return dstd::is_ascii_alnum(c) || c == '_' || c == '-'; }

void replace_all(dstd::String& s, dstd::StringView from, dstd::StringView to) {
    std::size_t pos = 0;
    while ((pos = s.find(from, pos)) != dstd::String::npos) {
        s.replace(pos, from.size(), to);
        pos += to.size();
    }
}

// Render a predicate's canonical form to a filesystem-safe, readable token.
// Lossy by design (truncated, operators reduced to words); the identity suffix
// and manifest carry the exact query.
dstd::String sanitize_predicate(dstd::StringView canonical) {
    dstd::String s(canonical);
    static constexpr dstd::StringView WORDS[][2] = {
        {" not in ", "-nin-"},
        {" not like ", "-notlike-"},
        {" not ilike ", "-notilike-"},
        {" ilike ", "-ilike-"},
        {" like ", "-like-"},
        {" >= ", "-ge-"},
        {" <= ", "-le-"},
        {" == ", "-eq-"},
        {" != ", "-ne-"},
        {" > ", "-gt-"},
        {" < ", "-lt-"},
        {" in ", "-in-"},
        {" and ", "__"},
        {" or ", "--or--"},
        {"not (", "not-"}};
    for (const auto& word : WORDS) replace_all(s, word[0], word[1]);

    dstd::String out;
    out.reserve(s.size());
    for (char c : s) {
        if (allowed(c)) {
            out.push_back(c);
        } else if (!out.empty() && out.back() != '-') {
            out.push_back('-');  // one dash per run of disallowed chars
        }
    }
    while (!out.empty() && out.back() == '-') out.pop_back();
    std::size_t start = 0;
    while (start < out.size() && out[start] == '-') ++start;
    out = out.substr(start);
    if (out.size() > SLUG_MAX) out.resize(SLUG_MAX);
    return out.empty() ? "all" : out;
}

dstd::String window_tag(const trace::views::detail::ViewPlan& plan) {
    if (!plan.time_range) return {};
    return "__ts-" + dstd::to_string(plan.time_range->first) + "-" +
           dstd::to_string(plan.time_range->second);
}

dstd::String phase_tag(const trace::views::detail::ViewPlan& plan) {
    switch (plan.phase) {
        case trace::views::Phase::Events:
            return "__ph-E";
        case trace::views::Phase::Counters:
            return "__ph-C";
        case trace::views::Phase::Aggregated:
            return "__ph-A";
        case trace::views::Phase::Metadata:
            return "__ph-M";
        case trace::views::Phase::Any:
            return {};
    }
    return {};
}

// Stable identity of an MV: base files (path+size+mtime), predicate, phase, and
// window. Two materializations collide only if genuinely identical.
std::uint64_t identity_hash(const trace::views::detail::ViewPlan& plan) {
    dstd::String k;
    for (const auto& b : plan_bases(plan)) {
        k += b.path;
        k.push_back('|');
        k += dstd::to_string(b.size);
        k.push_back('|');
        k += dstd::to_string(b.mtime);
        k.push_back('\n');
    }
    k += "s=";
    k += dstd::to_string(plan.record_schema ? plan.record_schema->params_hash()
                                            : 0);
    k += "q=";
    k += plan.query ? plan.query->source() : "";
    k += phase_tag(plan);
    k += window_tag(plan);
    return dftracer::utils::dstd::hash::xxh3_64(k);
}

dstd::String hex8(std::uint64_t h) {
    return dstd::fmt<"{:08x}">(static_cast<std::uint32_t>(h & 0xFFFFFFFFu));
}

dstd::Path manifest_path(dstd::PathView dir) { return dir / MANIFEST_NAME; }

// A listed entry is of `want` kind, following a symlink to find it out.
bool entry_is(const dstd::Dir& dir, const dstd::DirEntry& entry,
              dstd::fs::FileKind want) {
    if (entry.kind == want) return true;
    if (entry.kind != dstd::fs::FileKind::Symlink &&
        entry.kind != dstd::fs::FileKind::Unknown) {
        return false;
    }
    const auto found = dir.stat(entry.name);
    return found && found->kind == want;
}

// The entries of `dir` that are of `want` kind, as full paths. A directory that
// cannot be listed has none.
dstd::Vector<dstd::Path> list_kind(dstd::PathView dir,
                                   dstd::fs::FileKind want) {
    dstd::Vector<dstd::Path> out;
    const auto opened = dstd::Dir::open(dir);
    if (!opened) return out;
    auto listing = opened->entries();
    if (!listing) return out;
    for (const dstd::DirEntry& entry : *listing) {
        if (entry_is(*opened, entry, want)) {
            out.push_back(dir / entry.name);
        }
    }
    return out;
}

struct Manifest {
    /// Params hash of the record schema the view was filtered under; views
    /// written before it was recorded have none and never match.
    dstd::Optional<std::uint64_t> schema;
    std::uint64_t bytes = 0;
    dstd::String query;
    int phase = static_cast<int>(trace::views::Phase::Any);
    bool has_window = false;
    double win_begin = 0.0;
    double win_end = 0.0;
    dstd::Vector<BaseId> bases;
};

dstd::Optional<std::uint64_t> parse_hex(dstd::StringView text) {
    if (text.empty() || text.size() > 16) return dstd::nullopt;
    std::uint64_t out = 0;
    for (const char c : text) {
        unsigned digit = 0;
        if (dstd::is_ascii_digit(c))
            digit = static_cast<unsigned>(c - '0');
        else if (dstd::is_ascii_xdigit(c))
            digit = static_cast<unsigned>(dstd::to_ascii_lower(c) - 'a') + 10;
        else
            return dstd::nullopt;
        out = (out << 4) | digit;
    }
    return out;
}

dstd::Optional<Manifest> read_manifest(dstd::PathView dir) {
    const dstd::Path path = manifest_path(dir);
    const auto found = dstd::fs::exists(path);
    if (!found.has_value() || !*found) return dstd::nullopt;
    simdjson::dom::parser parser;
    simdjson::dom::element root;
    if (parser.load(path.c_str()).get(root) != simdjson::SUCCESS)
        return dstd::nullopt;
    std::int64_t version = 0;
    if (root["version"].get(version) != simdjson::SUCCESS ||
        version != MANIFEST_VERSION)
        return dstd::nullopt;
    Manifest m;
    dstd::StringView schema;
    if (root["schema"].get(schema) == simdjson::SUCCESS) {
        const auto hash = parse_hex(schema);
        if (!hash) return dstd::nullopt;
        m.schema = *hash;
    }
    std::uint64_t bytes = 0;
    if (root["bytes"].get(bytes) == simdjson::SUCCESS) m.bytes = bytes;
    dstd::StringView query;
    std::int64_t phase = 0;
    simdjson::dom::element w;
    if (root["query"].get(query) != simdjson::SUCCESS ||
        root["phase"].get(phase) != simdjson::SUCCESS ||
        root["window"].get(w) != simdjson::SUCCESS)
        return dstd::nullopt;
    m.query = dstd::String(query);
    m.phase = static_cast<int>(phase);
    if (!w.is_null()) {
        m.has_window = true;
        if (w["begin"].get(m.win_begin) != simdjson::SUCCESS ||
            w["end"].get(m.win_end) != simdjson::SUCCESS)
            return dstd::nullopt;
    }
    simdjson::dom::array bases;
    if (root["bases"].get(bases) != simdjson::SUCCESS) return dstd::nullopt;
    for (simdjson::dom::element b : bases) {
        dstd::StringView base_path;
        std::int64_t size = 0;
        if (b["path"].get(base_path) != simdjson::SUCCESS ||
            b["size"].get(size) != simdjson::SUCCESS)
            return dstd::nullopt;
        BaseId id;
        id.path = dstd::String(base_path);
        id.size = static_cast<std::uint64_t>(size);
        if (b["mtime"].get(id.mtime) != simdjson::SUCCESS) return dstd::nullopt;
        m.bases.push_back(std::move(id));
    }
    std::sort(m.bases.begin(), m.bases.end(),
              [](const BaseId& a, const BaseId& c) { return a.path < c.path; });
    return m;
}

std::uint64_t dir_size(dstd::PathView dir) {
    std::uint64_t sum = 0;
    // A tree that cannot be walked sums what was visited.
    dstd::fs::walk(dir, [&](dstd::PathView path, dstd::fs::FileKind kind) {
        if (kind == dstd::fs::FileKind::File ||
            kind == dstd::fs::FileKind::Symlink) {
            const auto found = dstd::fs::stat(path);
            if (found && found->kind == dstd::fs::FileKind::File) {
                sum += found->size;
            }
        }
        return dstd::fs::WalkAction::Continue;
    }).discard();
    return sum;
}

// When a view was last used: its last_used file, else its manifest. Only the
// order of two values matters.
std::int64_t last_used(dstd::PathView dir) {
    for (const char* name : {LAST_USED_NAME, MANIFEST_NAME}) {
        const dstd::Path file = dir / name;
        const auto t = dstd::fs::mtime_ns(file);
        if (t) return static_cast<std::int64_t>(*t);
    }
    return 0;
}

void touch_last_used(dstd::PathView dir) {
    const dstd::Path path = dir / LAST_USED_NAME;
    auto file = dstd::File::open(path, {.access = dstd::Access::Write,
                                        .creation = dstd::Creation::IfNeeded,
                                        .mode = 0666});
    if (!file) return;
    file->close().discard();
    dstd::fs::set_mtime_ns(path, dstd::system_now_ns()).discard();
}

// Removes the view `dir`. Each index store inside it goes through the retire
// path of the store: the view's own and the store of each rank's part
// subdir, so a writer of one fails and does not write into the directory that
// the removal deletes. The directory goes only when every retire held, by a
// rename under the lifecycle locks of those stores.
dstd::Expected<void, dstd::Error> remove_view(dstd::PathView dir) {
    release_root(dir);
    dstd::Vector<dstd::Path> roots;
    roots.push_back(normalize_index_root(dir));
    for (const dstd::Path& sub : list_kind(trace::index::view_parts_dir(dir),
                                           dstd::fs::FileKind::Directory)) {
        dstd::Path root =
            normalize_index_root(trace::internal::determine_index_path(sub));
        // A part subdir whose index is outside the view keeps it.
        const dstd::StringView named = root.str();
        const dstd::StringView inside = dir.str();
        if (!named.starts_with(inside) || named.size() <= inside.size() ||
            named[inside.size()] != '/') {
            continue;
        }
        bool known = false;
        for (const dstd::Path& seen : roots) known = known || seen == root;
        if (!known) roots.push_back(std::move(root));
    }
    // The removal takes the lifecycle lock of each store, so it names the
    // store directory of each index root.
    dstd::Vector<dstd::Path> stores;
    stores.reserve(roots.size());
    for (const dstd::Path& root : roots) {
        release_root(root);
        stores.push_back(trace::index::store_dir(root));
    }
    dstd::Vector<dstd::PathView> views;
    views.reserve(stores.size());
    for (const dstd::Path& store : stores) views.push_back(store.view());
    return remove_store_tree(
        dir, dstd::Span<const dstd::PathView>(views.data(), views.size()));
}

// Removes the least recently used views under `root` until they hold at most
// cache_max_bytes(); `keep` goes only when it alone is over the budget. Another
// view whose lock is held (it is being built) stays.
void evict_views(dstd::PathView root, dstd::PathView keep) {
    struct Entry {
        dstd::Path dir;
        std::uint64_t bytes;
        std::int64_t last_used;
    };
    dstd::Vector<Entry> entries;
    std::uint64_t total = 0;
    for (const dstd::Path& dir :
         list_kind(root, dstd::fs::FileKind::Directory)) {
        auto m = read_manifest(dir);
        if (!m) continue;
        const std::uint64_t bytes = m->bytes ? m->bytes : dir_size(dir);
        entries.push_back({dir, bytes, last_used(dir)});
        total += bytes;
    }
    const std::uint64_t budget = cache_max_bytes();
    if (total <= budget) return;
    std::sort(entries.begin(), entries.end(),
              [](const Entry& a, const Entry& b) {
                  return a.last_used < b.last_used;
              });
    auto drop = [&](const Entry& e) {
        // The caller wrote `keep` and may hold its lock.
        dstd::File lock;
        const bool is_kept = e.dir.str() == keep.str();
        if (!is_kept) lock = lock_view_dir(e.dir);
        if (!lock.is_open() && !is_kept) return;
        const auto removed = remove_view(e.dir);
        unlock_view_dir(lock);
        if (removed) total -= e.bytes;
    };
    for (const auto& e : entries) {
        if (total <= budget) break;
        if (e.dir.str() != keep.str()) drop(e);
    }
    if (total > budget)
        for (const auto& e : entries)
            if (e.dir.str() == keep.str()) drop(e);
}

// Trace files inside an MV directory (its own index is a subdir, skipped).
dstd::Vector<dstd::Path> view_trace_files(dstd::PathView dir) {
    dstd::Vector<dstd::Path> out;
    for (const dstd::Path& path : list_kind(dir, dstd::fs::FileKind::File)) {
        const dstd::StringView name = path.view().filename();
        if (name.ends_with(".pfw") || name.ends_with(".pfw.gz"))
            out.push_back(path);
    }
    std::sort(out.begin(), out.end());
    return out;
}

trace::views::ViewFile view_file(dstd::Path file, dstd::Path index) {
    trace::views::ViewFile out;
    out.file_path = std::move(file);
    out.index_path = std::move(index);
    return out;
}

// All part files of an MV as ViewFiles, each paired with the index its writer
// used. Parts directly under parts/ use the view root. A distributed
// materialize puts each rank's parts in a subdir of parts/, which resolves to
// the same view root inside the index root and to its own root elsewhere.
dstd::Vector<trace::views::ViewFile> gather_view_files(dstd::PathView dir) {
    dstd::Vector<trace::views::ViewFile> out;
    const dstd::Path view_idx = trace::internal::determine_index_path(dir);
    const dstd::Path parts = trace::index::view_parts_dir(dir);
    for (const auto& t : view_trace_files(parts))
        out.push_back(view_file(t, view_idx));
    for (const dstd::Path& sub :
         list_kind(parts, dstd::fs::FileKind::Directory)) {
        const dstd::Path sidx = trace::internal::determine_index_path(sub);
        for (const auto& t : view_trace_files(sub))
            out.push_back(view_file(t, sidx));
    }
    return out;
}

std::uint64_t total_size(dstd::Span<const trace::views::ViewFile> files) {
    std::uint64_t sum = 0;
    for (const auto& f : files) {
        dftracer::utils::common::InputFileStat st;
        if (dftracer::utils::common::stat_input(f.file_path, st))
            sum += st.size;
    }
    return sum;
}

// A stored MV can answer `plan` only if its base set is byte-identical and
// unchanged, its phase covers the query's, its window covers the query's, and
// its predicate subsumes the query's.
bool manifest_matches(const Manifest& m,
                      const trace::views::detail::ViewPlan& plan,
                      dstd::Span<const BaseId> q_bases) {
    if (!m.schema || *m.schema != plan.record_schema->params_hash())
        return false;
    if (m.bases.size() != q_bases.size()) return false;
    for (std::size_t i = 0; i < m.bases.size(); ++i)
        if (m.bases[i].path != q_bases[i].path ||
            m.bases[i].size != q_bases[i].size ||
            m.bases[i].mtime != q_bases[i].mtime)
            return false;

    if (m.phase != static_cast<int>(trace::views::Phase::Any) &&
        m.phase != static_cast<int>(plan.phase))
        return false;

    if (m.has_window) {
        if (!plan.time_range) return false;
        if (m.win_begin > plan.time_range->first ||
            m.win_end < plan.time_range->second)
            return false;
    }

    if (m.query.empty()) return true;  // MV keeps every row
    if (!plan.query) return false;     // query keeps every row, MV does not
    auto mv_q = duql::try_parse(m.query);
    if (!mv_q) return false;
    return duql::query_subsumes(duql::detail::QueryAccess::root(*mv_q),
                                duql::detail::QueryAccess::root(*plan.query));
}

// True if any base file the manifest was built from is now gone or changed, so
// the MV can never be served again and is safe to delete.
bool manifest_is_stale(const Manifest& m) {
    for (const auto& b : m.bases) {
        auto cur = stat_base(b.path);
        if (!cur || cur->size != b.size || cur->mtime != b.mtime) return true;
    }
    return false;
}

}  // namespace

dstd::Path views_root(const trace::views::detail::ViewPlan& plan) {
    // A view's identity needs the record schema; without it there is no cache.
    if (!plan.record_schema || plan.build_step) return {};
    if (!plan.views_root.empty()) return plan.views_root;
    const dstd::Path dir = cache_dir(plan);
    if (dir.empty()) return {};
    return trace::index::views_dir(dir);
}

dstd::String view_slug(const trace::views::detail::ViewPlan& plan) {
    const dstd::String canonical =
        plan.query ? duql::detail::to_string(
                         duql::detail::QueryAccess::root(*plan.query))
                   : "all";
    return sanitize_predicate(canonical) + phase_tag(plan) + window_tag(plan) +
           "-" + hex8(identity_hash(plan));
}

bool view_is_fresh(const trace::views::detail::ViewPlan& plan) {
    const dstd::Path root = views_root(plan);
    if (root.empty()) return false;
    const dstd::Path dir = root / view_slug(plan);
    const auto present = dstd::fs::exists(manifest_path(dir));
    return present.has_value() && *present && !gather_view_files(dir).empty();
}

dstd::File lock_view_dir(dstd::PathView dir) {
    const dstd::Path path = dir / ".lock";
    auto file = dstd::File::open(path, {.access = dstd::Access::ReadWrite,
                                        .creation = dstd::Creation::IfNeeded});
    if (!file) return {};
    const auto locked = file->try_lock();
    if (!locked.has_value() || !*locked) return {};  // another builder holds it
    return std::move(*file);  // released by unlock_view_dir
}

void unlock_view_dir(dstd::File& lock) {
    if (!lock.is_open()) return;
    lock.unlock().discard();
    lock.close().discard();
}

dstd::Path materialize_view_dir(const trace::views::detail::ViewPlan& plan) {
    const dstd::Path root = views_root(plan);
    if (root.empty()) return {};
    dstd::Path dir = root / view_slug(plan);
    if (!dstd::fs::create_directories(trace::index::view_parts_dir(dir))
             .has_value()) {
        return {};
    }
    return dir;
}

void register_view(dstd::PathView dir,
                   const trace::views::detail::ViewPlan& plan) {
    const dstd::String schema = dstd::fmt<"{:016x}">(static_cast<std::uint64_t>(
        plan.record_schema ? plan.record_schema->params_hash() : 0));
    dstd::String j = "{\n";
    j += "  \"version\": " + dstd::int_text(MANIFEST_VERSION) + ",\n";
    j += "  \"schema\": \"" + schema + "\",\n";
    j += "  \"bytes\": " + dstd::int_text(dir_size(dir)) + ",\n";
    j += "  \"query\": \"";
    json::append_json_escaped(j, plan.query ? plan.query->source() : "");
    j += "\",\n";
    j += "  \"phase\": " + dstd::int_text(static_cast<int>(plan.phase)) + ",\n";
    if (plan.time_range) {
        j += "  \"window\": {\"begin\": " +
             dstd::fixed_text(plan.time_range->first) +
             ", \"end\": " + dstd::fixed_text(plan.time_range->second) + "},\n";
    } else {
        j += "  \"window\": null,\n";
    }
    j += "  \"bases\": [";
    const auto bases = plan_bases(plan);
    for (std::size_t i = 0; i < bases.size(); ++i) {
        j += i ? ",\n    {" : "\n    {";
        j += "\"path\": \"";
        json::append_json_escaped(j, bases[i].path);
        j += "\", \"size\": " + dstd::int_text(bases[i].size) +
             ", \"mtime\": " + dstd::int_text(bases[i].mtime) + "}";
    }
    j += bases.empty() ? "]\n}\n" : "\n  ]\n}\n";

    dstd::fs::write_file(manifest_path(dir), j).discard();
    if (!plan.record_schema) return;
    const dstd::Path root = views_root(plan);
    if (!root.empty()) evict_views(root, dir);
}

dstd::Optional<dstd::Vector<trace::views::ViewFile>> find_subsuming_view(
    const trace::views::detail::ViewPlan& plan) {
    if (trace::views::detail::has_pin(plan)) return dstd::nullopt;
    const dstd::Path root = views_root(plan);
    if (root.empty()) return dstd::nullopt;
    const auto root_is_dir = dstd::fs::is_directory(root);
    if (!root_is_dir.has_value() || !*root_is_dir) return dstd::nullopt;

    const auto q_bases = plan_bases(plan);
    if (q_bases.size() != plan.files.size())
        return dstd::nullopt;  // unstattable
    const std::uint64_t base_bytes = [&] {
        std::uint64_t s = 0;
        for (const auto& b : q_bases) s += b.size;
        return s;
    }();

    dstd::Vector<trace::views::ViewFile> best;
    dstd::Path best_dir;
    std::uint64_t best_bytes = base_bytes;  // must beat the base to be worth it
    for (const dstd::Path& dir :
         list_kind(root, dstd::fs::FileKind::Directory)) {
        auto m = read_manifest(dir);
        if (!m) continue;
        // Evict a view built from a base that has since changed or vanished: it
        // can never be served again, and nobody reads a non-matching MV.
        if (manifest_is_stale(*m)) {
            // A view whose builder holds its lock stays.
            dstd::File lock = lock_view_dir(dir);
            if (lock.is_open()) {
                remove_view(dir).discard();
                unlock_view_dir(lock);
            }
            continue;
        }
        if (!manifest_matches(*m, plan, q_bases)) continue;

        auto files = gather_view_files(dir);
        if (files.empty()) continue;
        const std::uint64_t bytes = total_size(files);
        if (bytes >= best_bytes)
            continue;  // not smaller than base or a better MV

        best = std::move(files);
        best_dir = dir;
        best_bytes = bytes;
    }

    if (best.empty()) return dstd::nullopt;
    touch_last_used(best_dir);
    return best;
}

}  // namespace dftracer::utils::trace::index::cache
