// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/algorithm.h>
#include <dftracer/utils/dstd/little_endian.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/store/engine_util.h>
#include <dftracer/utils/store/scope_directory.h>
#include <dftracer/utils/store/varint.h>

#include <algorithm>
#include <limits>

namespace dftracer::utils::store::engine {
namespace {

constexpr std::size_t COUNT_BYTES = 4;
constexpr std::size_t SLOT_BYTES = 16;

/// Reads a count of at most @p max_count and that many entries with @p read.
template <class T, class Read>
bool read_list(ByteCursor& cursor, std::size_t max_count, dstd::Vector<T>& out,
               Read read) {
    std::uint64_t count = 0;
    if (!cursor.varint(count) || count > max_count) return false;
    out.reserve(static_cast<std::size_t>(count));
    for (; count > 0; --count) {
        T entry;
        if (!read(entry)) return false;
        out.push_back(std::move(entry));
    }
    return true;
}

int compare_views(dstd::StringView a, dstd::StringView b) {
    const int cmp = a.compare(b);
    return cmp < 0 ? -1 : (cmp > 0 ? 1 : 0);
}

void append_slot(dstd::Vector<std::uint8_t>& slots, std::size_t key_at,
                 std::size_t payload_at, std::size_t end) {
    dstd::append_u32_le(slots, static_cast<std::uint32_t>(key_at));
    dstd::append_u32_le(slots, static_cast<std::uint32_t>(payload_at - key_at));
    dstd::append_u32_le(slots, static_cast<std::uint32_t>(payload_at));
    dstd::append_u32_le(slots, static_cast<std::uint32_t>(end - payload_at));
}

/// The table bytes: the entry count, the slots, then the data. A table whose
/// offsets do not fit 32 bits is refused.
dstd::Expected<dstd::Vector<std::uint8_t>, dstd::Error> finish_table(
    std::size_t count, std::size_t data_start,
    dstd::Span<const std::uint8_t> slots, dstd::Span<const std::uint8_t> data) {
    if (data_start + data.size() > std::numeric_limits<std::uint32_t>::max()) {
        return invalid_error();
    }
    dstd::Vector<std::uint8_t> out;
    out.reserve(data_start + data.size());
    dstd::append_u32_le(out, static_cast<std::uint32_t>(count));
    out.insert(out.end(), slots.begin(), slots.end());
    out.insert(out.end(), data.begin(), data.end());
    return out;
}

/// The slot count of a table, after every slot is checked to lie in `bytes`.
dstd::Expected<std::size_t, dstd::Error> checked_slot_count(
    dstd::ByteView bytes) {
    if (bytes.size() < COUNT_BYTES) return parse_error();
    const std::uint64_t count = dstd::read_u32_le(data_of(bytes));
    if (count > (bytes.size() - COUNT_BYTES) / SLOT_BYTES) return parse_error();
    for (std::uint64_t i = 0; i < count; ++i) {
        const std::uint8_t* slot =
            data_of(bytes) + COUNT_BYTES + i * SLOT_BYTES;
        const std::uint64_t key_at = dstd::read_u32_le(slot);
        const std::uint64_t key_size = dstd::read_u32_le(slot + 4);
        const std::uint64_t payload_at = dstd::read_u32_le(slot + 8);
        const std::uint64_t payload_size = dstd::read_u32_le(slot + 12);
        if (key_at > bytes.size() || key_size > bytes.size() - key_at ||
            payload_at > bytes.size() ||
            payload_size > bytes.size() - payload_at) {
            return parse_error();
        }
    }
    return static_cast<std::size_t>(count);
}

dstd::ByteView slot_key(dstd::ByteView bytes, std::size_t index) {
    const std::uint8_t* slot =
        data_of(bytes) + COUNT_BYTES + index * SLOT_BYTES;
    return bytes.subspan(dstd::read_u32_le(slot), dstd::read_u32_le(slot + 4));
}

dstd::ByteView slot_payload(dstd::ByteView bytes, std::size_t index) {
    const std::uint8_t* slot =
        data_of(bytes) + COUNT_BYTES + index * SLOT_BYTES;
    return bytes.subspan(dstd::read_u32_le(slot + 8),
                         dstd::read_u32_le(slot + 12));
}

/// Compares a key with (name, version, kind, paths) in directory order,
/// decoding only as far as it must. `prefix_only` stops after the version.
/// A key that does not decode sorts last.
int compare_key(dstd::ByteView key, dstd::StringView name,
                std::uint32_t version, ScopeKind kind,
                dstd::Span<const dstd::String> paths, bool prefix_only) {
    ByteCursor cursor(key);
    dstd::StringView key_name;
    std::uint32_t key_version = 0;
    if (!cursor.text(key_name) || !cursor.u32(key_version)) return 1;
    const int by_name = compare_views(key_name, name);
    if (by_name != 0) return by_name;
    if (key_version != version) return key_version < version ? -1 : 1;
    if (prefix_only) return 0;
    std::uint8_t key_kind = 0;
    std::uint64_t count = 0;
    if (!cursor.u8(key_kind) || !cursor.varint(count)) return 1;
    if (key_kind != static_cast<std::uint8_t>(kind)) {
        return key_kind < static_cast<std::uint8_t>(kind) ? -1 : 1;
    }
    const std::size_t common =
        std::min<std::size_t>(static_cast<std::size_t>(count), paths.size());
    for (std::size_t i = 0; i < common; ++i) {
        dstd::StringView path;
        if (!cursor.text(path)) return 1;
        const int by_path = compare_views(path, paths[i]);
        if (by_path != 0) return by_path;
    }
    if (count != paths.size()) return count < paths.size() ? -1 : 1;
    return 0;
}

struct Draft {
    const NamespaceItem* namespace_item = nullptr;
    const ScopeItem* scope = nullptr;
    dstd::Vector<const CopyItem*> copies;
    dstd::Vector<const DropItem*> drops;
    dstd::Vector<const EraseItem*> erases;
};

int compare_drafts(const Draft& a, const Draft& b) {
    const int by_name =
        compare_views(a.namespace_item->name, b.namespace_item->name);
    if (by_name != 0) return by_name;
    if (a.namespace_item->format_version != b.namespace_item->format_version) {
        return a.namespace_item->format_version <
                       b.namespace_item->format_version
                   ? -1
                   : 1;
    }
    if (a.scope->kind != b.scope->kind) {
        return static_cast<std::uint8_t>(a.scope->kind) <
                       static_cast<std::uint8_t>(b.scope->kind)
                   ? -1
                   : 1;
    }
    const std::size_t common =
        std::min(a.scope->paths.size(), b.scope->paths.size());
    for (std::size_t i = 0; i < common; ++i) {
        const int by_path = compare_views(a.scope->paths[i], b.scope->paths[i]);
        if (by_path != 0) return by_path;
    }
    if (a.scope->paths.size() != b.scope->paths.size()) {
        return a.scope->paths.size() < b.scope->paths.size() ? -1 : 1;
    }
    return 0;
}

template <class V>
typename V::value_type find_local(const V& sorted, std::uint32_t id) {
    const auto at =
        std::lower_bound(sorted.begin(), sorted.end(), id,
                         [](typename V::value_type item, std::uint32_t wanted) {
                             return item->local_id < wanted;
                         });
    return at != sorted.end() && (*at)->local_id == id ? *at : nullptr;
}

}  // namespace

dstd::Expected<dstd::Vector<std::uint8_t>, dstd::Error> build_scope_directory(
    dstd::Span<const NamespaceItem> namespaces,
    dstd::Span<const ScopeItem> scopes, dstd::Span<const CopyItem> copies,
    dstd::Span<const DropItem> drops, dstd::Span<const EraseItem> erases,
    dstd::Span<const DirectoryCommit> commits) {
    dstd::Vector<const NamespaceItem*> namespace_ids;
    namespace_ids.reserve(namespaces.size());
    for (const NamespaceItem& item : namespaces) namespace_ids.push_back(&item);
    dstd::Vector<const ScopeItem*> scope_ids;
    scope_ids.reserve(scopes.size());
    for (const ScopeItem& item : scopes) scope_ids.push_back(&item);
    dstd::Vector<const CopyItem*> copy_ids;
    copy_ids.reserve(copies.size());
    for (const CopyItem& item : copies) copy_ids.push_back(&item);
    const auto by_id = [](const auto* a, const auto* b) {
        return a->local_id < b->local_id;
    };
    dstd::stable_sort(namespace_ids.begin(), namespace_ids.end(), by_id);
    dstd::stable_sort(scope_ids.begin(), scope_ids.end(), by_id);
    dstd::stable_sort(copy_ids.begin(), copy_ids.end(), by_id);

    dstd::Vector<Draft> drafts;
    drafts.reserve(copies.size() + drops.size() + erases.size());
    const auto draft_of = [&](std::uint32_t namespace_id,
                              std::uint32_t scope_id) -> dstd::Optional<Draft> {
        Draft draft;
        draft.namespace_item = find_local(namespace_ids, namespace_id);
        draft.scope = find_local(scope_ids, scope_id);
        if (draft.namespace_item == nullptr || draft.scope == nullptr) {
            return dstd::nullopt;
        }
        return draft;
    };
    for (const CopyItem& copy : copies) {
        auto draft = draft_of(copy.namespace_id, copy.scope_id);
        if (!draft) continue;
        draft->copies.push_back(&copy);
        drafts.push_back(std::move(*draft));
    }
    for (const DropItem& drop : drops) {
        auto draft = draft_of(drop.namespace_id, drop.scope_id);
        if (!draft) continue;
        draft->drops.push_back(&drop);
        drafts.push_back(std::move(*draft));
    }
    for (const EraseItem& erase : erases) {
        const CopyItem* copy = find_local(copy_ids, erase.copy_id);
        if (copy == nullptr) continue;
        auto draft = draft_of(copy->namespace_id, copy->scope_id);
        if (!draft) continue;
        draft->erases.push_back(&erase);
        drafts.push_back(std::move(*draft));
    }
    dstd::stable_sort(drafts.begin(), drafts.end(),
                      [](const Draft& a, const Draft& b) {
                          return compare_drafts(a, b) < 0;
                      });
    dstd::Vector<Draft> entries;
    entries.reserve(drafts.size());
    for (Draft& draft : drafts) {
        if (!entries.empty() && compare_drafts(entries.back(), draft) == 0) {
            Draft& into = entries.back();
            into.copies.insert(into.copies.end(), draft.copies.begin(),
                               draft.copies.end());
            into.drops.insert(into.drops.end(), draft.drops.begin(),
                              draft.drops.end());
            into.erases.insert(into.erases.end(), draft.erases.begin(),
                               draft.erases.end());
            continue;
        }
        entries.push_back(std::move(draft));
    }

    dstd::Vector<DirectoryCommit> sorted_commits(commits.begin(),
                                                 commits.end());
    std::sort(sorted_commits.begin(), sorted_commits.end(),
              [](const DirectoryCommit& a, const DirectoryCommit& b) {
                  if (a.copy_id != b.copy_id) return a.copy_id < b.copy_id;
                  return a.sequence < b.sequence;
              });
    // One range per copy and commit, however many segments gave it.
    std::size_t kept = 0;
    for (std::size_t i = 0; i < sorted_commits.size(); ++i) {
        const DirectoryCommit& next = sorted_commits[i];
        if (kept > 0 && sorted_commits[kept - 1].copy_id == next.copy_id &&
            sorted_commits[kept - 1].sequence == next.sequence) {
            DirectoryCommit& into = sorted_commits[kept - 1];
            if (std::lexicographical_compare(
                    data_of(next.first_key),
                    data_of(next.first_key) + next.first_key.size(),
                    data_of(into.first_key),
                    data_of(into.first_key) + into.first_key.size())) {
                into.first_key = next.first_key;
            }
            if (std::lexicographical_compare(
                    data_of(into.last_key),
                    data_of(into.last_key) + into.last_key.size(),
                    data_of(next.last_key),
                    data_of(next.last_key) + next.last_key.size())) {
                into.last_key = next.last_key;
            }
            continue;
        }
        sorted_commits[kept++] = next;
    }
    sorted_commits.resize(kept);

    dstd::Vector<std::uint8_t> data;
    dstd::Vector<std::uint8_t> slots;
    slots.reserve(entries.size() * SLOT_BYTES);
    const std::size_t data_start = COUNT_BYTES + entries.size() * SLOT_BYTES;
    for (const Draft& entry : entries) {
        const std::size_t key_at = data_start + data.size();
        append_byte_string(data, entry.namespace_item->name);
        dstd::append_u32_le(data, entry.namespace_item->format_version);
        data.push_back(static_cast<std::uint8_t>(entry.scope->kind));
        encode_varint(data, entry.scope->paths.size());
        for (const dstd::String& path : entry.scope->paths) {
            append_byte_string(data, path);
        }
        const std::size_t payload_at = data_start + data.size();

        std::uint64_t highest = 0;
        for (const CopyItem* copy : entry.copies) {
            highest = std::max(highest, copy->generation);
        }
        for (const DropItem* drop : entry.drops) {
            highest = std::max(highest, drop->generation);
        }
        dstd::append_u64_le(data, highest);
        encode_varint(data, entry.copies.size());
        for (const CopyItem* copy : entry.copies) {
            if (!copy->sources.empty() &&
                copy->sources.size() != entry.scope->paths.size()) {
                return invalid_error();
            }
            dstd::append_u32_le(data, copy->local_id);
            dstd::append_u64_le(data, copy->generation);
            dstd::append_u64_le(data, copy->params_hash);
            data.push_back(static_cast<std::uint8_t>(copy->state));
            data.push_back(entry.namespace_item->fold_kind);
            encode_varint(data, copy->sources.size());
            for (const SourceStat& source : copy->sources) {
                dstd::append_u64_le(data, source.mtime);
                dstd::append_u64_le(data, source.size);
                dstd::append_u64_le(data, source.hash);
            }
            const auto first = std::lower_bound(
                sorted_commits.begin(), sorted_commits.end(), copy->local_id,
                [](const DirectoryCommit& commit, std::uint32_t id) {
                    return commit.copy_id < id;
                });
            auto last = first;
            while (last != sorted_commits.end() &&
                   last->copy_id == copy->local_id) {
                ++last;
            }
            encode_varint(data, static_cast<std::uint64_t>(last - first));
            for (auto at = first; at != last; ++at) {
                dstd::append_u64_le(data, at->sequence);
                append_byte_view(data, at->first_key);
                append_byte_view(data, at->last_key);
                append_block_handle(data, at->segments);
            }
            std::uint64_t erase_count = 0;
            for (const EraseItem* erase : entry.erases) {
                if (erase->copy_id == copy->local_id) ++erase_count;
            }
            encode_varint(data, erase_count);
            for (const EraseItem* erase : entry.erases) {
                if (erase->copy_id != copy->local_id) continue;
                dstd::append_u64_le(data, erase->ordinal);
                append_byte_vector(data, erase->begin_key);
                append_byte_vector(data, erase->end_key);
            }
        }
        encode_varint(data, entry.drops.size());
        for (const DropItem* drop : entry.drops) {
            dstd::append_u64_le(data, drop->generation);
            append_byte_vector(data, drop->begin_key);
            append_byte_vector(data, drop->end_key);
        }
        const std::size_t end = data_start + data.size();
        if (end > std::numeric_limits<std::uint32_t>::max()) {
            return invalid_error();
        }
        append_slot(slots, key_at, payload_at, end);
    }
    return finish_table(entries.size(), data_start, slots, data);
}

dstd::Expected<ScopeDirectory, dstd::Error> ScopeDirectory::open(
    dstd::ByteView bytes) {
    auto slots = SlotTable::open(bytes);
    if (!slots) return dstd::Unexpected<dstd::Error>(slots.error());
    ScopeDirectory directory;
    directory.slots_ = *slots;
    return directory;
}

std::size_t ScopeDirectory::find(dstd::StringView name,
                                 std::uint32_t format_version, ScopeKind kind,
                                 dstd::Span<const dstd::String> paths) const {
    std::size_t low = 0;
    std::size_t high = slots_.size();
    while (low < high) {
        const std::size_t mid = low + (high - low) / 2;
        if (compare_key(slots_.key(mid), name, format_version, kind, paths,
                        false) < 0) {
            low = mid + 1;
        } else {
            high = mid;
        }
    }
    if (low < slots_.size() &&
        compare_key(slots_.key(low), name, format_version, kind, paths,
                    false) == 0) {
        return low;
    }
    return slots_.size();
}

dstd::Pair<std::size_t, std::size_t> ScopeDirectory::namespace_range(
    dstd::StringView name, std::uint32_t format_version) const {
    const dstd::Span<const dstd::String> none;
    const auto bound = [&](bool upper) {
        std::size_t low = 0;
        std::size_t high = slots_.size();
        while (low < high) {
            const std::size_t mid = low + (high - low) / 2;
            const int cmp = compare_key(slots_.key(mid), name, format_version,
                                        ScopeKind::Root, none, true);
            if (upper ? cmp <= 0 : cmp < 0) {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        return low;
    };
    return {bound(false), bound(true)};
}

dstd::Expected<DirectoryKey, dstd::Error> ScopeDirectory::key(
    std::size_t index) const {
    if (index >= slots_.size()) return invalid_error();
    ByteCursor cursor(slots_.key(index));
    DirectoryKey key;
    std::uint8_t kind = 0;
    const auto read_path = [&](dstd::StringView& path) {
        return cursor.text(path);
    };
    if (!cursor.text(key.name) || !cursor.u32(key.format_version) ||
        !cursor.u8(kind) ||
        kind > static_cast<std::uint8_t>(ScopeKind::Files) ||
        !read_list(cursor, slots_.key(index).size(), key.paths, read_path) ||
        !cursor.done()) {
        return parse_error();
    }
    key.kind = static_cast<ScopeKind>(kind);
    return key;
}

dstd::Expected<std::uint64_t, dstd::Error> ScopeDirectory::highest_generation(
    std::size_t index) const {
    if (index >= slots_.size()) return invalid_error();
    ByteCursor cursor(slots_.payload(index));
    std::uint64_t highest = 0;
    if (!cursor.u64(highest)) return parse_error();
    return highest;
}

dstd::Expected<DirectoryEntry, dstd::Error> ScopeDirectory::entry(
    std::size_t index) const {
    auto key_result = key(index);
    if (!key_result) return dstd::Unexpected<dstd::Error>(key_result.error());
    DirectoryEntry entry;
    entry.key = std::move(*key_result);

    const dstd::ByteView payload = slots_.payload(index);
    ByteCursor cursor(payload);
    std::uint64_t copy_count = 0;
    if (!cursor.u64(entry.highest_generation) || !cursor.varint(copy_count) ||
        copy_count > payload.size()) {
        return parse_error();
    }
    entry.copies.reserve(static_cast<std::size_t>(copy_count));
    for (std::uint64_t i = 0; i < copy_count; ++i) {
        DirectoryCopy copy;
        std::uint8_t state = 0;
        std::uint64_t source_count = 0;
        if (!cursor.u32(copy.local_id) || !cursor.u64(copy.generation) ||
            !cursor.u64(copy.params_hash) || !cursor.u8(state) ||
            state > static_cast<std::uint8_t>(CopyState::Building) ||
            !cursor.u8(copy.fold_kind) || !cursor.varint(source_count) ||
            source_count >
                (payload.size() - cursor.position()) / SOURCE_STAT_BYTES) {
            return parse_error();
        }
        copy.state = static_cast<CopyState>(state);
        copy.sources.reserve(static_cast<std::size_t>(source_count));
        for (std::uint64_t s = 0; s < source_count; ++s) {
            SourceStat source;
            if (!cursor.u64(source.mtime) || !cursor.u64(source.size) ||
                !cursor.u64(source.hash)) {
                return parse_error();
            }
            copy.sources.push_back(source);
        }
        const auto read_commit = [&](DirectoryCommit& commit) {
            commit.copy_id = copy.local_id;
            return cursor.u64(commit.sequence) &&
                   cursor.bytes(commit.first_key) &&
                   cursor.bytes(commit.last_key) &&
                   read_block_handle(payload, cursor.position(),
                                     commit.segments);
        };
        const auto read_erase = [&](DirectoryErase& erase) {
            return cursor.u64(erase.ordinal) && cursor.bytes(erase.begin) &&
                   cursor.bytes(erase.end) && erase.ordinal != 0;
        };
        if (!read_list(cursor, payload.size(), copy.commits, read_commit) ||
            !read_list(cursor, payload.size(), copy.erases, read_erase)) {
            return parse_error();
        }
        entry.copies.push_back(std::move(copy));
    }
    const auto read_drop = [&](DirectoryDrop& drop) {
        return cursor.u64(drop.generation) && cursor.bytes(drop.begin) &&
               cursor.bytes(drop.end);
    };
    if (!read_list(cursor, payload.size(), entry.drops, read_drop) ||
        !cursor.done()) {
        return parse_error();
    }
    return entry;
}

namespace {

void append_block(dstd::Vector<std::uint8_t>& out,
                  dstd::Vector<std::uint8_t>& data, dstd::ByteView key,
                  dstd::ByteView payload, std::size_t data_start) {
    const std::size_t key_at = data_start + data.size();
    data.insert(data.end(), data_of(key), data_of(key) + key.size());
    const std::size_t payload_at = data_start + data.size();
    data.insert(data.end(), data_of(payload),
                data_of(payload) + payload.size());
    append_slot(out, key_at, payload_at, data_start + data.size());
}

}  // namespace

dstd::Expected<dstd::Vector<std::uint8_t>, dstd::Error> encode_slot_table(
    dstd::Span<const TableEntry> entries) {
    dstd::Vector<std::uint8_t> slots;
    dstd::Vector<std::uint8_t> data;
    slots.reserve(entries.size() * SLOT_BYTES);
    const std::size_t data_start = COUNT_BYTES + entries.size() * SLOT_BYTES;
    for (const TableEntry& entry : entries) {
        const dstd::ByteView key = entry.key;
        const dstd::ByteView payload = entry.payload;
        append_block(slots, data, key, payload, data_start);
    }
    return finish_table(entries.size(), data_start, slots, data);
}

dstd::Expected<dstd::Vector<std::uint8_t>, dstd::Error> encode_separator_table(
    dstd::Span<const TableBlock> children,
    dstd::Span<const BlockHandle> handles) {
    if (children.size() != handles.size()) return invalid_error();
    dstd::Vector<std::uint8_t> slots;
    dstd::Vector<std::uint8_t> data;
    slots.reserve(children.size() * SLOT_BYTES);
    const std::size_t data_start = COUNT_BYTES + children.size() * SLOT_BYTES;
    for (std::size_t i = 0; i < children.size(); ++i) {
        dstd::Vector<std::uint8_t> payload;
        append_block_handle(payload, handles[i]);
        append_block(slots, data, children[i].first_key(), bytes_of(payload),
                     data_start);
    }
    return finish_table(children.size(), data_start, slots, data);
}

dstd::ByteView TableBlock::first_key() const {
    auto table = SlotTable::open(dstd::ByteView{
        reinterpret_cast<const std::byte*>(bytes.data()), bytes.size()});
    if (!table || table->size() == 0) return {};
    return table->key(0);
}

dstd::Expected<dstd::Vector<TableBlock>, dstd::Error> split_slot_table(
    dstd::ByteView table, std::size_t per_block) {
    if (per_block == 0) return invalid_error();
    auto opened = SlotTable::open(table);
    if (!opened) return dstd::Unexpected<dstd::Error>(opened.error());
    dstd::Vector<TableBlock> blocks;
    const std::size_t count = opened->size();
    for (std::size_t first = 0; first < count; first += per_block) {
        const std::size_t end = std::min(first + per_block, count);
        dstd::Vector<std::uint8_t> slots;
        dstd::Vector<std::uint8_t> data;
        slots.reserve((end - first) * SLOT_BYTES);
        const std::size_t data_start = COUNT_BYTES + (end - first) * SLOT_BYTES;
        for (std::size_t at = first; at < end; ++at) {
            append_block(slots, data, opened->key(at), opened->payload(at),
                         data_start);
        }
        auto bytes = finish_table(end - first, data_start, slots, data);
        if (!bytes) return dstd::Unexpected<dstd::Error>(bytes.error());
        TableBlock block;
        block.entries = end - first;
        block.bytes = std::move(*bytes);
        blocks.push_back(std::move(block));
    }
    return blocks;
}

dstd::Expected<SlotTable, dstd::Error> SlotTable::open(dstd::ByteView bytes) {
    SlotTable table;
    if (bytes.empty()) return table;
    const auto count = checked_slot_count(bytes);
    if (!count) return dstd::Unexpected<dstd::Error>(count.error());
    table.bytes_ = bytes;
    table.count_ = *count;
    return table;
}

dstd::ByteView SlotTable::key(std::size_t index) const {
    return slot_key(bytes_, index);
}

dstd::ByteView SlotTable::payload(std::size_t index) const {
    return slot_payload(bytes_, index);
}

int compare_directory_key(dstd::ByteView key, dstd::StringView name,
                          std::uint32_t version, ScopeKind kind,
                          dstd::Span<const dstd::String> paths) {
    return compare_key(key, name, version, kind, paths, false);
}

}  // namespace dftracer::utils::store::engine