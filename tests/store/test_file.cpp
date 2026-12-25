// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/little_endian.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/raw_buffer.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/store/crc.h>
#include <dftracer/utils/store/data_file.h>
#include <dftracer/utils/store/extent_codec.h>
#include <dftracer/utils/store/fold.h>
#include <dftracer/utils/store/scope_directory.h>
#include <dftracer/utils/store/segment.h>
#include <dftracer/utils/store/varint.h>
#include <doctest/doctest.h>
#include <store/test_support.h>
#include <testing_utilities.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <exception>
#include <fstream>
#include <iterator>
#include <random>
#include <utility>

using namespace dftracer::utils;

namespace {

using namespace dftracer::utils::store;
using namespace dftracer::utils::store::test_support;

constexpr std::size_t EXTENT_SIZE = 4096;

dstd::Vector<std::uint8_t> bytes_of(dstd::ByteView bytes) {
    const auto* begin = reinterpret_cast<const std::uint8_t*>(bytes.data());
    return dstd::Vector<std::uint8_t>(begin, begin + bytes.size());
}

dstd::Vector<std::uint8_t> bytes_of_string(dstd::StringView value) {
    return bytes_of(view_of(value));
}

dstd::Vector<std::uint8_t> std_bytes(dstd::Span<const std::uint8_t> bytes) {
    return dstd::Vector<std::uint8_t>(bytes.begin(), bytes.end());
}

bool same_bytes(dstd::ByteView a, dstd::ByteView b) {
    return a.size() == b.size() &&
           (a.empty() || std::memcmp(a.data(), b.data(), a.size()) == 0);
}

std::uint32_t read_u32_le_at(dstd::Span<const std::uint8_t> bytes,
                             std::size_t offset) {
    const auto* data = bytes.data();
    return static_cast<std::uint32_t>(data[offset]) |
           (static_cast<std::uint32_t>(data[offset + 1U]) << 8U) |
           (static_cast<std::uint32_t>(data[offset + 2U]) << 16U) |
           (static_cast<std::uint32_t>(data[offset + 3U]) << 24U);
}

std::uint64_t read_u64_le_at(dstd::Span<const std::uint8_t> bytes,
                             std::size_t offset) {
    return static_cast<std::uint64_t>(read_u32_le_at(bytes, offset)) |
           (static_cast<std::uint64_t>(read_u32_le_at(bytes, offset + 4U))
            << 32U);
}

void write_u32_le_at(dstd::Vector<std::uint8_t>& bytes, std::size_t offset,
                     std::uint32_t value) {
    dstd::write_u32_le(bytes.data() + offset, value);
}

void write_u64_le_at(dstd::Vector<std::uint8_t>& bytes, std::size_t offset,
                     std::uint64_t value) {
    dstd::write_u64_le(bytes.data() + offset, value);
}

std::size_t header_tail_field_offset(dstd::Span<const std::uint8_t> file) {
    const std::size_t host_size =
        std::size_t{file[44]} | (std::size_t{file[45]} << 8U);
    const std::size_t label_size =
        std::size_t{file[46]} | (std::size_t{file[47]} << 8U);
    return 48U + host_size + label_size;
}

std::uint64_t header_tail_offset(dstd::Span<const std::uint8_t> file) {
    return read_u64_le_at(file, header_tail_field_offset(file));
}

void rewrite_header_crc(dstd::Vector<std::uint8_t>& header) {
    REQUIRE(header.size() >= store::engine::FILE_HEADER_BYTES);
    write_u32_le_at(header, 12, 0);
    const std::uint32_t crc = store::engine::crc32(
        0, header.data(), store::engine::FILE_HEADER_BYTES);
    write_u32_le_at(header, 12, crc);
}

std::size_t record_crc_offset(dstd::Span<const std::uint8_t> file,
                              std::uint64_t record_offset) {
    const std::uint32_t body_size =
        read_u32_le_at(file, static_cast<std::size_t>(record_offset) + 12U);
    return static_cast<std::size_t>(record_offset) + 40U + body_size;
}

void rewrite_record_crc(dstd::Vector<std::uint8_t>& file,
                        std::uint64_t record_offset) {
    const std::size_t crc_at = record_crc_offset(file, record_offset);
    const std::size_t record_at = static_cast<std::size_t>(record_offset);
    const std::uint32_t crc =
        store::engine::crc32(0, file.data() + record_at, crc_at - record_at);
    write_u32_le_at(file, crc_at, crc);
}

// 40-byte record header, the body codec byte, then the one-byte varint item
// tag and length. A test that edits the payload needs a body stored raw.
std::size_t first_item_payload_offset(dstd::Span<const std::uint8_t> record) {
    REQUIRE(record.size() > 40U);
    REQUIRE(record[40] == 0U);
    return 43U;
}

template <class Decode>
void check_resealed_parse_error(const Decode& decode,
                                dstd::Vector<std::uint8_t>& record) {
    rewrite_record_crc(record, 0);
    auto decoded = decode(record);
    CHECK_FALSE(decoded.has_value());
    if (!decoded.has_value()) {
        CHECK(decoded.error().is(dstd::Condition::Parse));
    }
}

template <class Item, class Decoded>
const Item& single_item(const Decoded& decoded) {
    REQUIRE(decoded.has_value());
    REQUIRE(decoded->items.size() == 1);
    const auto* found = std::get_if<Item>(&decoded->items[0]);
    REQUIRE(found != nullptr);
    return *found;
}

// The first commit record of a file, holding `item` alone, as the reader sees
// it.
template <typename Item>
dstd::Vector<std::uint8_t> encoded_commit(const Item& item) {
    auto encoded =
        store::engine::encode_record(store::engine::RecordKind::Commit, 1, 0,
                                     store::engine::FILE_HEADER_BYTES, {item});
    REQUIRE(encoded.has_value());
    return std_bytes(*encoded);
}

// The record `encoded_commit` wrote, read back.
auto decoded_commit(dstd::Span<const std::uint8_t> record) {
    return store::engine::decode_record(
        dstd::ByteView{record.data(), record.size()});
}

void corrupt_header(dstd::Vector<std::uint8_t>& bytes) {
    REQUIRE(bytes.size() > 16);
    bytes[1] ^= 1;
}

struct SegmentData {
    dstd::Vector<std::uint8_t> bytes;
    std::uint64_t entry_count = 0;
    dstd::Vector<std::uint8_t> first_key;
    dstd::Vector<std::uint8_t> last_key;
};

SegmentData make_segment(std::uint32_t seed, std::size_t entry_count) {
    engine::SegmentBuilder builder;
    for (std::size_t i = 0; i < entry_count; ++i) {
        const dstd::String key = dstd::fmt<"key-{}-{}">(seed, i);
        const dstd::String value(
            64, static_cast<char>('a' + static_cast<int>((seed + i) % 26U)));
        builder.add(view_of(key), view_of(value));
    }
    auto sealed = builder.seal(nullptr, nullptr, nullptr);
    if (!sealed) return {};
    return {std::move(*sealed), builder.entry_count(),
            bytes_of(builder.first_key()), bytes_of(builder.last_key())};
}

engine::NamespaceItem make_namespace(std::uint32_t local_id) {
    engine::NamespaceItem item;
    item.local_id = local_id;
    item.name = dstd::String(dstd::fmt<"test.ns.{}">(local_id));
    item.format_version = 7;
    item.fold_kind = 0;
    item.codec = 0;
    item.durable = local_id % 2;
    return item;
}

engine::ScopeItem make_scope(std::uint32_t local_id) {
    engine::ScopeItem item;
    item.local_id = local_id;
    item.kind = local_id % 2 == 0 ? ScopeKind::File : ScopeKind::Files;
    item.paths.push_back(
        dstd::String(dstd::fmt<"/traces/run{}.pfw">(local_id)));
    return item;
}

SourceStat make_source(std::uint32_t local_id, std::uint32_t namespace_id) {
    SourceStat source;
    source.mtime = 1000 + local_id;
    source.size = 2000 + local_id;
    source.hash = 3000 + namespace_id;
    return source;
}

engine::CopyItem make_copy(std::uint32_t local_id, std::uint32_t namespace_id,
                           std::uint32_t scope_id) {
    engine::CopyItem item;
    item.local_id = local_id;
    item.namespace_id = namespace_id;
    item.scope_id = scope_id;
    item.params_hash = 4000 + local_id;
    item.generation = local_id;
    item.state = local_id % 2 == 0 ? engine::CopyState::Ready
                                   : engine::CopyState::Failed;
    item.sources.push_back(make_source(local_id, namespace_id));
    return item;
}

engine::DropItem make_drop(std::uint32_t namespace_id, std::uint32_t scope_id,
                           std::uint32_t generation) {
    engine::DropItem item;
    item.namespace_id = namespace_id;
    item.scope_id = scope_id;
    item.generation = generation;
    if (generation % 2 != 0) {
        item.begin_key = bytes_of_string(dstd::fmt<"begin-{}">(generation));
        item.end_key = bytes_of_string(dstd::fmt<"end-{}">(generation));
    }
    return item;
}

engine::ExtentRefItem make_extent_ref(const engine::ExtentRef& extent,
                                      const SegmentData& segment,
                                      std::uint32_t copy_id) {
    engine::ExtentRefItem item;
    item.offset = extent.offset;
    item.length = extent.length;
    item.crc = extent.crc;
    item.sequence = copy_id;
    engine::ExtentSegment extent_segment;
    extent_segment.copy_id = copy_id;
    extent_segment.offset_in_extent = 0;
    extent_segment.length = static_cast<std::uint32_t>(segment.bytes.size());
    extent_segment.entry_count = segment.entry_count;
    extent_segment.first_key = segment.first_key;
    extent_segment.last_key = segment.last_key;
    item.segments.push_back(std::move(extent_segment));
    return item;
}

// The extent `segment` was appended as.
engine::ExtentRef append_segment(engine::DataFileWriter& writer,
                                 const SegmentData& segment) {
    REQUIRE_FALSE(segment.bytes.empty());
    auto extent = writer.append_extent(view_of(segment.bytes));
    REQUIRE(extent.has_value());
    return *extent;
}

// `segment` appended as an extent of `copy_id` and committed as `sequence`.
engine::ExtentRef add_segment(engine::DataFileWriter& writer,
                              const SegmentData& segment, std::uint32_t copy_id,
                              std::uint64_t sequence) {
    const engine::ExtentRef extent = append_segment(writer, segment);
    engine::ExtentRefItem item = make_extent_ref(extent, segment, copy_id);
    item.sequence = sequence;
    writer.add(std::move(item));
    REQUIRE(writer.commit().has_value());
    return extent;
}

SegmentData make_wide_segment(std::uint32_t seed, std::size_t key_bytes) {
    engine::SegmentBuilder builder;
    dstd::String key = dstd::to_string(seed);
    key.resize(key_bytes, 'k');
    const dstd::String value = dstd::fmt<"v{}">(seed);
    builder.add(view_of(key), view_of(value));
    auto sealed = builder.seal(nullptr, nullptr, nullptr);
    if (!sealed) return {};
    return {std::move(*sealed), builder.entry_count(),
            bytes_of(builder.first_key()), bytes_of(builder.last_key())};
}

struct SegmentBlockEntry {
    std::uint32_t extent_index = 0;
    std::uint64_t sequence = 0;
    std::uint64_t extent_offset = 0;
    std::uint32_t extent_size = 0;
    std::uint32_t extent_crc = 0;
    std::uint32_t offset_in_extent = 0;
    std::uint32_t length = 0;
    std::uint64_t entry_count = 0;
    std::uint64_t ordinal = 0;
    dstd::String first_key;
    dstd::String last_key;
};

struct SegmentBlockView {
    store::engine::BlockHandle handle;
    std::size_t raw_bytes = 0;
    dstd::Vector<SegmentBlockEntry> entries;
};

struct ClosedRun {
    std::uint32_t copy_id = 0;
    std::uint64_t sequence = 0;
    store::engine::BlockHandle handle;
};

dstd::Vector<ClosedRun> closed_runs(const engine::DataFileReader& reader) {
    dstd::Vector<ClosedRun> runs;
    for_each_directory_commit(
        reader, [&runs](const store::engine::DirectoryCopy& copy,
                        const store::engine::DirectoryCommit& commit) {
            runs.push_back({copy.local_id, commit.sequence, commit.segments});
        });
    return runs;
}

SegmentBlockView read_segment_block(const engine::DataFileReader& reader,
                                    store::engine::BlockHandle handle) {
    SegmentBlockView block;
    block.handle = handle;
    auto bytes = reader.read_block(handle, nullptr);
    REQUIRE(bytes.has_value());
    const dstd::Vector<std::uint8_t> raw = std_bytes(*bytes);
    block.raw_bytes = raw.size();
    const std::uint32_t count = read_u32_le_at(raw, 0);
    std::size_t at = 4;
    for (std::uint32_t i = 0; i < count; ++i) {
        REQUIRE(at + 52 <= raw.size());
        SegmentBlockEntry entry;
        entry.extent_index = read_u32_le_at(raw, at);
        entry.sequence = read_u64_le_at(raw, at + 4U);
        entry.extent_offset = read_u64_le_at(raw, at + 12U);
        entry.extent_size = read_u32_le_at(raw, at + 20U);
        entry.extent_crc = read_u32_le_at(raw, at + 24U);
        entry.offset_in_extent = read_u32_le_at(raw, at + 28U);
        entry.length = read_u32_le_at(raw, at + 32U);
        entry.entry_count = read_u64_le_at(raw, at + 36U);
        entry.ordinal = read_u64_le_at(raw, at + 44U);
        at += 52;
        for (dstd::String* key : {&entry.first_key, &entry.last_key}) {
            dstd::ByteView body = view_of(raw);
            auto length = store::engine::decode_varint(body, at);
            REQUIRE(length.has_value());
            REQUIRE(at + *length <= raw.size());
            key->assign(reinterpret_cast<const char*>(raw.data() + at),
                        static_cast<std::size_t>(*length));
            at += static_cast<std::size_t>(*length);
        }
        block.entries.push_back(std::move(entry));
    }
    CHECK(at == raw.size());
    return block;
}

void check_namespace(const engine::NamespaceItem& actual,
                     const engine::NamespaceItem& expected) {
    CHECK(actual.local_id == expected.local_id);
    CHECK(dstd::String(actual.name) == dstd::String(expected.name));
    CHECK(actual.format_version == expected.format_version);
    CHECK(actual.fold_kind == expected.fold_kind);
    CHECK(actual.codec == expected.codec);
    CHECK(actual.durable == expected.durable);
}

void check_scope(const engine::ScopeItem& actual,
                 const engine::ScopeItem& expected) {
    CHECK(actual.local_id == expected.local_id);
    CHECK(actual.kind == expected.kind);
    REQUIRE(actual.paths.size() == expected.paths.size());
    for (std::size_t i = 0; i < actual.paths.size(); ++i) {
        CHECK(dstd::String(actual.paths[i]) == dstd::String(expected.paths[i]));
    }
}

void check_copy(const engine::CopyItem& actual,
                const engine::CopyItem& expected) {
    CHECK(actual.local_id == expected.local_id);
    CHECK(actual.namespace_id == expected.namespace_id);
    CHECK(actual.scope_id == expected.scope_id);
    CHECK(actual.params_hash == expected.params_hash);
    CHECK(actual.generation == expected.generation);
    CHECK(actual.state == expected.state);
    REQUIRE(actual.sources.size() == expected.sources.size());
    for (std::size_t i = 0; i < actual.sources.size(); ++i) {
        CHECK(actual.sources[i].mtime == expected.sources[i].mtime);
        CHECK(actual.sources[i].size == expected.sources[i].size);
        CHECK(actual.sources[i].hash == expected.sources[i].hash);
    }
}

void check_drop(const engine::DropItem& actual,
                const engine::DropItem& expected) {
    CHECK(actual.namespace_id == expected.namespace_id);
    CHECK(actual.scope_id == expected.scope_id);
    CHECK(actual.generation == expected.generation);
    CHECK(same_bytes(view_of(actual.begin_key), view_of(expected.begin_key)));
    CHECK(same_bytes(view_of(actual.end_key), view_of(expected.end_key)));
}

void check_erase(const engine::EraseItem& actual,
                 const engine::EraseItem& expected) {
    CHECK(actual.copy_id == expected.copy_id);
    CHECK(actual.ordinal == expected.ordinal);
    CHECK(same_bytes(view_of(actual.begin_key), view_of(expected.begin_key)));
    CHECK(same_bytes(view_of(actual.end_key), view_of(expected.end_key)));
}

void check_extent_ref(const engine::IndexedExtentRef& actual,
                      const engine::IndexedExtentRef& expected) {
    CHECK(actual.sequence == expected.sequence);
    CHECK(actual.ref.offset == expected.ref.offset);
    CHECK(actual.ref.length == expected.ref.length);
    CHECK(actual.ref.crc == expected.ref.crc);
    REQUIRE(actual.ref.segments.size() == expected.ref.segments.size());
    for (std::size_t i = 0; i < actual.ref.segments.size(); ++i) {
        CHECK(actual.ref.segments[i].copy_id ==
              expected.ref.segments[i].copy_id);
        CHECK(actual.ref.segments[i].offset_in_extent ==
              expected.ref.segments[i].offset_in_extent);
        CHECK(actual.ref.segments[i].length == expected.ref.segments[i].length);
        CHECK(actual.ref.segments[i].entry_count ==
              expected.ref.segments[i].entry_count);
        CHECK(same_bytes(view_of(actual.ref.segments[i].first_key),
                         view_of(expected.ref.segments[i].first_key)));
        CHECK(same_bytes(view_of(actual.ref.segments[i].last_key),
                         view_of(expected.ref.segments[i].last_key)));
    }
}

// An index that saw no namespace, scope, copy, drop or extent record.
void check_empty_index(const engine::FileIndex& index) {
    CHECK(index.namespaces.size() == 0);
    CHECK(index.scopes.size() == 0);
    CHECK(index.copies.size() == 0);
    CHECK(index.drops.size() == 0);
    CHECK(index.extent_refs.size() == 0);
}

// Every item of `actual` checked against the one at the same index.
template <typename Items, typename Check>
void check_each(const Items& actual, const Items& expected, Check check) {
    REQUIRE(actual.size() == expected.size());
    for (std::size_t i = 0; i < actual.size(); ++i) {
        check(actual[i], expected[i]);
    }
}

void check_index_equal(const engine::FileIndex& actual,
                       const engine::FileIndex& expected) {
    check_each(actual.namespaces, expected.namespaces, check_namespace);
    check_each(actual.scopes, expected.scopes, check_scope);
    check_each(actual.copies, expected.copies, check_copy);
    check_each(actual.drops, expected.drops, check_drop);
    check_each(actual.erases, expected.erases, check_erase);
    check_each(actual.extent_refs, expected.extent_refs, check_extent_ref);
    CHECK(actual.last_sequence == expected.last_sequence);
}

void check_index_equal(const engine::DataFileReader& reader,
                       const engine::FileIndex& expected) {
    engine::FileIndex actual = reader.index();
    auto refs = reader.all_extent_refs();
    REQUIRE(refs.has_value());
    actual.extent_refs = std::move(*refs);
    check_index_equal(actual, expected);
}

engine::FileIndex state_after_sequence(const engine::FileIndex& full,
                                       std::uint64_t sequence) {
    engine::FileIndex state;
    state.last_sequence = sequence;
    const std::size_t count = sequence < full.namespaces.size()
                                  ? static_cast<std::size_t>(sequence)
                                  : full.namespaces.size();
    for (std::size_t i = 0; i < count; ++i) {
        state.namespaces.push_back(full.namespaces[i]);
        state.scopes.push_back(full.scopes[i]);
        state.copies.push_back(full.copies[i]);
        state.drops.push_back(full.drops[i]);
        state.extent_refs.push_back(full.extent_refs[i]);
    }
    return state;
}

// The index `full` reaches after its first `commit_count` commits.
engine::FileIndex prefix_state(const engine::FileIndex& full,
                               std::size_t commit_count) {
    return state_after_sequence(full, static_cast<std::uint64_t>(commit_count));
}

struct RecordMeta {
    std::uint64_t sequence = 0;
    std::uint64_t offset = 0;
    std::size_t crc_end = 0;
    bool terminal = false;
};

std::uint64_t commit_record_offset(std::uint32_t commit_id);

dstd::Vector<RecordMeta> scan_record_metas(
    dstd::Span<const std::uint8_t> file) {
    dstd::Vector<RecordMeta> records;
    for (std::size_t offset = store::engine::FILE_HEADER_BYTES;
         offset + 40U <= file.size();
         offset += store::engine::FILE_HEADER_BYTES) {
        if (std::memcmp(file.data() + offset, "DFTUREC0", 8) != 0) continue;
        const std::uint32_t kind = read_u32_le_at(file, offset + 8U);
        if (kind < 1 || kind > 3) continue;
        const std::uint32_t body_size = read_u32_le_at(file, offset + 12U);
        const std::uint64_t sequence = read_u64_le_at(file, offset + 16U);
        const std::uint64_t self_offset = read_u64_le_at(file, offset + 32U);
        const std::size_t crc_end = offset + 40U + body_size;
        if (sequence == 0 || self_offset != offset ||
            crc_end + 4U > file.size()) {
            continue;
        }
        const std::uint32_t stored_crc = read_u32_le_at(file, crc_end);
        const std::uint32_t crc =
            store::engine::crc32(0, file.data() + offset, crc_end - offset);
        if (stored_crc != crc) continue;
        records.push_back({sequence, offset, crc_end, kind >= 2});
    }
    std::sort(records.begin(), records.end(),
              [](const RecordMeta& a, const RecordMeta& b) {
                  return a.sequence < b.sequence;
              });
    return records;
}

bool chain_is_valid(dstd::Span<const RecordMeta> records,
                    std::uint64_t start_sequence,
                    std::uint64_t flipped_sequence) {
    std::uint64_t sequence = start_sequence;
    while (true) {
        const RecordMeta* record = nullptr;
        for (const RecordMeta& candidate : records) {
            if (candidate.sequence == sequence) {
                record = &candidate;
                break;
            }
        }
        if (record == nullptr || record->sequence == flipped_sequence) {
            return false;
        }
        if (record->terminal || record->sequence == 1) return true;
        sequence = record->sequence - 1;
    }
}

std::uint64_t newest_visible_sequence(dstd::Span<const RecordMeta> records,
                                      std::uint64_t flipped_sequence) {
    for (std::uint64_t sequence = records.back().sequence; sequence >= 1;
         --sequence) {
        if (chain_is_valid(records, sequence, flipped_sequence)) {
            return sequence;
        }
    }
    return 0;
}

dstd::Vector<std::size_t> record_flip_offsets(const RecordMeta& record) {
    const std::size_t begin = static_cast<std::size_t>(record.offset);
    const std::size_t end = record.crc_end + 4U;
    dstd::Vector<std::size_t> offsets;
    for (std::size_t i = 0; i < 8; ++i) {
        offsets.push_back(begin + ((end - begin) * i) / 8U);
    }
    offsets.push_back(end - 1U);
    return offsets;
}

void add_five_commit(engine::DataFileWriter& writer,
                     engine::FileIndex& expected, std::uint32_t commit_id,
                     dstd::Vector<engine::ExtentRef>* extents = nullptr) {
    const engine::NamespaceItem ns = make_namespace(commit_id);
    const engine::ScopeItem scope = make_scope(commit_id);
    const engine::CopyItem copy = make_copy(commit_id, commit_id, commit_id);
    const engine::DropItem drop = make_drop(commit_id, commit_id, commit_id);
    const SegmentData segment = make_segment(commit_id, 4);
    REQUIRE_FALSE(segment.bytes.empty());

    auto extent = writer.append_extent(view_of(segment.bytes));
    REQUIRE(extent.has_value());
    const engine::ExtentRefItem extent_ref =
        make_extent_ref(*extent, segment, commit_id);

    writer.add(ns);
    writer.add(scope);
    writer.add(copy);
    writer.add(drop);
    writer.add(extent_ref);

    expected.namespaces.push_back(ns);
    expected.scopes.push_back(scope);
    expected.copies.push_back(copy);
    expected.drops.push_back(drop);
    expected.extent_refs.push_back({commit_id, extent_ref});
    if (extents != nullptr) extents->push_back(*extent);

    REQUIRE(writer.commit().has_value());
}

void add_five_commits(engine::DataFileWriter& writer,
                      engine::FileIndex& expected, std::uint32_t count,
                      dstd::Vector<engine::ExtentRef>* extents = nullptr) {
    for (std::uint32_t commit_id = 1; commit_id <= count; ++commit_id) {
        add_five_commit(writer, expected, commit_id, extents);
    }
}

engine::FileIndex expected_index(dstd::StringView host = "host",
                                 dstd::StringView label = "label") {
    engine::FileIndex expected;
    expected.extent_size = EXTENT_SIZE;
    expected.host = dstd::String(host);
    expected.label = dstd::String(label);
    return expected;
}

struct NumberedCommit {
    engine::NamespaceItem ns;
    engine::ExtentRef extent;
};

NumberedCommit commit_numbered(engine::DataFileWriter& writer,
                               std::uint32_t commit_id) {
    const engine::NamespaceItem ns = make_namespace(commit_id);
    const dstd::String extent_bytes = dstd::fmt<"extent-{}">(commit_id);
    auto extent = writer.append_extent(view_of(extent_bytes));
    REQUIRE(extent.has_value());
    engine::ExtentRefItem ref;
    ref.offset = extent->offset;
    ref.length = extent->length;
    ref.crc = extent->crc;
    ref.sequence = commit_id;
    writer.add(ns);
    writer.add(ref);
    REQUIRE(writer.commit().has_value());
    return {ns, *extent};
}

// Sets DFTRACER_UTILS_STORE_DIRECT_READS for one scope.
class DirectReadsEnv {
   public:
    explicit DirectReadsEnv(dstd::CStringView value) {
        ::setenv(common::constants::store::STORE_DIRECT_READS_ENV,
                 value.c_str(), 1);
    }
    DirectReadsEnv(const DirectReadsEnv&) = delete;
    DirectReadsEnv& operator=(const DirectReadsEnv&) = delete;
    ~DirectReadsEnv() {
        ::unsetenv(common::constants::store::STORE_DIRECT_READS_ENV);
    }
};

std::uint64_t commit_record_offset(std::uint32_t commit_id) {
    return 2U * static_cast<std::uint64_t>(commit_id) * EXTENT_SIZE;
}

auto create_file(dstd::PathView path, dstd::StringView host = "host",
                 dstd::StringView label = "label") {
    auto created = engine::DataFileWriter::create(dstd::Path(path), EXTENT_SIZE,
                                                  host, label);
    REQUIRE(created.has_value());
    return created;
}

auto open_file(dstd::PathView path) {
    auto opened = engine::DataFileReader::open(dstd::Path(path));
    REQUIRE(opened.has_value());
    return opened;
}

/// A file at `path` with `count` numbered commits, read back as its bytes.
dstd::Vector<std::uint8_t> numbered_commits_bytes(dstd::PathView path,
                                                  std::uint32_t count) {
    auto created = create_file(path);
    auto& writer = *created;
    for (std::uint32_t commit_id = 1; commit_id <= count; ++commit_id) {
        commit_numbered(writer, commit_id);
    }
    return read_file(path);
}

/// A file at `path` with `count` commits in `expected`, read back as its
/// bytes.
dstd::Vector<std::uint8_t> five_commits_bytes(dstd::PathView path,
                                              engine::FileIndex& expected,
                                              std::uint32_t count) {
    auto created = create_file(path);
    auto& writer = *created;
    add_five_commits(writer, expected, count);
    expected.last_sequence = count;
    return read_file(path);
}

/// A file of five numbered commits in its own temp dir, with a host and a
/// label, the writer left open and the index those commits build.
struct FiveCommitFile {
    explicit FiveCommitFile(dstd::StringView name) : path(temp.file(name)) {}

    engine::DataFileWriter& writer() { return *created; }

    dftu_utils_test::ScopedTestDir temp{"dftu_store_file"};
    dstd::Path path;
    dstd::String host = "host.example";
    dstd::String label = "rank-0";
    decltype(create_file(dstd::PathView{})) created =
        create_file(path, host, label);
    engine::FileIndex expected = expected_index(host, label);
};

}  // namespace

TEST_SUITE("index store file") {
    TEST_CASE("five commits round-trip through a footer") {
        FiveCommitFile file("footer.dfs");

        dstd::Vector<engine::ExtentRef> extents;
        add_five_commits(file.writer(), file.expected, 5, &extents);
        file.expected.last_sequence = 6;
        REQUIRE(file.writer().close().has_value());

        auto opened = open_file(file.path);
        CHECK(opened->records_read() == 1);
        const engine::FileIndex& actual = opened->index();
        CHECK(actual.extent_size == EXTENT_SIZE);
        CHECK(dstd::String(actual.host) == file.host);
        CHECK(dstd::String(actual.label) == file.label);
        CHECK(actual.pid == static_cast<std::uint32_t>(::getpid()));
        CHECK(actual.writer_random != 0);
        CHECK(actual.creation_time != 0);
        check_index_equal(*opened, file.expected);

        for (std::size_t i = 0; i < extents.size(); ++i) {
            auto read = opened->read_extent(extents[i]);
            REQUIRE(read.has_value());
            REQUIRE(store::engine::decode_extent(*read).has_value());
            CHECK(same_bytes(
                view_of(*read),
                view_of(
                    make_segment(static_cast<std::uint32_t>(i) + 1, 4).bytes)));
        }
    }

    TEST_CASE("five commits recover from the tail without a footer") {
        FiveCommitFile file("tail.dfs");

        add_five_commits(file.writer(), file.expected, 5);
        file.expected.last_sequence = 5;

        auto opened = open_file(file.path);
        CHECK(opened->records_read() == 5);
        check_index_equal(*opened, file.expected);
    }

    TEST_CASE("200 commits recover through the newest checkpoint") {
        dftu_utils_test::ScopedTestDir temp("dftu_store_file");
        const dstd::Path path = temp.file("checkpoints.dfs");

        auto created = create_file(path);
        auto& writer = *created;

        dstd::Vector<engine::NamespaceItem> expected_namespaces;
        dstd::Vector<engine::ExtentRef> expected_extents;
        for (std::uint32_t commit_id = 1; commit_id <= 200; ++commit_id) {
            const NumberedCommit commit = commit_numbered(writer, commit_id);
            expected_namespaces.push_back(commit.ns);
            expected_extents.push_back(commit.extent);
        }

        auto opened = open_file(path);
        CHECK(opened->records_read() == 9);
        CHECK(opened->index().last_sequence == 200);
        REQUIRE(opened->index().namespaces.size() ==
                expected_namespaces.size());
        auto extent_refs = opened->all_extent_refs();
        REQUIRE(extent_refs.has_value());
        REQUIRE(extent_refs->size() == expected_extents.size());
        for (std::size_t i = 0; i < expected_namespaces.size(); ++i) {
            check_namespace(opened->index().namespaces[i],
                            expected_namespaces[i]);
        }
        CHECK(opened->index().commit_refs.size() == 191);
        for (std::size_t i = 0; i < expected_extents.size(); ++i) {
            const auto& found = std::find_if(
                extent_refs->begin(), extent_refs->end(),
                [i](const auto& ref) { return ref.sequence == i + 1; });
            REQUIRE(found != extent_refs->end());
            CHECK(found->ref.offset == expected_extents[i].offset);
        }
    }

    TEST_CASE(
        "truncated files open as exactly the commit prefix before the cut") {
        dftu_utils_test::ScopedTestDir temp("dftu_store_file");
        const dstd::Path path = temp.file("crash.dfs");

        auto created = create_file(path);
        auto& writer = *created;

        engine::FileIndex expected = expected_index();
        dstd::Vector<engine::ExtentRef> expected_extents;
        add_five_commits(writer, expected, 20, &expected_extents);
        expected.last_sequence = 20;

        const dstd::Vector<std::uint8_t> original = read_file(path);
        REQUIRE_FALSE(original.empty());

        dstd::Vector<std::size_t> lengths;
        for (std::size_t length = 0; length <= original.size();
             length += EXTENT_SIZE) {
            lengths.push_back(length);
        }
        std::mt19937_64 rng(1234567);
        std::uniform_int_distribution<std::size_t> dist(0, original.size() - 1);
        for (int i = 0; i < 200; ++i) {
            lengths.push_back(dist(rng));
        }

        for (const std::size_t length : lengths) {
            const dstd::Path copy_path = temp.file("crash_copy.dfs");
            dstd::Vector<std::uint8_t> truncated(
                original.begin(),
                original.begin() + static_cast<std::ptrdiff_t>(length));
            write_file(copy_path, truncated);

            std::size_t commits_before = 0;
            for (std::uint32_t commit_id = 1; commit_id <= 20; ++commit_id) {
                const std::uint64_t extent_end =
                    commit_record_offset(commit_id) - EXTENT_SIZE +
                    expected_extents[commit_id - 1].length;
                const std::uint64_t record_end =
                    commit_record_offset(commit_id) + EXTENT_SIZE;
                if (extent_end <= length && record_end <= length) {
                    commits_before = commit_id;
                } else {
                    break;
                }
            }

            auto opened = engine::DataFileReader::open(dstd::Path(copy_path));
            if (commits_before == 0) {
                REQUIRE_FALSE(opened.has_value());
                CHECK((opened.error().is(dstd::Condition::Parse) ||
                       opened.error().is(dstd::Condition::Io)));
                continue;
            }

            REQUIRE(opened.has_value());
            check_index_equal(*opened, prefix_state(expected, commits_before));
        }
    }

    TEST_CASE("a missing middle record recovers to the exact earlier commit") {
        dftu_utils_test::ScopedTestDir temp("dftu_store_file");
        const dstd::Path path = temp.file("missing_middle.dfs");

        auto created = create_file(path);
        auto& writer = *created;

        engine::FileIndex expected;
        add_five_commits(writer, expected, 6);
        expected.last_sequence = 6;

        const dstd::Vector<std::uint8_t> original = read_file(path);
        const std::uint64_t record_offset = commit_record_offset(3);
        REQUIRE(record_offset + EXTENT_SIZE <= original.size());

        for (const bool bad_header : {false, true}) {
            dstd::Vector<std::uint8_t> corrupted = original;
            std::fill(
                corrupted.begin() + static_cast<std::ptrdiff_t>(record_offset),
                corrupted.begin() +
                    static_cast<std::ptrdiff_t>(record_offset + EXTENT_SIZE),
                0);
            if (bad_header) corrupt_header(corrupted);

            const dstd::Path copy_path = temp.file("missing_middle_copy.dfs");
            write_file(copy_path, corrupted);

            auto opened = open_file(copy_path);
            check_index_equal(*opened, prefix_state(expected, 2));
        }
    }

    TEST_CASE("a record copied inside an extent is not applied") {
        dftu_utils_test::ScopedTestDir temp("dftu_store_file");
        const dstd::Path path = temp.file("copied_record.dfs");

        auto created = create_file(path);
        auto& writer = *created;

        engine::FileIndex expected;
        add_five_commits(writer, expected, 5);
        expected.last_sequence = 5;

        dstd::Vector<std::uint8_t> corrupted = read_file(path);
        const std::uint64_t record_offset = commit_record_offset(1);
        REQUIRE(record_offset + EXTENT_SIZE <= corrupted.size());
        const std::size_t append_offset = corrupted.size();
        corrupted.insert(
            corrupted.end(),
            corrupted.begin() + static_cast<std::ptrdiff_t>(record_offset),
            corrupted.begin() +
                static_cast<std::ptrdiff_t>(record_offset + EXTENT_SIZE));
        REQUIRE(corrupted.size() == append_offset + EXTENT_SIZE);
        corrupt_header(corrupted);

        const dstd::Path copy_path = temp.file("copied_record_copy.dfs");
        write_file(copy_path, corrupted);

        auto opened = open_file(copy_path);
        check_index_equal(*opened, expected);
    }

    TEST_CASE("an empty file opens as an empty index with and without close") {
        dftu_utils_test::ScopedTestDir temp("dftu_store_file");
        const dstd::Path no_close_path = temp.file("empty_no_close.dfs");
        auto created = engine::DataFileWriter::create(
            dstd::Path(no_close_path), EXTENT_SIZE, "host", "label");
        REQUIRE(created.has_value());

        auto opened_no_close = open_file(no_close_path);
        CHECK(opened_no_close->index().extent_size == EXTENT_SIZE);
        CHECK(opened_no_close->index().last_sequence == 0);
        check_empty_index(opened_no_close->index());

        const dstd::Path close_path = temp.file("empty_close.dfs");
        auto close_created = engine::DataFileWriter::create(
            dstd::Path(close_path), EXTENT_SIZE, "host", "label");
        REQUIRE(close_created.has_value());
        REQUIRE(close_created->close().has_value());

        auto opened_close = open_file(close_path);
        CHECK(opened_close->index().extent_size == EXTENT_SIZE);
        CHECK(opened_close->index().last_sequence == 1);
        check_empty_index(opened_close->index());
    }

    TEST_CASE("a header with version 2 opens as unsupported") {
        dftu_utils_test::ScopedTestDir temp("dftu_store_file");
        const dstd::Path path = temp.file("version.dfs");

        auto created = create_file(path);
        REQUIRE(created->close().has_value());

        dstd::Vector<std::uint8_t> bytes = read_file(path);
        REQUIRE(bytes.size() >= 12);
        bytes[8] = 2;
        bytes[9] = 0;
        bytes[10] = 0;
        bytes[11] = 0;
        write_file(path, bytes);

        auto opened = engine::DataFileReader::open(dstd::Path(path));
        REQUIRE_FALSE(opened.has_value());
        CHECK(opened.error().is(dstd::Condition::Unsupported));
    }

    TEST_CASE(
        "a writer latches its first write error and writes no duplicates") {
        dftu_utils_test::ScopedTestDir temp("dftu_store_file");
        const dstd::Path path = temp.file("latched.dfs");

        auto created = create_file(path);
        auto& writer = *created;

        writer.add(make_namespace(1));
        store::engine::DataFileWriterTestHook::close_fd(writer);

        auto first = writer.commit();
        REQUIRE_FALSE(first.has_value());
        CHECK(first.error().is(dstd::Condition::Io));

        writer.add(make_namespace(2));
        auto second = writer.commit();
        REQUIRE_FALSE(second.has_value());
        CHECK(second.error().is(dstd::Condition::Io));

        auto append = writer.append_extent(view_of(dstd::String("never")));
        REQUIRE_FALSE(append.has_value());
        CHECK(append.error().is(dstd::Condition::Io));

        auto closed = writer.close();
        REQUIRE_FALSE(closed.has_value());
        CHECK(closed.error().is(dstd::Condition::Io));

        const dstd::Vector<std::uint8_t> bytes = read_file(path);
        CHECK(bytes.size() == store::engine::FILE_HEADER_BYTES);
    }

    TEST_CASE("a bad header with a checkpoint still scans the full state") {
        dftu_utils_test::ScopedTestDir temp("dftu_store_file");
        const dstd::Path path = temp.file("checkpoint_bad_header.dfs");

        auto created = create_file(path);
        auto& writer = *created;

        engine::FileIndex expected;
        add_five_commits(writer, expected, 70);
        expected.last_sequence = 70;

        dstd::Vector<std::uint8_t> corrupted = read_file(path);
        corrupt_header(corrupted);
        const dstd::Path copy_path =
            temp.file("checkpoint_bad_header_copy.dfs");
        write_file(copy_path, corrupted);

        auto opened = open_file(copy_path);
        check_index_equal(*opened, expected);
    }

    TEST_CASE("garbage and truncated headers open with an error") {
        dftu_utils_test::ScopedTestDir temp("dftu_store_file");

        const dstd::Path garbage_path = temp.file("garbage.dfs");
        dstd::Vector<std::uint8_t> garbage(store::engine::FILE_HEADER_BYTES * 2,
                                           'g');
        write_file(garbage_path, garbage);
        auto opened_garbage =
            engine::DataFileReader::open(dstd::Path(garbage_path));
        REQUIRE_FALSE(opened_garbage.has_value());
        CHECK((opened_garbage.error().is(dstd::Condition::Parse) ||
               opened_garbage.error().is(dstd::Condition::Io)));

        const dstd::Path valid_path = temp.file("valid.dfs");
        auto created = create_file(valid_path);
        REQUIRE(created->commit().has_value());
        const dstd::Vector<std::uint8_t> valid = read_file(valid_path);
        REQUIRE(valid.size() > 100);

        const dstd::Path short_path = temp.file("short_header.dfs");
        write_file(short_path, dstd::Vector<std::uint8_t>(valid.begin(),
                                                          valid.begin() + 100));
        auto opened_short = engine::DataFileReader::open(short_path);
        REQUIRE_FALSE(opened_short.has_value());
        CHECK((opened_short.error().is(dstd::Condition::Parse) ||
               opened_short.error().is(dstd::Condition::Io)));
    }

    TEST_CASE("a zeroed extent passes open and fails the extent crc") {
        dftu_utils_test::ScopedTestDir temp("dftu_store_file");
        const dstd::Path path = temp.file("zero_extent.dfs");

        auto created = create_file(path);
        auto& writer = *created;

        const dstd::String extent_bytes(64, 'p');
        auto extent = writer.append_extent(view_of(extent_bytes));
        REQUIRE(extent.has_value());
        engine::ExtentRefItem ref;
        ref.offset = extent->offset;
        ref.length = extent->length;
        ref.crc = extent->crc;
        ref.sequence = 1;
        writer.add(make_namespace(1));
        writer.add(ref);
        REQUIRE(writer.commit().has_value());

        dstd::Vector<std::uint8_t> corrupted = read_file(path);
        REQUIRE(corrupted.size() >= extent->offset + extent->length);
        std::fill(
            corrupted.begin() + static_cast<std::ptrdiff_t>(extent->offset),
            corrupted.begin() +
                static_cast<std::ptrdiff_t>(extent->offset + extent->length),
            0);

        const dstd::Path copy_path = temp.file("zero_extent_copy.dfs");
        write_file(copy_path, corrupted);

        auto opened = open_file(copy_path);
        REQUIRE(opened->index().extent_refs.size() == 1);
        auto read =
            opened->read_extent({opened->index().extent_refs[0].ref.offset,
                                 opened->index().extent_refs[0].ref.length,
                                 opened->index().extent_refs[0].ref.crc});
        REQUIRE_FALSE(read.has_value());
        CHECK(read.error().is(dstd::Condition::Parse));
    }

    TEST_CASE("a corrupt header falls back to the boundary scan") {
        dftu_utils_test::ScopedTestDir temp("dftu_store_file");
        const dstd::Path path = temp.file("bad_header.dfs");

        dstd::Vector<std::uint8_t> corrupted = numbered_commits_bytes(path, 5);
        corrupt_header(corrupted);

        const dstd::Path copy_path = temp.file("bad_header_copy.dfs");
        write_file(copy_path, corrupted);

        auto opened = open_file(copy_path);
        CHECK(opened->index().last_sequence == 5);
        CHECK(opened->index().namespaces.size() == 5);
        CHECK(opened->index().extent_refs.size() == 5);
        for (std::size_t i = 0; i < 5; ++i) {
            CHECK(opened->index().extent_refs[i].sequence == i + 1);
        }
    }

    TEST_CASE("a corrupt newest commit uses the previous commit") {
        dftu_utils_test::ScopedTestDir temp("dftu_store_file");
        const dstd::Path path = temp.file("bad_tail.dfs");

        dstd::Vector<std::uint8_t> corrupted = numbered_commits_bytes(path, 5);
        const std::uint64_t tail = header_tail_offset(corrupted);
        REQUIRE(tail >= store::engine::FILE_HEADER_BYTES);
        REQUIRE(tail + 40 <= corrupted.size());
        corrupted[tail + 20] ^= 1;

        const dstd::Path copy_path = temp.file("bad_tail_copy.dfs");
        write_file(copy_path, corrupted);

        auto opened = open_file(copy_path);
        CHECK(opened->index().last_sequence == 4);
        CHECK(opened->index().namespaces.size() == 4);
        CHECK(opened->index().extent_refs.size() == 4);
    }

    TEST_CASE("extents without a commit open as an empty index") {
        dftu_utils_test::ScopedTestDir temp("dftu_store_file");
        const dstd::Path path = temp.file("extents_no_commit.dfs");

        {
            auto created = create_file(path);
            auto& writer = *created;
            REQUIRE(writer.append_extent(view_of(dstd::String(64, 'a')))
                        .has_value());
            REQUIRE(writer.append_extent(view_of(dstd::String(64, 'b')))
                        .has_value());
        }

        auto opened = open_file(path);
        CHECK(opened->index().extent_size == EXTENT_SIZE);
        CHECK(opened->index().last_sequence == 0);
        check_empty_index(opened->index());
    }

    // The disk may keep the record of a second commit and lose the first one
    // and the header that names them.
    TEST_CASE("a file that lost its first commit does not open as empty") {
        dftu_utils_test::ScopedTestDir temp("dftu_store_file");
        dstd::Vector<std::uint8_t> bytes =
            numbered_commits_bytes(temp.file("first_commits.dfs"), 2);
        const std::uint64_t second = header_tail_offset(bytes);
        const std::uint64_t first = commit_record_offset(1);
        REQUIRE(first < second);
        const std::size_t tail_at = header_tail_field_offset(bytes);
        std::fill_n(bytes.begin() + static_cast<std::ptrdiff_t>(tail_at), 16,
                    std::uint8_t{0});
        rewrite_header_crc(bytes);
        const dstd::Path both = temp.file("both_records.dfs");
        write_file(both, bytes);
        CHECK(open_file(both)->index().last_sequence == 2);

        std::fill_n(bytes.begin() + static_cast<std::ptrdiff_t>(first),
                    EXTENT_SIZE, std::uint8_t{0});
        const dstd::Path mixed = temp.file("second_record.dfs");
        write_file(mixed, bytes);
        const auto opened = store::engine::DataFileReader::open(mixed);
        REQUIRE_FALSE(opened.has_value());
        CHECK(opened.error().is(dstd::Condition::Parse));
    }

    TEST_CASE("record item counts are bounded by the body size") {
        const std::uint64_t record_offset = store::engine::FILE_HEADER_BYTES;
        const auto decode_with_tracked_peak =
            [](dstd::Span<const std::uint8_t> record) {
                memory::PoolHandle pool =
                    memory::detail::Manager::get().general().child(
                        "record_count_bound", memory::PoolKind::Scratch);
                REQUIRE(pool);
                const memory::Config saved = memory::config();
                memory::Config capped = saved;
                const std::size_t live =
                    memory::detail::Manager::get().stats().live;
                capped.hard_cap = live + (1U << 20U);
                if (capped.hard_cap < live) capped.hard_cap = 0;
                memory::configure(capped);
                {
                    // An allocation past the cap ends the process.
                    memory::detail::Scope scope(*pool);
                    auto decoded =
                        store::engine::decode_record(view_of(record));
                    CHECK_FALSE(decoded.has_value());
                    if (!decoded.has_value()) {
                        CHECK(decoded.error().is(dstd::Condition::Parse));
                    }
                }
                memory::configure(saved);
                CHECK(pool->peak() < (1U << 20U));
            };

        {
            engine::ScopeItem scope;
            scope.local_id = 1;
            scope.kind = ScopeKind::Root;
            auto encoded =
                store::engine::encode_record(store::engine::RecordKind::Commit,
                                             1, 0, record_offset, {scope});
            REQUIRE(encoded.has_value());
            dstd::Vector<std::uint8_t> record = std_bytes(*encoded);
            write_u32_le_at(record, first_item_payload_offset(record) + 5U,
                            0xFFFFFFF0U);
            rewrite_record_crc(record, 0);
            decode_with_tracked_peak(bytes_of(view_of(record)));
        }

        {
            engine::ExtentRefItem ref;
            ref.offset = record_offset;
            ref.length = 16;
            ref.crc = 0;
            ref.sequence = 1;
            auto encoded = store::engine::encode_record(
                store::engine::RecordKind::Commit, 1, 0, record_offset, {ref});
            REQUIRE(encoded.has_value());
            dstd::Vector<std::uint8_t> record = std_bytes(*encoded);
            write_u32_le_at(record, first_item_payload_offset(record) + 24U,
                            0xFFFFFFF0U);
            rewrite_record_crc(record, 0);
            decode_with_tracked_peak(bytes_of(view_of(record)));
        }
    }

    TEST_CASE("an erase record round-trips its range") {
        engine::EraseItem item;
        item.copy_id = 3;
        item.ordinal = 9;
        item.begin_key = bytes_of_string("key-b");
        item.end_key = bytes_of_string("key-d");

        {
            auto decoded = decoded_commit(encoded_commit(item));
            const auto* found = &single_item<engine::EraseItem>(decoded);
            check_erase(*found, item);
        }

        {
            engine::EraseItem open_end = item;
            open_end.end_key.clear();
            auto decoded = decoded_commit(encoded_commit(open_end));
            const auto* found = &single_item<engine::EraseItem>(decoded);
            check_erase(*found, open_end);
            CHECK(found->end_key.empty());
        }

        // The begin length sits at payload offset 12 and does not fit, and the
        // record is the reader's only view of the range.
        {
            dstd::Vector<std::uint8_t> record = encoded_commit(item);
            record[first_item_payload_offset(record) + 12U] = 0x7FU;
            check_resealed_parse_error(decoded_commit, record);
        }

        {
            dstd::Vector<std::uint8_t> record = encoded_commit(item);
            write_u32_le_at(record, first_item_payload_offset(record), 0U);
            check_resealed_parse_error(decoded_commit, record);
        }

        {
            dstd::Vector<std::uint8_t> record = encoded_commit(item);
            write_u64_le_at(record, first_item_payload_offset(record) + 4U, 0U);
            check_resealed_parse_error(decoded_commit, record);
        }
    }

    TEST_CASE("a copy record round-trips its sources") {
        engine::CopyItem item;
        item.local_id = 3;
        item.namespace_id = 2;
        item.scope_id = 7;
        item.params_hash = 0x0102030405060708ULL;
        item.generation = 5;
        item.state = engine::CopyState::Failed;
        // Values with few repeated bytes keep the body raw, so the cases below
        // can edit it in place.
        item.sources.push_back(SourceStat{0x8A3F19C2E4B75D61ULL,
                                          0x1D7E5B93C04A26F8ULL,
                                          0xE6912C4FB8037DA5ULL});
        item.sources.push_back(SourceStat{0x5C08D3A7F1E96B24ULL,
                                          0xB47A21E5096FC3D8ULL,
                                          0x37F6E80B5D2A9C41ULL});

        {
            auto decoded = decoded_commit(encoded_commit(item));
            const auto* found = &single_item<engine::CopyItem>(decoded);
            check_copy(*found, item);
        }

        {
            engine::CopyItem bare = item;
            bare.sources.clear();
            auto decoded = decoded_commit(encoded_commit(bare));
            const auto* found = &single_item<engine::CopyItem>(decoded);
            check_copy(*found, bare);
            CHECK(found->sources.empty());
        }

        // The source count is at payload offset 29: u32 id, namespace and
        // scope, two u64 and the state byte.
        {
            dstd::Vector<std::uint8_t> record = encoded_commit(item);
            write_u32_le_at(record, first_item_payload_offset(record) + 29U,
                            3U);
            check_resealed_parse_error(decoded_commit, record);
        }

        {
            dstd::Vector<std::uint8_t> record = encoded_commit(item);
            write_u32_le_at(record, first_item_payload_offset(record) + 29U,
                            0xFFFFFFF0U);
            check_resealed_parse_error(decoded_commit, record);
        }
    }

    TEST_CASE("a newest record with a forward prev offset falls back cleanly") {
        dftu_utils_test::ScopedTestDir temp("dftu_store_file");
        const dstd::Path path = temp.file("forward_prev.dfs");

        auto created = create_file(path);
        auto& writer = *created;

        engine::FileIndex expected = expected_index();
        add_five_commits(writer, expected, 5);
        expected.last_sequence = 5;

        dstd::Vector<std::uint8_t> corrupted = read_file(path);
        const std::uint64_t tail_offset = commit_record_offset(5);
        const std::uint64_t copied_offset =
            static_cast<std::uint64_t>(corrupted.size());
        const std::uint64_t source_offset = commit_record_offset(4);
        REQUIRE(copied_offset % store::engine::FILE_HEADER_BYTES == 0);
        REQUIRE(source_offset + EXTENT_SIZE <= corrupted.size());
        corrupted.insert(
            corrupted.end(),
            corrupted.begin() + static_cast<std::ptrdiff_t>(source_offset),
            corrupted.begin() +
                static_cast<std::ptrdiff_t>(source_offset + EXTENT_SIZE));
        REQUIRE(corrupted.size() == copied_offset + EXTENT_SIZE);

        write_u64_le_at(corrupted,
                        static_cast<std::size_t>(copied_offset) + 32U,
                        copied_offset);
        rewrite_record_crc(corrupted, copied_offset);

        write_u64_le_at(corrupted, static_cast<std::size_t>(tail_offset) + 24U,
                        copied_offset);
        rewrite_record_crc(corrupted, tail_offset);
        const std::size_t tail_at = header_tail_field_offset(corrupted);
        write_u32_le_at(corrupted, tail_at + 12U,
                        read_u32_le_at(corrupted, record_crc_offset(
                                                      corrupted, tail_offset)));
        rewrite_header_crc(corrupted);

        const dstd::Path copy_path = temp.file("forward_prev_copy.dfs");
        write_file(copy_path, corrupted);

        auto opened = open_file(copy_path);
        check_index_equal(*opened, prefix_state(expected, 4));
    }

    TEST_CASE("record bit flips recover to the newest intact chain") {
        dftu_utils_test::ScopedTestDir temp("dftu_store_file");
        const dstd::Path path = temp.file("bit_flips.dfs");

        engine::FileIndex expected = expected_index();
        const dstd::Vector<std::uint8_t> original =
            five_commits_bytes(path, expected, 70);
        const dstd::Vector<RecordMeta> records = scan_record_metas(original);
        REQUIRE(records.size() == 70);

        for (const RecordMeta& record : records) {
            if (record.sequence < 64) continue;
            for (const std::size_t flip_at : record_flip_offsets(record)) {
                REQUIRE(flip_at < original.size());
                dstd::Vector<std::uint8_t> corrupted = original;
                corrupted[flip_at] ^= 1;
                const dstd::Path copy_path = temp.file("flip_record.dfs");
                write_file(copy_path, corrupted);

                auto opened = open_file(copy_path);
                const std::uint64_t visible_sequence =
                    newest_visible_sequence(records, record.sequence);
                REQUIRE(visible_sequence != 0);
                check_index_equal(
                    *opened, state_after_sequence(expected, visible_sequence));
            }
        }

        for (const engine::IndexedExtentRef& extent_ref :
             expected.extent_refs) {
            REQUIRE(extent_ref.ref.length != 0);
            const std::size_t begin =
                static_cast<std::size_t>(extent_ref.ref.offset);
            const std::size_t middle = begin + extent_ref.ref.length / 2U;
            const std::size_t end = begin + extent_ref.ref.length - 1U;
            for (const std::size_t flip_at : {begin, middle, end}) {
                REQUIRE(flip_at < original.size());
                dstd::Vector<std::uint8_t> corrupted = original;
                corrupted[flip_at] ^= 1;
                const dstd::Path copy_path = temp.file("flip_extent.dfs");
                write_file(copy_path, corrupted);

                auto opened = open_file(copy_path);
                check_index_equal(*opened, state_after_sequence(expected, 70));
            }
        }
    }

    TEST_CASE("torn headers still open the newest commit") {
        dftu_utils_test::ScopedTestDir temp("dftu_store_file");
        const dstd::Path path = temp.file("torn_header.dfs");

        engine::FileIndex expected = expected_index();
        const dstd::Vector<std::uint8_t> current =
            five_commits_bytes(path, expected, 5);
        REQUIRE(current.size() >= store::engine::FILE_HEADER_BYTES);
        const std::size_t tail_at = header_tail_field_offset(current);
        const std::uint64_t stale_tail = commit_record_offset(3);
        const std::size_t stale_crc_at = record_crc_offset(current, stale_tail);
        REQUIRE(stale_crc_at + 4 <= current.size());

        dstd::Vector<std::uint8_t> stale_header = current;
        write_u64_le_at(stale_header, tail_at, stale_tail);
        write_u32_le_at(stale_header, tail_at + 8U, 1);
        write_u32_le_at(stale_header, tail_at + 12U,
                        read_u32_le_at(current, stale_crc_at));
        rewrite_header_crc(stale_header);

        const dstd::Path stale_path = temp.file("torn_header_stale.dfs");
        write_file(stale_path, stale_header);
        auto opened_stale = open_file(stale_path);
        check_index_equal(*opened_stale, prefix_state(expected, 3));

        dstd::Vector<std::uint8_t> torn = stale_header;
        write_u64_le_at(torn, tail_at, read_u64_le_at(current, tail_at));
        write_u32_le_at(torn, tail_at + 8U,
                        read_u32_le_at(current, tail_at + 8U));
        write_u32_le_at(torn, tail_at + 12U,
                        read_u32_le_at(current, tail_at + 12U));
        const dstd::Path torn_path = temp.file("torn_header_new_tail.dfs");
        write_file(torn_path, torn);
        auto opened_torn = open_file(torn_path);
        check_index_equal(*opened_torn, expected);
    }

    TEST_CASE("data file names keep only safe characters") {
        const auto name = store::engine::data_file_name(
            "my host.example_", 42, 0x0123456789ABCDEFULL, "a/b:c+d");
        CHECK(dstd::String(name) ==
              "w-myhost.example_-42-0123456789abcdef-abcd.dfs");
    }

    TEST_CASE("a scope directory finds every scope in scope order") {
        dstd::Vector<engine::NamespaceItem> namespaces(2);
        namespaces[0].local_id = 1;
        namespaces[0].name = dstd::String("b.space");
        namespaces[0].fold_kind = 1;
        namespaces[1].local_id = 2;
        namespaces[1].name = dstd::String("a.space");
        namespaces[1].format_version = 3;

        const dstd::Vector<dstd::Vector<dstd::String>> scope_paths = {
            {"/t/b.pfw"}, {"/t/a.pfw"}, {"/t/a.pfw", "/t/c.pfw"}, {"/t/a"}};
        dstd::Vector<engine::ScopeItem> scopes;
        for (std::size_t i = 0; i < scope_paths.size(); ++i) {
            engine::ScopeItem scope;
            scope.local_id = static_cast<std::uint32_t>(10 + i);
            scope.kind =
                scope_paths[i].size() > 1 ? ScopeKind::Files : ScopeKind::File;
            for (const dstd::String& path : scope_paths[i]) {
                scope.paths.push_back(dstd::String(path));
            }
            scopes.push_back(std::move(scope));
        }
        dstd::Vector<engine::CopyItem> copies;
        for (std::uint32_t i = 0; i < 4; ++i) {
            copies.push_back(
                {100 + i, 1, 10 + i, 7, i + 1, engine::CopyState::Ready, {}});
        }
        copies.push_back({200, 2, 10, 0, 5, engine::CopyState::Failed, {}});
        copies.push_back({201, 2, 99, 0, 6, engine::CopyState::Ready, {}});
        dstd::Vector<engine::DropItem> drops;
        drops.push_back({1, 10, 9, {}, {}});

        const dstd::String low = "k0";
        const dstd::String mid = "k5";
        const dstd::String high = "k9";
        dstd::Vector<engine::EraseItem> erases;
        engine::EraseItem erase;
        erase.copy_id = 100;
        erase.ordinal = 3;
        erase.begin_key = bytes_of_string(mid);
        erase.end_key = bytes_of_string(high);
        erases.push_back(std::move(erase));
        erases.push_back({999, 4, bytes_of_string(low), bytes_of_string(mid)});
        const dstd::Vector<store::engine::DirectoryCommit> commits = {
            {4, 100, view_of(mid), view_of(high), {}},
            {4, 100, view_of(low), view_of(mid), {}},
            {2, 100, view_of(low), view_of(low), {}},
            {3, 200, view_of(mid), view_of(mid), {}}};
        auto built = store::engine::build_scope_directory(
            namespaces, scopes, copies, drops, erases,
            dstd::Span<const store::engine::DirectoryCommit>(commits.data(),
                                                             commits.size()));
        REQUIRE(built.has_value());
        auto directory = store::engine::ScopeDirectory::open(view_of(*built));
        REQUIRE(directory.has_value());
        REQUIRE(directory->size() == 5);

        const dstd::Vector<dstd::Pair<dstd::String, dstd::Vector<dstd::String>>>
            order = {{"a.space", {"/t/b.pfw"}},
                     {"b.space", {"/t/a"}},
                     {"b.space", {"/t/a.pfw"}},
                     {"b.space", {"/t/b.pfw"}},
                     {"b.space", {"/t/a.pfw", "/t/c.pfw"}}};
        for (std::size_t i = 0; i < order.size(); ++i) {
            auto key = directory->key(i);
            REQUIRE(key.has_value());
            CHECK(dstd::String(key->name) == order[i].first);
            REQUIRE(key->paths.size() == order[i].second.size());
            for (std::size_t p = 0; p < key->paths.size(); ++p) {
                CHECK(dstd::String(key->paths[p]) == order[i].second[p]);
            }
            dstd::Vector<dstd::String> paths;
            for (const dstd::String& path : order[i].second) {
                paths.push_back(dstd::String(path));
            }
            CHECK(directory->find(key->name, key->format_version, key->kind,
                                  paths) == i);
        }
        CHECK(directory->namespace_range("a.space", 3) ==
              dstd::Pair<std::size_t, std::size_t>{0, 1});
        CHECK(directory->namespace_range("b.space", 0) ==
              dstd::Pair<std::size_t, std::size_t>{1, 5});
        CHECK(directory->namespace_range("a.space", 0).first ==
              directory->namespace_range("a.space", 0).second);
        dstd::Vector<dstd::String> absent;
        absent.push_back(dstd::String("/t/z.pfw"));
        CHECK(directory->find("b.space", 0, ScopeKind::File, absent) ==
              directory->size());

        auto entry = directory->entry(3);
        REQUIRE(entry.has_value());
        CHECK(entry->highest_generation == 9);
        REQUIRE(entry->copies.size() == 1);
        const store::engine::DirectoryCopy& copy = entry->copies[0];
        CHECK(copy.local_id == 100);
        CHECK(copy.generation == 1);
        CHECK(copy.params_hash == 7);
        CHECK(copy.fold_kind == 1);
        REQUIRE(copy.commits.size() == 2);
        CHECK(copy.commits[0].sequence == 2);
        CHECK(copy.commits[1].sequence == 4);
        CHECK(same_bytes(copy.commits[1].first_key, view_of(low)));
        CHECK(same_bytes(copy.commits[1].last_key, view_of(high)));
        REQUIRE(entry->drops.size() == 1);
        CHECK(entry->drops[0].generation == 9);
        REQUIRE(copy.erases.size() == 1);
        CHECK(copy.erases[0].ordinal == 3);
        CHECK(same_bytes(copy.erases[0].begin, view_of(mid)));
        CHECK(same_bytes(copy.erases[0].end, view_of(high)));

        auto other = directory->entry(0);
        REQUIRE(other.has_value());
        REQUIRE(other->copies.size() == 1);
        CHECK(other->copies[0].state == engine::CopyState::Failed);
        CHECK(other->copies[0].commits.size() == 1);
    }

    TEST_CASE("a scope directory keeps the sources of each copy") {
        dstd::Vector<engine::NamespaceItem> namespaces(1);
        namespaces[0] = make_namespace(1);
        dstd::Vector<engine::ScopeItem> scopes(1);
        scopes[0].local_id = 10;
        scopes[0].kind = ScopeKind::Files;
        scopes[0].paths.push_back(dstd::String("/t/a.pfw"));
        scopes[0].paths.push_back(dstd::String("/t/b.pfw"));

        dstd::Vector<engine::CopyItem> copies;
        copies.push_back({100, 1, 10, 5, 1, engine::CopyState::Ready, {}});
        copies.back().sources.push_back(SourceStat{11, 12, 13});
        copies.back().sources.push_back(SourceStat{21, 22, 23});
        copies.push_back({101, 1, 10, 6, 2, engine::CopyState::Failed, {}});

        auto built = store::engine::build_scope_directory(namespaces, scopes,
                                                          copies, {}, {}, {});
        REQUIRE(built.has_value());
        auto directory = store::engine::ScopeDirectory::open(view_of(*built));
        REQUIRE(directory.has_value());
        auto entry = directory->entry(0);
        REQUIRE(entry.has_value());
        REQUIRE(entry->copies.size() == 2);
        CHECK(entry->highest_generation == 2);
        REQUIRE(entry->copies[0].sources.size() == 2);
        CHECK(entry->copies[0].sources[0].mtime == 11);
        CHECK(entry->copies[0].sources[0].size == 12);
        CHECK(entry->copies[0].sources[0].hash == 13);
        CHECK(entry->copies[0].sources[1].mtime == 21);
        CHECK(entry->copies[0].sources[1].size == 22);
        CHECK(entry->copies[0].sources[1].hash == 23);
        CHECK(entry->copies[0].params_hash == 5);
        CHECK(entry->copies[1].sources.empty());
        CHECK(entry->copies[1].state == engine::CopyState::Failed);

        dstd::Vector<engine::CopyItem> wrong;
        wrong.push_back({102, 1, 10, 7, 3, engine::CopyState::Ready, {}});
        wrong.back().sources.push_back(SourceStat{1, 2, 3});
        auto rejected = store::engine::build_scope_directory(namespaces, scopes,
                                                             wrong, {}, {}, {});
        REQUIRE_FALSE(rejected.has_value());
        if (!rejected.has_value()) {
            CHECK(rejected.error().is(dstd::Condition::InvalidArgument));
        }
    }

    TEST_CASE("a scope directory whose slot leaves its bytes does not open") {
        dstd::Vector<engine::NamespaceItem> namespaces(1);
        namespaces[0].local_id = 1;
        namespaces[0].name = dstd::String("ns");
        dstd::Vector<engine::ScopeItem> scopes(1);
        scopes[0].local_id = 2;
        dstd::Vector<engine::CopyItem> copies;
        copies.push_back({3, 1, 2, 0, 1, engine::CopyState::Ready, {}});
        auto built = store::engine::build_scope_directory(namespaces, scopes,
                                                          copies, {}, {}, {});
        REQUIRE(built.has_value());
        CHECK(store::engine::ScopeDirectory::open(view_of(*built)).has_value());
        dstd::Vector<std::uint8_t> broken = *built;
        dstd::write_u32_le(broken.data() + 4 + 12, 1U << 20);
        CHECK_FALSE(
            store::engine::ScopeDirectory::open(view_of(broken)).has_value());
        CHECK(
            store::engine::ScopeDirectory::open(dstd::ByteView{}).has_value());
    }

    TEST_CASE("segment runs pack into blocks of one copy") {
        dftu_utils_test::ScopedTestDir temp("dftu_store_file");
        const dstd::Path path = temp.file("segment_blocks.dfs");
        auto created = create_file(path, "host.example", "rank-0");
        auto& writer = *created;

        const engine::NamespaceItem ns = make_namespace(1);
        const engine::ScopeItem scope = make_scope(1);
        const std::uint32_t small_copy = 10;
        const std::uint32_t other_copy = 12;
        writer.add(ns);
        writer.add(scope);
        writer.add(make_copy(small_copy, 1, 1));
        writer.add(make_copy(other_copy, 1, 1));

        const SegmentData first = make_segment(1, 4);
        const engine::ExtentRef first_extent =
            add_segment(writer, first, small_copy, 1);

        const SegmentData second = make_segment(2, 4);
        add_segment(writer, second, small_copy, 2);

        constexpr std::size_t WIDE_SEGMENTS = 640;
        constexpr std::size_t WIDE_KEY_BYTES = 200;
        dstd::Vector<SegmentData> wide;
        dstd::Vector<engine::ExtentRef> wide_extents;
        wide.reserve(WIDE_SEGMENTS);
        wide_extents.reserve(WIDE_SEGMENTS);
        for (std::size_t i = 0; i < WIDE_SEGMENTS; ++i) {
            wide.push_back(make_wide_segment(static_cast<std::uint32_t>(i),
                                             WIDE_KEY_BYTES));
            REQUIRE_FALSE(wide.back().bytes.empty());
            auto extent = writer.append_extent(view_of(wide.back().bytes));
            REQUIRE(extent.has_value());
            wide_extents.push_back(*extent);
        }
        const std::uint64_t wide_sequence = 3;
        for (std::size_t i = 0; i < WIDE_SEGMENTS; ++i) {
            engine::ExtentRefItem item =
                make_extent_ref(wide_extents[i], wide[i], small_copy);
            item.sequence = wide_sequence;
            writer.add(std::move(item));
        }
        REQUIRE(writer.commit().has_value());

        const SegmentData last = make_segment(3, 4);
        const engine::ExtentRef last_extent =
            add_segment(writer, last, other_copy, 4);

        REQUIRE(writer.close().has_value());

        auto reader = open_file(path);
        const dstd::Vector<ClosedRun> runs = closed_runs(*reader);

        const std::size_t wide_entry_bytes = 52 + 2 * (2 + WIDE_KEY_BYTES);
        REQUIRE(WIDE_SEGMENTS * wide_entry_bytes >
                store::engine::SEGMENT_BLOCK_BYTES);

        const auto handle_of = [&runs](std::uint32_t copy_id,
                                       std::uint64_t sequence) {
            for (const ClosedRun& run : runs) {
                if (run.copy_id == copy_id && run.sequence == sequence) {
                    return run.handle;
                }
            }
            FAIL("no run of copy " << copy_id << " of commit " << sequence);
            return store::engine::BlockHandle{};
        };
        const store::engine::BlockHandle small_first = handle_of(small_copy, 1);
        const store::engine::BlockHandle small_second =
            handle_of(small_copy, 2);
        const store::engine::BlockHandle wide_handle =
            handle_of(small_copy, wide_sequence);
        const store::engine::BlockHandle other_handle =
            handle_of(other_copy, 4);
        CHECK(small_first.offset == small_second.offset);
        CHECK(small_first.offset != wide_handle.offset);
        CHECK(other_handle.offset != small_first.offset);
        CHECK(other_handle.offset != wide_handle.offset);

        const SegmentBlockView small_block =
            read_segment_block(*reader, small_first);
        REQUIRE(small_block.entries.size() == 2);
        CHECK(small_block.entries[0].sequence == 1);
        CHECK(small_block.entries[1].sequence == 2);
        CHECK(small_block.entries[0].extent_offset == first_extent.offset);
        CHECK(small_block.entries[0].extent_size == first_extent.length);
        CHECK(small_block.entries[0].extent_crc == first_extent.crc);
        CHECK(small_block.entries[0].offset_in_extent == 0);
        CHECK(small_block.entries[0].length == first.bytes.size());
        CHECK(small_block.entries[0].entry_count == first.entry_count);
        CHECK(
            small_block.entries[0].first_key ==
            dstd::String(reinterpret_cast<const char*>(first.first_key.data()),
                         first.first_key.size()));

        const SegmentBlockView wide_block =
            read_segment_block(*reader, wide_handle);
        REQUIRE(wide_block.entries.size() == WIDE_SEGMENTS);
        CHECK(wide_block.raw_bytes > store::engine::SEGMENT_BLOCK_BYTES);
        for (std::size_t i = 0; i < wide_block.entries.size(); ++i) {
            CHECK(wide_block.entries[i].sequence == wide_sequence);
            CHECK(wide_block.entries[i].extent_offset ==
                  wide_extents[i].offset);
            CHECK(wide_block.entries[i].length == wide[i].bytes.size());
        }

        const SegmentBlockView other_block =
            read_segment_block(*reader, other_handle);
        REQUIRE(other_block.entries.size() == 1);
        CHECK(other_block.entries[0].sequence == 4);
        CHECK(other_block.entries[0].extent_offset == last_extent.offset);
        CHECK(other_block.handle.length < store::engine::SEGMENT_BLOCK_BYTES);
    }

    TEST_CASE("a space report accounts for every byte of a closed file") {
        dftu_utils_test::ScopedTestDir temp("dftu_store_file");
        const dstd::Path path = temp.file("space.dfs");
        constexpr std::size_t SPACE_EXTENT_SIZE = std::size_t{1} << 20;
        auto created = engine::DataFileWriter::create(
            dstd::Path(path), SPACE_EXTENT_SIZE, "host.example", "rank-0");
        REQUIRE(created.has_value());
        auto& writer = *created;

        engine::NamespaceItem fold_namespace = make_namespace(3);
        fold_namespace.fold_kind =
            static_cast<std::uint8_t>(store::FoldKind::SumI64);
        writer.add(make_namespace(1));
        writer.add(make_namespace(2));
        writer.add(fold_namespace);
        for (std::uint32_t id = 1; id <= 3; ++id) writer.add(make_scope(id));
        for (std::uint32_t id = 1; id <= 3; ++id) {
            writer.add(make_copy(id, id, id));
        }
        writer.add(make_copy(4, 1, 1));

        const auto segment_entry =
            [](std::uint32_t copy_id, std::uint32_t offset,
               const SegmentData& segment, std::uint64_t ordinal) {
                engine::ExtentSegment entry;
                entry.copy_id = copy_id;
                entry.offset_in_extent = offset;
                entry.length = static_cast<std::uint32_t>(segment.bytes.size());
                entry.entry_count = segment.entry_count;
                entry.ordinal = ordinal;
                entry.first_key = segment.first_key;
                entry.last_key = segment.last_key;
                return entry;
            };
        const auto extent_item = [](const engine::ExtentRef& extent,
                                    std::uint64_t sequence) {
            engine::ExtentRefItem item;
            item.offset = extent.offset;
            item.length = extent.length;
            item.crc = extent.crc;
            item.sequence = sequence;
            return item;
        };

        constexpr std::uint64_t COMMITS = 6;
        dstd::Vector<engine::ExtentRef> written;
        std::uint64_t raw_written = 0;
        for (std::uint64_t sequence = 1; sequence <= COMMITS; ++sequence) {
            const SegmentData left =
                make_segment(static_cast<std::uint32_t>(sequence), 4);
            const SegmentData right =
                make_segment(static_cast<std::uint32_t>(sequence) + 100, 3);
            const SegmentData folded =
                make_segment(static_cast<std::uint32_t>(sequence) + 200, 2);
            REQUIRE_FALSE(left.bytes.empty());
            REQUIRE_FALSE(right.bytes.empty());
            REQUIRE_FALSE(folded.bytes.empty());

            dstd::Vector<std::uint8_t> packed = left.bytes;
            while (packed.size() % store::engine::SEGMENT_ALIGN != 0) {
                packed.push_back(0);
            }
            const std::uint32_t right_at =
                static_cast<std::uint32_t>(packed.size());
            packed.insert(packed.end(), right.bytes.begin(), right.bytes.end());
            auto packed_extent = writer.append_extent(view_of(packed));
            REQUIRE(packed_extent.has_value());
            auto folded_extent = writer.append_extent(view_of(folded.bytes));
            REQUIRE(folded_extent.has_value());
            raw_written += packed.size() + folded.bytes.size();
            written.push_back(*packed_extent);
            written.push_back(*folded_extent);

            engine::ExtentRefItem packed_item =
                extent_item(*packed_extent, sequence);
            packed_item.segments.push_back(segment_entry(1, 0, left, sequence));
            packed_item.segments.push_back(
                segment_entry(2, right_at, right, sequence));
            writer.add(std::move(packed_item));

            engine::ExtentRefItem folded_item =
                extent_item(*folded_extent, sequence);
            folded_item.segments.push_back(
                segment_entry(3, 0, folded, sequence));
            writer.add(std::move(folded_item));
            REQUIRE(writer.commit().has_value());
        }

        engine::SegmentBuilder large;
        const dstd::String large_key = "large-key";
        const dstd::String large_value(300U * 1024U, 'x');
        large.add(view_of(large_key), view_of(large_value));
        auto large_bytes = large.seal(nullptr, nullptr, nullptr);
        REQUIRE(large_bytes.has_value());
        SegmentData large_segment;
        large_segment.bytes = std::move(*large_bytes);
        large_segment.entry_count = large.entry_count();
        large_segment.first_key = bytes_of(large.first_key());
        large_segment.last_key = bytes_of(large.last_key());
        auto large_extent = writer.append_extent(view_of(large_segment.bytes));
        REQUIRE(large_extent.has_value());
        raw_written += large_segment.bytes.size();
        written.push_back(*large_extent);
        engine::ExtentRefItem large_item =
            extent_item(*large_extent, COMMITS + 1);
        large_item.segments.push_back(
            segment_entry(4, 0, large_segment, COMMITS + 1));
        writer.add(std::move(large_item));
        REQUIRE(writer.commit().has_value());
        REQUIRE(writer.close().has_value());

        constexpr std::uint64_t EXPECTED_COMMITS = COMMITS + 1;
        constexpr std::uint64_t EXPECTED_SEGMENT_ENTRIES = 3 * COMMITS + 1;

        auto report = store::engine::space_report(path);
        REQUIRE(report.has_value());
        const store::engine::SpaceReport& space = *report;
        CHECK(space.file_bytes == dstd::fs::file_size(path).value());
        CHECK(space.header_bytes == store::engine::FILE_HEADER_BYTES);
        CHECK(space.header_bytes + space.extent_bytes + space.record_bytes +
                  space.gap_bytes + space.segment_block_bytes +
                  space.items_block_bytes + space.directory_leaf_bytes +
                  space.directory_separator_bytes + space.footer_bytes +
                  space.dict_bytes ==
              space.file_bytes);

        auto opened = open_file(path);
        const engine::FileIndex& index = opened->index();
        REQUIRE(index.tail.has_value());
        REQUIRE(written.size() == index.tail->extent_count);

        std::uint64_t extents = 0;
        std::uint64_t extent_bytes = 0;
        std::uint64_t table_bytes = 0;
        std::uint64_t pages = 0;
        std::uint64_t page_bytes = 0;
        std::uint64_t page_raw_bytes = 0;
        std::uint64_t compressed = 0;
        for (const engine::ExtentRef& ref : written) {
            auto stored = opened->read_extent(ref);
            REQUIRE(stored.has_value());
            auto view = store::engine::ExtentPages::open(view_of(*stored));
            REQUIRE(view.has_value());
            ++extents;
            extent_bytes += ref.length;
            table_bytes +=
                store::engine::ExtentPages::table_size(view_of(*stored)) -
                store::engine::EXTENT_HEADER_BYTES;
            pages += view->size();
            page_raw_bytes += view->raw_size();
            for (std::size_t page = 0; page < view->size(); ++page) {
                page_bytes += view->entry(page).stored_size;
                if (view->entry(page).codec == store::PageCodec::Zstd) {
                    ++compressed;
                }
            }
        }
        CHECK(space.extents == extents);
        CHECK(space.extent_bytes == extent_bytes);
        CHECK(space.extent_page_table_bytes == table_bytes);
        CHECK(space.pages == pages);
        CHECK(space.page_bytes == page_bytes);
        CHECK(space.page_raw_bytes == page_raw_bytes);
        CHECK(space.page_raw_bytes == raw_written);
        CHECK(space.pages_compressed == compressed);
        CHECK(space.pages_compressed > 0);
        CHECK(space.extent_bytes % store::engine::EXTENT_ALIGN_BYTES == 0);
        CHECK(space.extent_bytes ==
              store::engine::EXTENT_HEADER_BYTES * space.extents +
                  space.extent_page_table_bytes + space.page_bytes +
                  space.extent_padding_bytes);

        const dstd::Vector<ClosedRun> runs = closed_runs(*opened);
        CHECK(space.segment_entries == EXPECTED_SEGMENT_ENTRIES);
        CHECK(space.segment_entries == runs.size());
        CHECK(space.segment_key_bytes > 0);
        CHECK(space.segment_block_bytes > 0);
        CHECK(space.items_block_bytes == index.tail->items.length);
        CHECK(space.filter_bytes == index.tail->scope_filter.size());
        CHECK(space.directory_entries == 3);
        CHECK(space.directory_leaf_bytes > 0);
        CHECK(space.directory_separator_bytes == 0);
        CHECK(space.directory_key_bytes > 0);
        CHECK(space.directory_commit_key_bytes > 0);
        CHECK(space.record_bytes ==
              EXPECTED_COMMITS * store::engine::FILE_HEADER_BYTES);
        CHECK(space.commits == EXPECTED_COMMITS);
        CHECK(space.copies == 4);
        CHECK(space.copies == index.copies.size());
        CHECK(space.footer_bytes > store::engine::FILE_TRAILER_BYTES);

        // The only gaps are the fills before each record and the footer, which
        // start on FILE_HEADER_BYTES.
        CHECK(space.gap_bytes <
              (EXPECTED_COMMITS + 1) * store::engine::FILE_HEADER_BYTES);
    }

    TEST_CASE("a space report reads every leaf of a directory") {
        dftu_utils_test::ScopedTestDir temp("dftu_store_file");
        const dstd::Path path = temp.file("space_leaves.dfs");
        auto created = create_file(path);
        auto& writer = *created;

        constexpr std::uint32_t ENTRIES = 300;
        static_assert(ENTRIES > store::engine::DIRECTORY_BLOCK_ENTRIES);
        for (std::uint32_t id = 1; id <= ENTRIES; ++id) {
            writer.add(make_namespace(id));
            writer.add(make_scope(id));
            writer.add(make_copy(id, id, id));
        }
        REQUIRE(writer.commit().has_value());
        REQUIRE(writer.close().has_value());

        auto opened = open_file(path);
        auto top = store::engine::SlotTable::open(
            view_of(opened->index().tail->top_table));
        REQUIRE(top.has_value());
        CHECK(top->size() == 2);

        auto report = store::engine::space_report(dstd::Path(path));
        REQUIRE(report.has_value());
        const store::engine::SpaceReport& space = *report;
        CHECK(space.file_bytes == dstd::fs::file_size(path).value());
        CHECK(space.extents == 0);
        CHECK(space.extent_bytes == 0);
        CHECK(space.pages == 0);
        CHECK(space.segment_entries == 0);
        CHECK(space.directory_entries == ENTRIES);
        CHECK(space.directory_leaf_bytes > 0);
        CHECK(space.directory_separator_bytes == 0);
        CHECK(space.directory_key_bytes > 0);
        CHECK(space.commits == 1);
        CHECK(space.copies == ENTRIES);
        CHECK(space.header_bytes + space.extent_bytes + space.record_bytes +
                  space.gap_bytes + space.segment_block_bytes +
                  space.items_block_bytes + space.directory_leaf_bytes +
                  space.directory_separator_bytes + space.footer_bytes +
                  space.dict_bytes ==
              space.file_bytes);
    }

    TEST_CASE("a space report refuses a file that is not closed") {
        dftu_utils_test::ScopedTestDir temp("dftu_store_file");
        const dstd::Path path = temp.file("space_open.dfs");
        auto created = create_file(path);
        auto& writer = *created;
        const SegmentData segment = make_segment(1, 2);
        REQUIRE_FALSE(segment.bytes.empty());
        auto extent = writer.append_extent(view_of(segment.bytes));
        REQUIRE(extent.has_value());
        writer.add(make_namespace(1));
        writer.add(make_scope(1));
        writer.add(make_copy(1, 1, 1));
        writer.add(make_extent_ref(*extent, segment, 1));
        REQUIRE(writer.commit().has_value());

        auto report = store::engine::space_report(dstd::Path(path));
        REQUIRE_FALSE(report.has_value());
        CHECK(report.error().is(dstd::Condition::Parse));
    }

    TEST_CASE("direct reads return the bytes of cached reads") {
        dftu_utils_test::ScopedTestDir temp("dftu_store_file");
        const dstd::Path path = temp.file("direct.dfs");
        auto created = create_file(path);
        engine::FileIndex expected;
        dstd::Vector<engine::ExtentRef> extents;
        add_five_commits(*created, expected, 5, &extents);
        // Incompressible and over two direct chunks, so one read takes
        // several windows.
        std::mt19937_64 random(7);
        dstd::Vector<std::uint8_t> noise(2 * engine::DIRECT_READ_CHUNK_BYTES +
                                         123);
        for (std::uint8_t& byte : noise)
            byte = static_cast<std::uint8_t>(random());
        REQUIRE(created->append_big(view_of(noise)).has_value());
        REQUIRE(created->close().has_value());
        const dstd::Vector<std::uint8_t> file = read_file(path);

        DirectReadsEnv direct("1");
#if DFTRACER_UTILS_TEST_PROBES
        const std::uint64_t direct_before = engine::g_direct_reads.load();
        const std::uint64_t fallback_before = engine::g_direct_fallbacks.load();
#endif
        auto reader = open_file(path);
        const std::size_t size = file.size();
        const dstd::Pair<std::uint64_t, std::size_t> ranges[] = {
            {0, 1},
            {7, 4096},
            {4095, 2},
            {4096, 4096},
            {12345, engine::DIRECT_READ_CHUNK_BYTES + 77},
            {size - 5, 5},
            {1, size - 1}};
        for (const auto& [offset, length] : ranges) {
            dstd::RawBuffer<std::uint8_t> out;
            REQUIRE(
                reader->read_range(offset, length, out, nullptr).has_value());
            REQUIRE(out.size() == length);
            CHECK(std::memcmp(out.data(), file.data() + offset, length) == 0);
        }
        dstd::RawBuffer<std::uint8_t> past;
        CHECK_FALSE(
            reader->read_range(size - 5, 10, past, nullptr).has_value());

        dstd::Vector<dstd::Vector<std::uint8_t>> stored(extents.size());
        dstd::Vector<std::uint8_t> bad(extents.size(), 0);
        dstd::Vector<engine::ExtentTarget> targets;
        for (std::size_t i = 0; i < extents.size(); ++i) {
            targets.push_back({&stored[i], &bad[i]});
            auto one = reader->read_extent(extents[i]);
            REQUIRE(one.has_value());
            CHECK(std::memcmp(one->data(), file.data() + extents[i].offset,
                              extents[i].length) == 0);
        }
        REQUIRE(reader
                    ->read_extents(dstd::Span<const engine::ExtentRef>(
                                       extents.data(), extents.size()),
                                   dstd::Span<const engine::ExtentTarget>(
                                       targets.data(), targets.size()))
                    .has_value());
        for (std::size_t i = 0; i < extents.size(); ++i) {
            CHECK(bad[i] == 0);
            CHECK(stored[i].size() == extents[i].length);
        }
#if DFTRACER_UTILS_TEST_PROBES
        const bool went_direct = engine::g_direct_reads.load() > direct_before;
        const bool fell_back =
            engine::g_direct_fallbacks.load() > fallback_before;
        MESSAGE("direct reads ran: ", went_direct, ", fell back: ", fell_back);
#if defined(__APPLE__)
        CHECK(went_direct);
#else
        CHECK((went_direct || fell_back));
#endif
#endif
    }

    TEST_CASE("a file still written reads through the page cache") {
        dftu_utils_test::ScopedTestDir temp("dftu_store_file");
        const dstd::Path path = temp.file("live.dfs");
        auto created = create_file(path);
        engine::FileIndex expected;
        dstd::Vector<engine::ExtentRef> extents;
        add_five_commit(*created, expected, 1, &extents);

        DirectReadsEnv direct("1");
#if DFTRACER_UTILS_TEST_PROBES
        const std::uint64_t direct_before = engine::g_direct_reads.load();
#endif
        auto reader = open_file(path);
        REQUIRE_FALSE(reader->index().closed);
        for (const engine::ExtentRef& extent : extents)
            CHECK(reader->read_extent(extent).has_value());
#if DFTRACER_UTILS_TEST_PROBES
        CHECK(engine::g_direct_reads.load() == direct_before);
#endif
        REQUIRE(created->close().has_value());
    }

    TEST_CASE("a direct reads value that is not a number is refused") {
        dftu_utils_test::ScopedTestDir temp("dftu_store_file");
        const dstd::Path path = temp.file("refused.dfs");
        auto created = create_file(path);
        engine::FileIndex expected;
        add_five_commit(*created, expected, 1, nullptr);
        REQUIRE(created->close().has_value());

        DirectReadsEnv direct("yes");
        auto reader = engine::DataFileReader::open(dstd::Path(path));
        REQUIRE_FALSE(reader.has_value());
        CHECK(reader.error().is(dstd::Condition::InvalidArgument));
    }
}
