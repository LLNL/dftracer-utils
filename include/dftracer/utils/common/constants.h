// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_COMMON_CONSTANTS_H
#define DFTRACER_UTILS_COMMON_CONSTANTS_H

#ifdef __cplusplus
#include <dftracer/utils/memory/detail/constants.h>

#include <cstddef>
#include <cstdint>

namespace dftracer::utils::common::constants {

/// Finished tasks a runtime keeps for progress.
inline constexpr std::size_t TASK_HISTORY_LIMIT = 1024;
/// Directory that holds every spill file; when unset or empty, a writable
/// node-local disk mount, else the system temp directory (spill_dir()).
inline constexpr const char* SPILL_DIR_ENV = "DFTRACER_UTILS_SPILL_DIR";
/// "off" or "0" stores spilled morsels raw, "on", "1" or "zstd" compresses each
/// one with zstd level 1 (stored raw when that does not shrink it), and unset,
/// "auto" or any other value compresses only when the spill file is on a
/// network file system, where the bytes written cost more than the
/// compression.
inline constexpr const char* SPILL_COMPRESS_ENV =
    "DFTRACER_UTILS_SPILL_COMPRESS";
/// Directories, separated as in PATH (':', and ';' on Windows), searched for
/// time zone files after the list the host set and before TZDIR and the system
/// directories. A zone name is a path below one of them, such as
/// "America/New_York".
inline constexpr const char* TZDIR_ENV = "DFTRACER_UTILS_TZDIR";

namespace dataframe {
/// The rows of one batch of a DataFrame Arrow stream, and of a scan handed no
/// batch size of its own.
inline constexpr std::int64_t BATCH_SIZE = 65536;
}  // namespace dataframe

namespace plugins {
/// The plugins every tool, the Python extension and the server load once, at
/// the first call that reads a trace: shared-library paths separated by ':'.
/// An empty item is skipped, a path that does not load is an error that names
/// it, and a path named twice loads once.
inline constexpr const char* PLUGINS_ENV = "DFTRACER_UTILS_PLUGINS";
/// "0", "false", "off" or "no" checks nothing; any other value makes the host
/// validate every frame and column a plugin hands back, and fail the run
/// naming the plugin, the callback and the broken rule.
inline constexpr const char* CHECK_ENV = "DFTRACER_UTILS_PLUGIN_CHECK";
/// What a channel declaration that leaves a field out gets.
inline constexpr std::uint32_t CHANNEL_DEFAULT_CREDITS = 16;
inline constexpr std::uint32_t CHANNEL_DEFAULT_MAX_MSG_BYTES = 65536;
/// The most bytes the batch-scoped ports of one scan worker hold at once.
inline constexpr std::size_t PORT_BATCH_BYTES = std::size_t{16} << 20;
/// The longest value of a latest port or a phase contribution.
inline constexpr std::uint32_t PORT_VALUE_MAX_BYTES = std::uint32_t{1} << 20;
}  // namespace plugins

/// The memory library reads the backend, decay, debug and exit check before its
/// first allocation, so it owns those names. Byte values take a number or a
/// unit such as "512MB".
namespace memory_settings {
using memory::detail::constants::BUDGET_ENV;
using memory::detail::constants::DEBUG_ENV;
using memory::detail::constants::DECAY_MS_ENV;
using memory::detail::constants::DEFAULT_BUDGET_BYTES;
using memory::detail::constants::DEFAULT_DEBUG;
using memory::detail::constants::DEFAULT_DECAY_MS;
using memory::detail::constants::DEFAULT_EXIT_CHECK;
using memory::detail::constants::DEFAULT_HARD_LIMIT_BYTES;
using memory::detail::constants::EXIT_CHECK_ENV;
using memory::detail::constants::HARD_LIMIT_ENV;
using memory::detail::constants::LIMIT_HEADROOM_ENV;
using memory::detail::constants::LIMIT_HEADROOM_MIN_BYTES;
using memory::detail::constants::LIMIT_HEADROOM_PERCENT;
using memory::detail::constants::MEMORY_BACKEND_ENV;
using memory::detail::constants::SPILL_HEADROOM_ENV;
using memory::detail::constants::SPILL_HEADROOM_MIN_BYTES;
using memory::detail::constants::SPILL_HEADROOM_PERCENT;
inline constexpr const char* REPORT_ENV = "DFTRACER_UTILS_MEMORY_REPORT";
inline constexpr bool DEFAULT_REPORT = false;
}  // namespace memory_settings

namespace jcc_kernel_settings {
/// plain, jcc or auto. jcc is the hot kernels (string match, trace prefilter)
/// built with branch padding against the Intel JCC erratum; auto picks it on
/// an affected CPU.
inline constexpr const char* KERNELS_ENV = "DFTRACER_UTILS_JCC_KERNELS";
inline constexpr const char* DEFAULT_KERNELS = "auto";
}  // namespace jcc_kernel_settings

namespace io_settings {
/// auto, io_uring, epoll, kqueue or threadpool.
inline constexpr const char* BACKEND_ENV = "DFTRACER_UTILS_IO_BACKEND";
/// Above 0, io_uring asks for SQPOLL with this idle time in milliseconds.
inline constexpr const char* SQPOLL_IDLE_ENV =
    "DFTRACER_UTILS_IO_URING_SQPOLL_IDLE_MS";
inline constexpr std::uint64_t DEFAULT_SQPOLL_IDLE_MS = 0;
}  // namespace io_settings

namespace comm_settings {
/// local, mpi or auto: the backend a tool starts its communicator on. The
/// option --comm overrides it.
inline constexpr const char* COMM_ENV = "DFTRACER_UTILS_COMM";
/// A directory that holds the MPI backend library. When set, it is the only
/// place searched.
inline constexpr const char* COMM_PATH_ENV = "DFTRACER_UTILS_COMM_PATH";
/// A directory: when set, each rank writes one DFTracer event file there with
/// one event per communicator call. Read once at communicator start; off when
/// unset or empty.
inline constexpr const char* COMM_TRACE_ENV = "DFTRACER_UTILS_COMM_TRACE";
/// The size at which a rank's trace buffer is appended to its file.
inline constexpr std::size_t COMM_TRACE_FLUSH_BYTES = std::size_t{1} << 20;
/// The most bytes one MPI message of the MPI backend carries; a longer payload
/// goes in several. The default is the largest size that fits an int count.
inline constexpr const char* MPI_CHUNK_BYTES_ENV =
    "DFTRACER_UTILS_COMM_MPI_CHUNK_BYTES";
inline constexpr std::uint64_t MPI_CHUNK_BYTES = std::uint64_t{1} << 30;
/// How long a stopping MPI context waits for native requests that no peer
/// matched before it ends the job.
inline constexpr std::uint64_t MPI_NATIVE_DRAIN_MS = 1000;
/// Test builds only: milliseconds a thread that made a communicator waits
/// after it handed the result on, before it lets go of what it holds.
inline constexpr const char* MPI_TEST_CREATE_LINGER_MS_ENV =
    "DFTRACER_UTILS_COMM_MPI_TEST_CREATE_LINGER_MS";
/// How long a deadline waits for the members to say whether they reached the
/// call that timed out.
inline constexpr std::uint64_t MPI_ARRIVAL_PROBE_MS = 200;
/// A pull or push of at most this many bytes between processes moves in one
/// message with no credit; a larger one is driven by its receiver in ranges.
inline constexpr std::uint64_t BULK_EAGER_BYTES = std::uint64_t{64} << 10;
/// The most bytes one range of a bulk transfer between processes asks for.
inline constexpr std::uint64_t BULK_RANGE_BYTES = std::uint64_t{8} << 20;
/// The bytes a process lets one peer have in flight toward it, as a share of
/// the memory budget divided by the peers, kept between the two bounds.
inline constexpr std::uint64_t BULK_CREDIT_BUDGET_PERCENT = 5;
inline constexpr std::uint64_t BULK_MIN_CREDIT_BYTES = std::uint64_t{16} << 20;
inline constexpr std::uint64_t BULK_MAX_CREDIT_BYTES = std::uint64_t{512} << 20;
}  // namespace comm_settings

namespace executor_settings {
/// Seconds without progress before the executor reports a stall, for a tool
/// that runs one long task. The executor's own default is 10.
inline constexpr std::uint32_t TOOL_DEADLOCK_TIMEOUT_SECONDS = 600;
}  // namespace executor_settings

namespace store {
/// Store::pack merges closed data files below this size.
inline constexpr std::uint64_t STORE_PACK_SMALL_FILE_BYTES =
    std::uint64_t{64} * 1024 * 1024;
/// Store::pack rewrites a larger closed file once this share of it is dead.
inline constexpr double STORE_PACK_DEAD_RATIO = 0.5;
/// Store::pack keeps a replaced file this long, for snapshots that still read
/// it.
inline constexpr std::uint64_t STORE_PACK_KEEP_SECONDS = 3600;
/// The raw bytes of a data extent of a new index store file. A Lustre file
/// takes its largest stripe size, capped at STORE_MAX_EXTENT_BYTES, and
/// anything else STORE_DEFAULT_EXTENT_BYTES. STORE_EXTENT_BYTES_ENV overrides
/// both and must be a multiple of 4096 between STORE_MIN_EXTENT_BYTES and
/// STORE_MAX_EXTENT_BYTES.
inline constexpr const char* STORE_EXTENT_BYTES_ENV =
    "DFTRACER_UTILS_STORE_EXTENT_BYTES";
inline constexpr std::uint32_t STORE_DEFAULT_EXTENT_BYTES = std::uint32_t{1}
                                                            << 20;
inline constexpr std::uint32_t STORE_MIN_EXTENT_BYTES = 4096;
inline constexpr std::uint32_t STORE_MAX_EXTENT_BYTES = std::uint32_t{16} << 20;
/// 1 reads the closed data files of a store past the operating system's page
/// cache (O_DIRECT on Linux, F_NOCACHE on macOS); 0, the default, reads
/// through it. A file system that refuses direct reads gets cached reads.
/// 1 says that one process writes the store, so a file system without flock
/// may hold it. The publish lock then orders the threads of that process
/// only.
inline constexpr const char* STORE_SINGLE_WRITER_ENV =
    "DFTRACER_UTILS_STORE_SINGLE_WRITER";
/// The lock file of a store directory that every visible change holds.
inline constexpr const char* STORE_PUBLISH_LOCK_NAME = ".publish.lock";
inline constexpr const char* STORE_DIRECT_READS_ENV =
    "DFTRACER_UTILS_STORE_DIRECT_READS";
/// The most bytes of decoded pages one store snapshot keeps for its queries.
/// STORE_PAGE_CACHE_BYTES_ENV overrides it with a plain number of bytes.
inline constexpr const char* STORE_PAGE_CACHE_BYTES_ENV =
    "DFTRACER_UTILS_STORE_PAGE_CACHE_BYTES";
inline constexpr std::size_t STORE_DEFAULT_PAGE_CACHE_BYTES = std::size_t{64}
                                                              << 20;
}  // namespace store

/// The server's stored caches.
namespace server {
/// The most bytes of stored viz responses one trace folder keeps in the index
/// store under `server.viz_result`. A folder that would pass it drops its
/// stored responses and starts again. VIZ_RESULT_STORE_BYTES_ENV overrides it
/// with a plain number of bytes.
inline constexpr const char* VIZ_RESULT_STORE_BYTES_ENV =
    "DFTRACER_UTILS_VIZ_RESULT_STORE_BYTES";
inline constexpr std::uint64_t VIZ_RESULT_DEFAULT_STORE_BYTES =
    std::uint64_t{64} << 20;
}  // namespace server

/// What a file in flight and each piece parsed at once reserve from the memory
/// budget, in bytes held per byte of plaintext. Set from the manager's peak on
/// traces of 1 to 30 MiB compressed.
namespace file_admission {
/// The intern, folds, driver and queues of a file.
inline constexpr std::uint64_t FIXED_BYTES = std::uint64_t{2} << 20;
/// A piece holds its plaintext and its decoded events.
inline constexpr std::uint64_t PIECE_BYTES_PER_PLAINTEXT_BYTE = 3;
/// A trace file inflates to about this many times its size.
inline constexpr std::uint64_t PLAINTEXT_PER_COMPRESSED_BYTE = 16;
/// State that grows with the file and can go to disk: ELASTIC_PERCENT of the
/// plaintext, at least MIN_ELASTIC_BYTES and at most 1 / ELASTIC_POOL_DIVISOR
/// of the pool.
inline constexpr std::uint64_t ELASTIC_PERCENT = 150;
inline constexpr std::uint64_t MIN_ELASTIC_BYTES = std::uint64_t{4} << 20;
inline constexpr std::uint64_t ELASTIC_POOL_DIVISOR = 4;
/// Share of the plaintext the aggregation tier holds per file until it is
/// written.
inline constexpr std::uint64_t AGG_PERCENT = 8;
/// The sinks of the workers take at most 1 / SINK_BUDGET_DIVISOR of a budget,
/// each at least MIN_SINK_BYTES; a smaller budget runs fewer workers.
inline constexpr std::uint64_t SINK_BUDGET_DIVISOR = 2;
inline constexpr std::uint64_t MIN_SINK_BYTES = std::uint64_t{8} << 20;
/// 1 / UNTRACKED_DIVISOR of a budget is left for the runtime, the index
/// database and memory the allocator keeps after it is freed.
inline constexpr std::uint64_t UNTRACKED_DIVISOR = 8;
/// A file holds at most all but 1 / PIECE_ROOM_DIVISOR of the budget, so the
/// pieces of a larger file still find room.
inline constexpr std::uint64_t PIECE_ROOM_DIVISOR = 4;
/// The smallest spill run. A run doubles every SPILL_RUNS_PER_DOUBLING runs, up
/// to 2^MAX_SPILL_DOUBLINGS times that, so a tier of up to MAX_SPILL_TIER_BYTES
/// stays within MAX_SPILL_RUNS.
inline constexpr std::uint64_t MIN_SPILL_RUN_BYTES = std::uint64_t{4} << 20;
/// A spilling file's first run and its encode window are 1 /
/// SPILL_WINDOW_DIVISOR of its spillable bytes, at least MIN_SPILL_RUN_BYTES.
inline constexpr std::uint64_t SPILL_WINDOW_DIVISOR = 4;
/// A file's value table turns at the next checkpoint once it holds 1 /
/// VALUE_TABLE_DIVISOR of the file's cap, at least one parse piece.
inline constexpr std::uint64_t VALUE_TABLE_DIVISOR = 16;
/// A file that parses one piece at a time turns its value table by this many
/// parse pieces: a larger table costs more fresh memory than its interning
/// saves.
inline constexpr std::uint64_t VALUE_TABLE_ALONE_PIECES = 4;
inline constexpr std::size_t SPILL_RUNS_PER_DOUBLING = 16;
inline constexpr std::size_t MAX_SPILL_DOUBLINGS = 6;
inline constexpr std::uint64_t MAX_SPILL_TIER_BYTES = std::uint64_t{4} << 30;
inline constexpr std::size_t MAX_SPILL_RUNS = 128;
/// The encoded chunk records of one file's tier on their way into its build,
/// when the build does not spill. A spilling build holds 1 /
/// SPILL_WINDOW_DIVISOR of its share, at least MIN_SPILL_RUN_BYTES.
inline constexpr std::uint64_t ENCODE_WINDOW_BYTES = std::uint64_t{64} << 20;
/// The key bytes of the postings or paths a file's last write puts between two
/// checks of whether its build's batches are due to stage. A longer key goes
/// alone.
inline constexpr std::uint64_t FINAL_WRITE_STEP_BYTES = std::uint64_t{256}
                                                        << 10;
/// A file's cap lifts by at least this many bytes past what it needs, so a
/// file that grows lifts few times.
inline constexpr std::uint64_t CHARGE_STEP_BYTES = std::uint64_t{64} << 10;
/// The slots of a closed chunk an aggregation fold keeps, emptied, for the
/// next chunk, at most. Past it, or when the file is past its mark, the fold
/// frees them. Kept slots hold no more than the closed chunk used, so they
/// raise no peak.
inline constexpr std::uint64_t AGG_SLOT_REUSE_BYTES = std::uint64_t{512} << 20;
/// An aggregation fold that writes through writes its open slots to disk as a
/// sorted run once their count passes 1 / AGG_SLOT_SHARE_DIVISOR of its file's
/// cap, at least MIN_SPILL_RUN_BYTES, over the size of a slot, doubled as
/// SPILL_RUNS_PER_DOUBLING runs pass. Past its file's mark it writes them once
/// they count MIN_AGG_SPILL_BYTES over that size, doubled the same way.
inline constexpr std::uint64_t AGG_SLOT_SHARE_DIVISOR = 4;
inline constexpr std::uint64_t MIN_AGG_SPILL_BYTES = std::uint64_t{1} << 20;
/// The bytes an aggregation run writes or reads at once.
inline constexpr std::size_t AGG_RUN_IO_BYTES = std::size_t{256} << 10;
/// Parse workers that one inflate worker feeds.
inline constexpr std::size_t INFLATE_PARSERS_PER_WORKER = 4;
/// A file parses pieces at once only while at least 1 / SPAWN_FREE_DIVISOR of
/// the workers have no file.
inline constexpr std::size_t SPAWN_FREE_DIVISOR = 4;
}  // namespace file_admission

namespace indexer {
/// How often, at most, a process that holds a store index checks whether
/// other processes changed it, in milliseconds. 0 checks on every read.
inline constexpr const char* INDEX_STORE_REFRESH_MS_ENV =
    "DFTRACER_UTILS_INDEX_STORE_REFRESH_MS";
inline constexpr std::uint64_t INDEX_STORE_REFRESH_MS = 1000;
/// Compressed bytes of one range of a gzip trace that a worker of the index
/// build inflates. 0 or unset: half the checkpoint size, at least
/// INDEX_RANGE_MIN_BYTES. A range whose worker passes over a member that the
/// range before reads too costs those bytes twice, so a range should be longer
/// than the members of the trace.
inline constexpr const char* INDEX_RANGE_BYTES_ENV =
    "DFTRACER_UTILS_INDEX_RANGE_BYTES";
inline constexpr std::uint64_t INDEX_RANGE_MIN_BYTES = 4 * 1024 * 1024;
static constexpr std::size_t ZLIB_WINDOW_SIZE = 32768;
static constexpr int ZLIB_GZIP_WINDOW_BITS = 31;    ///< 15 + 16 for gzip format
static constexpr int ZLIB_FORMAT_WINDOW_BITS = 15;  ///< zlib format
static constexpr int ZLIB_RAW_WINDOW_BITS = -15;    ///< raw deflate, no header
/// GZIP member magic bytes.
static constexpr unsigned char GZIP_MAGIC_BYTE_0 = 0x1f;
static constexpr unsigned char GZIP_MAGIC_BYTE_1 = 0x8b;
#if defined(__APPLE__)
static constexpr std::size_t INFLATE_BUFFER_SIZE =
    131072;  ///< 128KB (macOS 512KB thread stack)
#else
static constexpr std::size_t INFLATE_BUFFER_SIZE = 262144;  ///< 256KB
#endif
static constexpr std::uint64_t DEFAULT_CHECKPOINT_SIZE =
    32 * 1024 * 1024;  ///< 32MB
inline constexpr const char* EXTENSION = ".dftindex";
/// File names directory discovery lists as input traces, in the syntax of
/// dstd::fs::match_name.
inline constexpr const char* INPUT_FILE_PATTERNS[] = {"*.gz"};
/// Folders discovery does not enter: index data, the default output of
/// dftracer_split and record schema specs, none of which hold input traces,
/// and the staging folders of a table writer (`.<name>.tmp-<id>` and
/// `.<name>.old-<id>`).
inline constexpr const char* SCAN_SKIP_DIRS[] = {
    ".dftindex*", "split", "schemas", ".*.tmp-*", ".*.old-*"};
}  // namespace indexer

namespace reader {
static constexpr std::size_t DEFAULT_BUFFER_SIZE = 65536;  ///< 64KB
static constexpr std::size_t SKIP_BUFFER_SIZE = 131072;    ///< 128KB
static constexpr std::size_t FILE_IO_BUFFER_SIZE =
    262144;  ///< 256KB for file I/O
/// The most nested containers an on-demand walk descends into. A container
/// below it stays under its path as its JSON text. The walks cost up to about
/// 450 bytes of stack a level, and several times more under a sanitizer, while
/// a worker thread has 512 KiB on macOS, so the limit stays well under the
/// 1024 levels the DOM parser accepts.
static constexpr std::size_t MAX_READ_DEPTH = 128;
}  // namespace reader

namespace scan {
/// A scan unit is admitted against the plan's memory budget by
/// UNIT_FIXED_BYTES plus UNIT_BYTES_PER_SPAN_BYTE times its uncompressed span.
/// The fixed part is what a running unit holds whatever its span (read
/// buffers, a batch of parsed events, row builders and their heap pages); the
/// rest grows with the rows the span builds.
static constexpr std::uint64_t UNIT_FIXED_BYTES = std::uint64_t{20} << 20;
static constexpr std::uint64_t UNIT_BYTES_PER_SPAN_BYTE = 1;
/// Bytes a scan reads per batch when its folds all read schema leaves. An
/// event takes a few KiB with its leaves and builds no rows there, so a small
/// batch loses nothing and keeps the events of a worker near 1 MiB.
static constexpr std::size_t SCHEMA_BATCH_BYTES = std::size_t{64} << 10;
/// UNIT_FIXED_BYTES of such a scan: read buffers and small batches, no rows.
static constexpr std::uint64_t SCHEMA_UNIT_FIXED_BYTES = std::uint64_t{4} << 20;
}  // namespace scan

}  // namespace dftracer::utils::common::constants

#else  // C

#include <stddef.h>
#include <stdint.h>

#define DFTRACER_UTILS_ZLIB_WINDOW_SIZE 32768
#define DFTRACER_UTILS_ZLIB_GZIP_WINDOW_BITS 31
#define DFTRACER_UTILS_DEFAULT_CHECKPOINT_SIZE (32 * 1024 * 1024)
#define DFTRACER_UTILS_DEFAULT_BUFFER_SIZE 65536
#define DFTRACER_UTILS_SKIP_BUFFER_SIZE 131072
#define DFTRACER_UTILS_FILE_IO_BUFFER_SIZE 262144
#define DFTRACER_UTILS_INDEX_EXTENSION ".dftindex"

#endif  // __cplusplus

#endif  // DFTRACER_UTILS_COMMON_CONSTANTS_H
