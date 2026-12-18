// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/external_sort.h>
#include <dftracer/utils/common/spill_file.h>
#include <dftracer/utils/common/str_format.h>
#include <dftracer/utils/coro/async_semaphore.h>
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/when_all.h>
#include <dftracer/utils/coro/yield.h>
#include <dftracer/utils/dataframe/sketch.h>
#include <dftracer/utils/domains/workload/genesis/genesis.h>
#include <dftracer/utils/dstd/algorithm.h>
#include <dftracer/utils/dstd/base64.h>
#include <dftracer/utils/dstd/deque.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/transparent_string_hash.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/lines/sources/async_streaming_gz_line_generator.h>
#include <dftracer/utils/json/dom_form.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <dftracer/utils/runtime/io/io.h>
#include <dftracer/utils/trace/schema.h>
#include <fcntl.h>
#include <simdjson.h>
#include <sys/stat.h>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <limits>
#include <mutex>
#include <type_traits>
#include <utility>

namespace dftracer::utils::domains::workload::genesis {

namespace {

using Sketch = dataframe::BasicDDSketch<2048>;
using fileio::lines::sources::async_streaming_gz_lines;

enum class Kind { Delta, Gauge };
enum class Scope { Pid, Host };

struct Series {
    Kind kind = Kind::Delta;
    dstd::Vector<dstd::Pair<std::int64_t, double>> samples;
};

struct Proc {
    dstd::String hhash;
    std::int64_t pid = 0;
    std::int64_t start = -1;
    std::int64_t end = -1;
    bool active = false;
    int set = -1;
    dstd::Vector<dstd::String> papi_names;
    // Non-PAPI counters such as rocp_sdk:::X, without :device=N, because
    // ranks bound to different GPUs see different device numbers.
    dstd::Vector<dstd::String> other_names;
    dstd::Map<dstd::String, Series> papi;
    // The threads with host calls, so a GPU call goes to the lane of its host
    // thread. A rank has few threads, so a scan beats a hash.
    dstd::Vector<std::int64_t> host_tids;
    std::int64_t last_host_tid = -1;

    void add_host_tid(std::int64_t tid) {
        if (tid == last_host_tid) return;
        last_host_tid = tid;
        if (!has_host_tid(tid)) host_tids.push_back(tid);
    }
    bool has_host_tid(std::int64_t tid) const {
        return std::find(host_tids.begin(), host_tids.end(), tid) !=
               host_tids.end();
    }
};

// One call as read from a file; names are ids into the reader's own strings.
struct Call {
    std::int64_t tid;
    std::int64_t host_tid;  // args.tid, or -1
    std::int64_t ts;
    std::int64_t dur;
    std::uint32_t proc;
    std::uint32_t name;
    std::uint32_t cat;
    bool gpu;  // a GPU activity cat, see is_gpu_cat
    std::uint8_t pad[3]{};
};
static_assert(std::has_unique_object_representations_v<Call>);

// One call with group-wide ids and its place in the sorted walk.
struct SortRec {
    std::int64_t lane;
    std::int64_t ts;
    std::int64_t dur;
    std::uint64_t seq;
    std::uint32_t proc;
    std::uint32_t name;
    std::uint32_t cat;
    std::uint8_t group;  // 0: outside its process window, 1: in a lane
    std::uint8_t kind;   // 0: host call, 1: attached (GPU) call
    std::uint8_t pad[2]{};
};
static_assert(std::has_unique_object_representations_v<SortRec>);

// Out-of-window calls come first, in file order. In-window calls follow, lane
// by lane; within a lane a host call precedes an attached call that starts at
// the same time, and longer calls precede shorter ones.
struct SortLess {
    bool operator()(const SortRec& a, const SortRec& b) const {
        if (a.group != b.group) return a.group < b.group;
        if (a.group == 0) return a.seq < b.seq;
        if (a.proc != b.proc) return a.proc < b.proc;
        if (a.lane != b.lane) return a.lane < b.lane;
        if (a.ts != b.ts) return a.ts < b.ts;
        if (a.kind != b.kind) return a.kind < b.kind;
        if (a.dur != b.dur) return a.dur > b.dur;
        return a.seq < b.seq;
    }
};

struct Stats {
    double min = std::numeric_limits<double>::infinity();
    double max = -std::numeric_limits<double>::infinity();
    double sum = 0.0;
    std::uint64_t n = 0;
    Sketch sketch{SKETCH_ACCURACY};

    // The bytes the sketch store grew by, for the caller to charge.
    [[nodiscard]] std::uint64_t add(double v) {
        min = std::min(min, v);
        max = std::max(max, v);
        sum += v;
        ++n;
        const std::size_t before = sketch.store_bins();
        sketch.add(v);
        return (sketch.store_bins() - before) * sizeof(std::uint32_t);
    }

    // Adds `o`; the sketch merge is exact. The bytes the store grew by, for
    // the caller to charge.
    [[nodiscard]] std::uint64_t merge(const Stats& o) {
        min = std::min(min, o.min);
        max = std::max(max, o.max);
        sum += o.sum;
        n += o.n;
        const std::size_t before = sketch.store_bins();
        sketch.merge(o.sketch);
        return (sketch.store_bins() - before) * sizeof(std::uint32_t);
    }

    std::uint64_t store_bytes() const {
        return sketch.store_bins() * sizeof(std::uint32_t);
    }
};

struct CounterAcc {
    Scope scope;
    Kind kind;
    Stats stats;
};

// One record per call path and cat, so a host call and a kernel of the same
// name under the same parent keep their own stats.
struct PathRec {
    static constexpr std::uint32_t NONE = ~std::uint32_t{0};
    dstd::String path;
    std::uint32_t name;
    std::uint32_t cat;
    // The first record of this path, and the next one with another cat.
    std::uint32_t head = NONE;
    std::uint32_t next = NONE;
    std::int64_t depth;
    std::int64_t first_ts = std::numeric_limits<std::int64_t>::max();
    Stats dur;
    dstd::Vector<dstd::UniquePtr<CounterAcc>> counters;
};

// Calls per chunk, and the bytes one open reader holds besides its chunk and
// its decoded gzip member (parser, input buffer, line buffers).
constexpr std::size_t CHUNK_CALLS = 16384;
constexpr std::uint64_t READER_BYTES = 8ULL * 1024 * 1024;
constexpr std::uint64_t CHARGE_STEP = 64ULL * 1024;
constexpr std::uint64_t BORROW_STEP = 256ULL * 1024 * 1024;
constexpr std::uint64_t SERIES_SAMPLE_BYTES =
    sizeof(dstd::Pair<std::int64_t, double>);

struct GroupError {
    common::ErrorCode code = common::ErrorCode::Parse;
    dstd::String file;
    dstd::String reason;
    bool over_budget = false;
};

template <class T>
using GResult = dstd::Expected<T, GroupError>;

dstd::Unexpected<GroupError> fail(
    dstd::StringView file, dstd::StringView reason,
    common::ErrorCode code = common::ErrorCode::Parse) {
    return dstd::Unexpected<GroupError>(
        GroupError{code, dstd::String(file), dstd::String(reason)});
}

dstd::Unexpected<GroupError> fail_from(const dstd::Error& e) {
    return fail("", dstd::String(e.message()), common::errorcode_of(e));
}

// A group's memory is its share of the budget in four equal parts: the calls,
// the sort buffer, the state and the open readers. The group pool has no limit,
// since its children reach it in quanta of 1 MiB and a share of a few MiB
// would refuse them.
struct GroupMem {
    GroupMem(std::uint64_t share_bytes, dstd::StringView name)
        : share(share_bytes),
          pool(memory::detail::current_pool().child(name)),
          calls(part(pool, "calls", share_bytes / 4)),
          state(part(pool, "state", share_bytes / 4)),
          sort_budget(share_bytes / 4) {}

    // False when the pool table is full.
    bool open() const { return pool && calls && state; }

    std::uint64_t share;
    // Declared first, so it closes after its children.
    memory::PoolHandle pool;
    memory::PoolHandle calls;
    memory::PoolHandle state;
    std::uint64_t sort_budget;
    const BorrowFn* borrow = nullptr;

    // Raises the state limit by memory the caller lends, at least
    // BORROW_STEP at a time so the lender is asked rarely; false when it
    // lends nothing.
    bool borrow_state(std::uint64_t need) {
        if (!borrow || !*borrow) return false;
        const std::uint64_t ask = std::max(need, BORROW_STEP);
        std::uint64_t got = (*borrow)(ask);
        if (got == 0 && ask > need) got = (*borrow)(need);
        if (got == 0) return false;
        memory::detail::PoolAccess::raise_limit(*state, got);
        return true;
    }

    std::uint64_t spilled_bytes() const { return file_ ? file_->size() : 0; }

    GResult<common::SpillFile*> spill_file() {
        std::lock_guard<std::mutex> lock(mu_);
        if (!file_) {
            auto created = common::SpillFile::create();
            if (!created) return fail_from(created.error());
            file_ = std::move(*created);
        }
        return file_.get();
    }

    GroupError budget_error(dstd::StringView what) const {
        return GroupError{
            common::ErrorCode::InvalidArgument, "",
            dstd::fmt<
                "memory budget exceeded by {} (the share of this run group is "
                "{} bytes); raise --memory-budget">(what, share),
            true};
    }

    dstd::Unexpected<GroupError> over_budget(dstd::StringView what) const {
        return dstd::Unexpected<GroupError>(budget_error(what));
    }

   private:
    // A limit of zero means none, so a zero part still gets one byte.
    static memory::PoolHandle part(const memory::PoolHandle& group,
                                   dstd::StringView name, std::uint64_t bytes) {
        if (!group) return {};
        return group->child(name, memory::PoolKind::Scratch,
                            memory::Limits{std::max<std::uint64_t>(bytes, 1)});
    }

    std::mutex mu_;
    dstd::UniquePtr<common::SpillFile> file_;
};

// Charges a pool in steps, so a hot loop does not touch the shared counter for
// every item.
class Charge {
   public:
    explicit Charge(GroupMem& mem) noexcept
        : mem_(&mem), res_(mem.state->try_reserve(0)) {}

    // The budget error naming `what` when the state pool cannot take `n` more
    // bytes.
    GResult<void> take(std::uint64_t n, dstd::StringView what) noexcept {
        used_ += n;
        if (used_ <= res_.bytes()) return {};
        const std::uint64_t need = used_ - res_.bytes();
        if (memory::detail::PoolAccess::try_grow(
                res_, std::max(need, CHARGE_STEP)) == memory::Status::Ok ||
            memory::detail::PoolAccess::try_grow(res_, need) ==
                memory::Status::Ok)
            return {};
        // Another task may take the borrowed bytes first; then ask again.
        for (int tries = 0; tries < 4 && mem_->borrow_state(need); ++tries)
            if (memory::detail::PoolAccess::try_grow(res_, need) ==
                memory::Status::Ok)
                return {};
        return mem_->over_budget(what);
    }

    // Takes `n` counted bytes over from `o`, for structures moved from `o`.
    void take_from(Charge& o, std::uint64_t n) noexcept {
        n = std::min(n, o.used_);
        o.used_ -= n;
        used_ += n;
        memory::detail::PoolAccess::take_from(res_, o.res_, n);
    }

   private:
    GroupMem* mem_;
    memory::Reservation res_;
    std::uint64_t used_ = 0;
};

std::int64_t get_i64(simdjson::dom::element e) {
    std::int64_t i = 0;
    if (e.get(i) == simdjson::SUCCESS) return i;
    std::uint64_t u = 0;
    if (e.get(u) == simdjson::SUCCESS) return static_cast<std::int64_t>(u);
    double d = 0;
    if (e.get(d) == simdjson::SUCCESS) return static_cast<std::int64_t>(d);
    return 0;
}

dstd::Optional<double> get_number(simdjson::dom::element e) {
    double d = 0;
    if (e.is_number() && e.get(d) == simdjson::SUCCESS) return d;
    return dstd::nullopt;
}

// The fields handle_line reads, each from the first key of its name.
struct Fields {
    dstd::Optional<simdjson::dom::element> ph, pid, ts, tid, dur, arg_tid;
    dstd::StringView cat, name, hhash;
    simdjson::dom::object args;
    bool has_args = false;
    std::uint16_t seen = 0;

    // Whether `bit` is new, marking it seen.
    bool first(std::uint16_t bit) {
        if (seen & bit) return false;
        seen = static_cast<std::uint16_t>(seen | bit);
        return true;
    }
    static dstd::StringView str(simdjson::dom::element v) {
        dstd::StringView s;
        return v.get(s) == simdjson::SUCCESS ? s : dstd::StringView{};
    }

    void top(dstd::StringView k, simdjson::dom::element v) {
        if (k == "ph") {
            if (first(1)) ph = v;
        } else if (k == "ts") {
            if (first(2)) ts = v;
        } else if (k == "cat") {
            if (first(4)) cat = str(v);
        } else if (k == "pid") {
            if (first(8)) pid = v;
        } else if (k == "tid") {
            if (first(16)) tid = v;
        } else if (k == "dur") {
            if (first(32)) dur = v;
        } else if (k == "name") {
            if (first(64)) name = str(v);
        } else if (k == "args") {
            if (first(128)) has_args = v.get(args) == simdjson::SUCCESS;
        }
    }
    void arg(dstd::StringView k, simdjson::dom::element v) {
        if (k == "hhash") {
            if (first(256)) hhash = str(v);
        } else if (k == "tid") {
            if (first(512)) arg_tid = v;
        }
    }
};

dstd::StringView get_sv(simdjson::dom::object o, dstd::StringView key) {
    dstd::StringView v;
    if (o[key].get(v) != simdjson::SUCCESS) return {};
    return v;
}

// dftracer's HIP counter mode writes one event of this cat per kernel launch,
// with each counter's value for the launch in args.
constexpr dstd::StringView GPU_COUNTER_CAT = "GPU_COUNTER";

// The cats of GPU activity that dftracer writes from rocprofiler and CUPTI,
// as its trace format lists them. Such a call never opens a scope. Each other
// call, such as a HIP, HSA, RCCL or CUDA API call, is a host call.
bool is_gpu_cat(dstd::StringView cat) {
    static constexpr dstd::StringView CATS[] = {
        "KERNEL_DISPATCH",     "MEMORY_COPY",     "SCRATCH_MEMORY",
        "PAGE_MIGRATION",      GPU_COUNTER_CAT,   "CUDA_KERNEL",
        "CUDA_MEMCPY",         "CUDA_MEMCPY_P2P", "CUDA_MEMSET",
        "CUDA_MEMORY",         "CUDA_SYNC",       "CUDA_OVERHEAD",
        "CUDA_UNIFIED_MEMORY", "CUDA_GRAPH",      "CUDA_MARKER"};
    // Every GPU cat starts with an upper-case letter, so most call names, which
    // are interned here too, skip the scan.
    if (cat.empty() || cat.front() < 'A' || cat.front() > 'Z') return false;
    return cat.starts_with("KFD_") ||
           std::find(std::begin(CATS), std::end(CATS), cat) != std::end(CATS);
}

// The args of a GPU_COUNTER event that describe the launch, not a counter.
bool is_launch_field(dstd::StringView key) {
    static constexpr dstd::StringView FIELDS[] = {
        "hhash",      "tid",      "dispatch_id",    "node_id",
        "kernel_id",  "queue_id", "correlation_id", "grid_x",
        "grid_y",     "grid_z",   "workgroup_x",    "workgroup_y",
        "workgroup_z"};
    // Every field starts with a lower-case letter, so an upper-case counter
    // name such as SQ_WAVES skips the scan.
    if (key.empty() || key.front() < 'a' || key.front() > 'z') return false;
    return std::find(std::begin(FIELDS), std::end(FIELDS), key) !=
           std::end(FIELDS);
}

// rocprofiler level counters read how much is in flight, and
// SQ_ACCUM_PREV_HIRES sums one of them, so their sum over launches is not a
// count.
bool is_level_counter(dstd::StringView name) {
    return name.starts_with("SQ_") &&
           (name.find("LEVEL") != dstd::StringView::npos ||
            name.starts_with("SQ_ACCUM_PREV"));
}

bool is_per_core_cpu(dstd::StringView name) {
    return name.size() > 4 && name.starts_with("cpu-");
}

dstd::String strip_spaces(dstd::StringView s) {
    dstd::String out;
    out.reserve(s.size());
    for (char c : s)
        if (c != ' ') out.push_back(c);
    return out;
}

// Sample i carries the value for (t_{i-1}, t_i]; sample 0 has no known start.
using Sample = dstd::Pair<std::int64_t, double>;

// A series' samples and bounds, copied next to the walk's other per-counter
// state when a lane opens: the walk checks every counter of every call, and
// reading the bounds through the Series costs a cache miss per counter.
struct SeriesView {
    const Sample* x = nullptr;
    std::size_t n = 0;
    std::int64_t first = 0;
    std::int64_t last = 0;
    Kind kind = Kind::Delta;
};

SeriesView view_of(const Series& s) {
    SeriesView v;
    v.x = s.samples.data();
    v.n = s.samples.size();
    if (v.n) {
        v.first = s.samples.front().first;
        v.last = s.samples.back().first;
    }
    v.kind = s.kind;
    return v;
}

// The calls of a lane come in ts order, so a series is searched from where the
// last call of the lane left it: `Cursor::at` only moves forward while `a`
// does, by an exponential search, instead of a binary search over the whole
// series per call.
struct Cursor {
    std::size_t at = 0;
    std::int64_t last = std::numeric_limits<std::int64_t>::min();

    // The first index from `at` whose time passes `a` (or reaches it, when
    // `inclusive`), as std::upper_bound (std::lower_bound) over the series.
    template <bool INCLUSIVE>
    std::size_t seek(const Sample* x, std::size_t n, std::int64_t a) {
        if (a < last) at = 0;
        last = a;
        const auto before = [a](const Sample& p) {
            return INCLUSIVE ? p.first < a : p.first <= a;
        };
        std::size_t step = 1;
        std::size_t hi = at;
        while (hi < n && before(x[hi])) {
            at = hi + 1;
            hi += step;
            step *= 2;
        }
        hi = std::min(hi, n);
        at = static_cast<std::size_t>(
            std::partition_point(x + at, x + hi, before) - x);
        return at;
    }
};

dstd::Optional<double> prorate(const SeriesView& s, std::int64_t a,
                               std::int64_t b, Cursor& cur) {
    if (s.n < 2 || b < s.first || a > s.last) return dstd::nullopt;
    const Sample* x = s.x;
    std::size_t i = std::max<std::size_t>(1, cur.seek<false>(x, s.n, a));
    double sum = 0.0;
    for (; i < s.n && x[i - 1].first < b; ++i) {
        const std::int64_t len = x[i].first - x[i - 1].first;
        const std::int64_t lo = std::max(a, x[i - 1].first);
        const std::int64_t hi = std::min(b, x[i].first);
        if (len > 0 && hi > lo)
            sum += x[i].second * static_cast<double>(hi - lo) /
                   static_cast<double>(len);
    }
    return sum;
}

dstd::Optional<double> weighted_mean(const SeriesView& s, std::int64_t a,
                                     std::int64_t b, Cursor& cur) {
    if (s.n < 2 || b <= s.first || a > s.last) return dstd::nullopt;
    const Sample* x = s.x;
    std::size_t i = std::max<std::size_t>(1, cur.seek<true>(x, s.n, a));
    if (b == a) return x[i].second;
    double num = 0.0;
    double den = 0.0;
    for (; i < s.n && x[i - 1].first < b; ++i) {
        const std::int64_t lo = std::max(a, x[i - 1].first);
        const std::int64_t hi = std::min(b, x[i].first);
        if (hi > lo) {
            num += x[i].second * static_cast<double>(hi - lo);
            den += static_cast<double>(hi - lo);
        }
    }
    if (den == 0.0) return dstd::nullopt;
    return num / den;
}

using simdjson::builder::string_builder;

// A builder that ran out of memory has no text to give.
dstd::StringView builder_text(const string_builder& b) {
    dstd::StringView text;
    if (b.view().get(text) != simdjson::SUCCESS)
        dstd::fatal("genesis: a JSON builder ran out of memory");
    return text;
}

void append_stats(string_builder& sb, const Stats& s, bool with_n,
                  bool with_sum, dstd::Vector<std::uint8_t>& buf) {
    sb.start_object();
    if (with_n) {
        sb.append_key_value("n", s.n);
        sb.append_comma();
    }
    sb.append_key_value("min", s.min);
    sb.append_comma();
    sb.append_key_value("max", s.max);
    if (with_sum) {
        sb.append_comma();
        sb.append_key_value("sum", s.sum);
    }
    sb.append_comma();
    sb.append_key_value("avg", s.sum / static_cast<double>(s.n));
    static constexpr dstd::Pair<dstd::StringView, double> QS[] = {
        {"p25", 0.25},
        {"p50", 0.5},
        {"p75", 0.75},
        {"p90", 0.9},
        {"p99", 0.99}};
    for (const auto& [k, q] : QS) {
        sb.append_comma();
        sb.append_key_value(k, std::clamp(s.sketch.quantile(q), s.min, s.max));
    }
    s.sketch.serialize_into(buf);
    sb.append_comma();
    sb.append_key_value("sketch", dstd::StringView(dstd::base64_encode(
                                      buf.data(), buf.size())));
    sb.end_object();
}

struct GpuLaunch {
    std::uint64_t call;
    std::uint64_t first;
    std::uint32_t keys;
    std::uint32_t pad = 0;
};

class GroupReader {
   public:
    struct Chunk {
        dstd::Vector<Call> mem;
        memory::Reservation res;
        std::uint64_t offset = 0;
        std::uint64_t count = 0;
        bool spilled = false;
    };

    // Ids of one file's strings and processes in the group's tables.
    struct IdMap {
        dstd::Vector<std::uint32_t> sid;
        dstd::Vector<std::uint32_t> pid;
    };

    explicit GroupReader(GroupMem& mem) : mem_(&mem), charge_(mem) {}

    coro::CoroTask<GResult<void>> read(dstd::Path file) {
        // An unfinished run is skipped, not counted from a recovered tail.
        auto gen = async_streaming_gz_lines(file, 0, 0,
                                            /*recover_truncated=*/false);
        std::size_t n = 0;
        for (;;) {
            auto line = co_await gen.next();
            if (!line) break;
            if (!*line)
                co_return fail(file.str(),
                               dstd::String(line->error().message()));
            auto st = handle_line(file.str(), (*line)->content);
            if (!st) co_return st;
            if (++n % 4096 == 0) co_await coro::maybe_yield();
        }
        co_return seal(true);
    }

    // Merge another file's tables into this one; files are absorbed in file
    // order so call sequence numbers stay deterministic. Its calls stay in its
    // own chunks.
    IdMap absorb(GroupReader& o) {
        IdMap m;
        m.sid.resize(o.strings.size());
        for (std::size_t i = 0; i < o.strings.size(); ++i)
            m.sid[i] = intern(o.strings[i]);
        m.pid.resize(o.procs.size());
        for (std::size_t i = 0; i < o.procs.size(); ++i) {
            Proc& src = o.procs[i];
            m.pid[i] = proc_index(src.hhash, src.pid);
            Proc& dst = procs[m.pid[i]];
            if (src.start >= 0) dst.start = src.start;
            if (src.end >= 0) dst.end = src.end;
            dst.active = dst.active || src.active;
            for (const dstd::String& name : src.papi_names)
                add_papi_name(dst, name);
            for (const dstd::String& name : src.other_names)
                add_name(dst.other_names, name);
            for (auto& [k, series] : src.papi) append(dst.papi[k], series);
            for (const std::int64_t tid : src.host_tids) dst.add_host_tid(tid);
        }
        for (auto& [hh, h] : o.hosts)
            for (auto& [k, series] : h) append(host_series(hh)[k], series);
        host_hash.merge(o.host_hash);
        absorb_launches(o, m);
        return m;
    }

    // The launch of the call with group sequence number `seq`, or null when
    // that call is not a GPU_COUNTER launch with counters.
    const GpuLaunch* gpu_launch(std::uint64_t seq) const {
        const auto it = std::lower_bound(
            gpu_launches.begin(), gpu_launches.end(), seq,
            [](const GpuLaunch& l, std::uint64_t s) { return l.call < s; });
        if (it == gpu_launches.end() || it->call != seq) return nullptr;
        return &*it;
    }

    // Frees the launches once the walk has read them; the output does not
    // need them, and their charge ends with the file readers.
    void drop_launches() {
        dstd::Vector<GpuLaunch>().swap(gpu_launches);
        dstd::Vector<double>().swap(gpu_values);
    }

    // The id of `s` in `strings`, or NO_STRING.
    std::uint32_t find_string(dstd::StringView s) const {
        const auto it = string_ids_.find(s);
        return it == string_ids_.end() ? NO_STRING : it->second;
    }

    static constexpr std::uint32_t NO_STRING =
        std::numeric_limits<std::uint32_t>::max();

    void finish() {
        for (auto& [_, h] : hosts)
            for (auto& [__, s] : h) sort_series(s);
        for (auto& p : procs) {
            for (auto& [_, s] : p.papi) sort_series(s);
            for (auto* names : {&p.papi_names, &p.other_names}) {
                std::sort(names->begin(), names->end());
                names->erase(std::unique(names->begin(), names->end()),
                             names->end());
            }
        }
    }

    GResult<void> load_gpu_csv(dstd::Span<const dstd::Path> files) {
        static constexpr const char* FIELDS[] = {
            "gpu.power.GPU_", "gpu.utilization.GPU_", "gpu.memory_used.GPU_"};
        for (const auto& f : files) {
            auto text = dstd::fs::read_file(f);
            if (!text) continue;
            dstd::StringView all(*text);
            std::size_t pos = 0;
            while (pos < all.size()) {
                const auto nl = all.find('\n', pos);
                dstd::StringView rest = all.substr(pos, nl - pos);
                pos = nl == dstd::StringView::npos ? all.size() : nl + 1;
                dstd::Vector<dstd::StringView> cols;
                while (true) {
                    const auto c = rest.find(',');
                    dstd::StringView col = rest.substr(0, c);
                    while (!col.empty() && col.front() == ' ')
                        col.remove_prefix(1);
                    while (!col.empty() && col.back() == ' ')
                        col.remove_suffix(1);
                    cols.push_back(col);
                    if (c == dstd::StringView::npos) break;
                    rest.remove_prefix(c + 1);
                }
                if (cols.size() != 6)
                    return fail(f.str(), "GPU CSV row without 6 columns");
                const auto hh = host_hash.find(dstd::String(cols[1]));
                if (hh == host_hash.end())
                    return fail(
                        f.str(),
                        dstd::fmt<"no HH metadata for host {}">(cols[1]));
                const auto parsed = dstd::from_chars<double>(cols[0]);
                if (!parsed) return fail(f.str(), "stod: no conversion");
                const auto ts =
                    static_cast<std::int64_t>(std::llround(*parsed * 1e6));
                auto& h = host_series(hh->second);
                for (std::size_t k = 0; k < 3; ++k) {
                    auto& s = h[FIELDS[k] + dstd::String(cols[2])];
                    s.kind = Kind::Gauge;
                    const auto value = dstd::from_chars<double>(cols[3 + k]);
                    if (!value) return fail(f.str(), "stod: no conversion");
                    if (auto st = add_sample(s, ts, *value); !st) return st;
                }
            }
        }
        for (auto& [_, h] : hosts)
            for (auto& [__, s] : h) sort_series(s);
        return {};
    }

    dstd::Vector<Proc> procs;
    dstd::Vector<dstd::String> strings;
    dstd::StringViewMap<dstd::Map<dstd::String, Series>> hosts;
    dstd::Map<dstd::String, dstd::String> host_hash;
    dstd::Vector<Chunk> chunks;
    // 1 where strings[i] is a GPU activity cat, as is_gpu_cat says.
    dstd::Vector<std::uint8_t> gpu_cats;
    // GPU_COUNTER launches in call order. `call` counts the calls of the
    // reader, and after absorb() the calls of the group, as SortRec::seq.
    // The values of a launch are gpu_values[first, first + its key count).
    dstd::Vector<GpuLaunch> gpu_launches;
    dstd::Vector<double> gpu_values;
    // Counter name ids of each distinct key list.
    dstd::Vector<dstd::Vector<std::uint32_t>> gpu_keys;

   private:
    std::uint32_t key_list(dstd::Span<const std::uint32_t> keys) {
        if (last_keys_ < gpu_keys.size() &&
            std::equal(keys.begin(), keys.end(), gpu_keys[last_keys_].begin(),
                       gpu_keys[last_keys_].end()))
            return last_keys_;
        dstd::Vector<std::uint32_t> list(keys.begin(), keys.end());
        auto [it, fresh] = gpu_key_ids_.try_emplace(
            list, static_cast<std::uint32_t>(gpu_keys.size()));
        if (fresh) gpu_keys.push_back(std::move(list));
        last_keys_ = it->second;
        return it->second;
    }

    // Keeps the counter values of one launch of process `p`, and names its
    // counters among the process's other counters, so the run that measured
    // them is a set of its own.
    GResult<void> add_launch(std::uint32_t p, simdjson::dom::object args) {
        launch_keys_.clear();
        const std::size_t first = gpu_values.size();
        for (auto [k, v] : args) {
            if (is_launch_field(k)) continue;
            const auto num = get_number(v);
            if (!num) continue;
            launch_keys_.push_back(intern(k));
            gpu_values.push_back(*num);
        }
        if (launch_keys_.empty()) return {};
        if (auto st = charge_.take(
                sizeof(GpuLaunch) + launch_keys_.size() * sizeof(double),
                "GPU counter values");
            !st)
            return st;
        const std::uint32_t keys = key_list(launch_keys_);
        gpu_launches.push_back({calls_, first, keys});
        if (gpu_named_.emplace(p, keys).second)
            for (const std::uint32_t k : gpu_keys[keys])
                add_name(procs[p].other_names, strings[k]);
        return {};
    }

    void absorb_launches(GroupReader& o, const IdMap& m) {
        dstd::Vector<std::uint32_t> keys(o.gpu_keys.size());
        dstd::Vector<std::uint32_t> ids;
        for (std::size_t i = 0; i < o.gpu_keys.size(); ++i) {
            ids.clear();
            for (const std::uint32_t k : o.gpu_keys[i]) ids.push_back(m.sid[k]);
            keys[i] = key_list(ids);
        }
        const std::uint64_t first = gpu_values.size();
        const std::uint64_t base = absorbed_calls_;
        absorbed_calls_ += o.calls_;
        if (o.gpu_launches.empty()) return;
        append_drain(gpu_values, o.gpu_values);
        for (GpuLaunch& l : o.gpu_launches) {
            l.call += base;
            l.first += first;
            l.keys = keys[l.keys];
        }
        append_drain(gpu_launches, o.gpu_launches);
    }

    // Moves `src` to the end of `dst` and frees it. The items stay charged
    // to the reader they were read by, which lives until the group is done,
    // so moving them counts them once.
    template <class T>
    static void append_drain(dstd::Vector<T>& dst, dstd::Vector<T>& src) {
        if (dst.empty()) {
            dst = std::move(src);
            return;
        }
        dst.insert(dst.end(), src.begin(), src.end());
        dstd::Vector<T>().swap(src);
    }

    static void append(Series& dst, Series& src) {
        dst.kind = src.kind;
        append_drain(dst.samples, src.samples);
    }

    static void sort_series(Series& s) {
        dstd::stable_sort(
            s.samples.begin(), s.samples.end(),
            [](const auto& a, const auto& b) { return a.first < b.first; });
    }

    dstd::Map<dstd::String, Series>& host_series(dstd::StringView hhash) {
        auto it = hosts.find(hhash);
        if (it == hosts.end())
            it = hosts.try_emplace(dstd::String(hhash)).first;
        return it->second;
    }

    std::uint32_t intern(dstd::StringView s) {
        auto it = string_ids_.find(s);
        if (it != string_ids_.end()) return it->second;
        const auto id = static_cast<std::uint32_t>(strings.size());
        strings.emplace_back(s);
        gpu_cats.push_back(is_gpu_cat(s) ? 1 : 0);
        string_ids_.emplace(dstd::String(s), id);
        return id;
    }

    std::uint32_t proc_index(dstd::StringView hhash, std::int64_t pid) {
        auto host = proc_ids_.find(hhash);
        if (host == proc_ids_.end())
            host = proc_ids_.try_emplace(dstd::String(hhash)).first;
        auto [it, fresh] = host->second.try_emplace(
            pid, static_cast<std::uint32_t>(procs.size()));
        if (fresh) {
            Proc p;
            p.hhash = dstd::String(hhash);
            p.pid = pid;
            procs.push_back(std::move(p));
        }
        return it->second;
    }

    // Charges one sample against the group's series pool, then adds it.
    GResult<void> add_sample(Series& series, std::int64_t ts, double value) {
        if (auto st = charge_.take(SERIES_SAMPLE_BYTES, "counter series"); !st)
            return st;
        series.samples.emplace_back(ts, value);
        return {};
    }

    // A counter name once; a process has a few dozen, one record names each.
    static void add_papi_name(Proc& p, dstd::StringView name) {
        add_name(p.papi_names, name);
    }

    static void add_name(dstd::Vector<dstd::String>& names,
                         dstd::StringView name) {
        if (std::find(names.begin(), names.end(), name) == names.end())
            names.emplace_back(name);
    }

    static dstd::StringView without_device(dstd::StringView name) {
        static constexpr dstd::StringView DEVICE = ":device=";
        const auto at = name.rfind(DEVICE);
        if (at == dstd::StringView::npos || at == 0) return name;
        const auto digits = name.substr(at + DEVICE.size());
        if (digits.empty() ||
            !std::all_of(digits.begin(), digits.end(),
                         [](char c) { return c >= '0' && c <= '9'; }))
            return name;
        return name.substr(0, at);
    }

    // The open chunk stays in memory while the group's call pool has room,
    // else it goes to the group's spill file. After the last chunk of a file
    // its buffer is freed, so a reader waiting for its group holds no calls.
    GResult<void> seal(bool last = false) {
        if (cur_.empty()) return {};
        Chunk c;
        c.count = cur_.size();
        const std::uint64_t bytes = c.count * sizeof(Call);
        c.res = mem_->calls->try_reserve(bytes);
        if (c.res) {
            c.mem = std::move(cur_);
            if (last) dstd::shrink_to_fit(c.mem);
            cur_ = {};
        } else {
            coro::BlockingRegion blocking;
            auto file = mem_->spill_file();
            if (!file) return dstd::Unexpected(file.error());
            auto at = (*file)->append(cur_.data(), bytes);
            if (!at) return fail_from(at.error());
            c.spilled = true;
            c.offset = *at;
            cur_.clear();
            if (last) dstd::shrink_to_fit(cur_);
        }
        chunks.push_back(std::move(c));
        return {};
    }

    GResult<void> handle_line(dstd::StringView file, dstd::StringView line) {
        while (!line.empty() && (line.front() == ' ' || line.front() == '\t'))
            line.remove_prefix(1);
        while (!line.empty() && (line.back() == ',' || line.back() == ' ' ||
                                 line.back() == '\r'))
            line.remove_suffix(1);
        if (line.empty() || line.front() != '{') return {};
        simdjson::dom::object o;
        if (parser_.parse(line.data(), line.size()).get(o) !=
                simdjson::SUCCESS &&
            json::parse_refused(parser_, line).get(o) != simdjson::SUCCESS)
            return fail(dstd::String(file), "invalid JSON line");
        // One pass over the keys of the record and one over its args, instead
        // of a lookup per key that scans the fields from the start each time.
        // The first of a repeated key wins, as with a lookup.
        Fields f;
        for (auto [k, v] : o) f.top(k, v);
        if (!f.ph) return {};
        const trace::RecordPhase ph = trace::read_phase(*f.ph);
        const dstd::StringView cat = f.cat;
        const dstd::StringView name = f.name;
        const bool has_args = f.has_args;
        simdjson::dom::object args = f.args;
        if (has_args)
            for (auto [k, v] : args) f.arg(k, v);
        const dstd::StringView hhash = f.hhash;
        const std::int64_t pid = f.pid ? get_i64(*f.pid) : 0;
        const std::int64_t ts = f.ts ? get_i64(*f.ts) : 0;

        switch (ph) {
            case trace::RecordPhase::Complete: {
                const std::uint32_t p = proc_index(hhash, pid);
                if (cat == "dftracer") {
                    if (name == "start") procs[p].start = ts;
                    if (name == "end") procs[p].end = ts;
                    return {};
                }
                const std::int64_t tid = f.tid ? get_i64(*f.tid) : 0;
                const std::int64_t host_tid =
                    f.arg_tid ? get_i64(*f.arg_tid) : -1;
                const std::uint32_t cat_id = intern(cat);
                const bool gpu = gpu_cats[cat_id] != 0;
                const std::int64_t dur = f.dur ? get_i64(*f.dur) : 0;
                procs[p].active = true;
                if (!gpu) procs[p].add_host_tid(tid);
                if (gpu && has_args && cat == GPU_COUNTER_CAT)
                    if (auto st = add_launch(p, args); !st) return st;
                if (cur_.capacity() == 0) cur_.reserve(CHUNK_CALLS);
                cur_.push_back(
                    {tid, host_tid, ts, dur, p, intern(name), cat_id, gpu});
                ++calls_;
                if (cur_.size() >= CHUNK_CALLS) return seal();
                return {};
            }
            case trace::RecordPhase::Counter:
                if (!has_args) return {};
                if (pid == 0)
                    return handle_host(file, cat, name, hhash, ts, args);
                if (cat == "papi") {
                    Proc& p = procs[proc_index(hhash, pid)];
                    p.active = true;
                    for (auto [k, v] : args) {
                        const auto num = get_number(v);
                        if (!num) continue;
                        static constexpr dstd::StringView SUFFIX = "_delta";
                        if (k.size() > SUFFIX.size() && k.ends_with(SUFFIX)) {
                            const dstd::StringView base =
                                k.substr(0, k.size() - SUFFIX.size());
                            auto& s = p.papi[dstd::String(base)];
                            if (s.samples.empty() && !base.starts_with("PAPI_"))
                                add_name(p.other_names, without_device(base));
                            if (auto st = add_sample(s, ts, *num); !st)
                                return st;
                        } else if (k.starts_with("PAPI_")) {
                            add_papi_name(p, k);
                        }
                    }
                    return {};
                }
                return fail(
                    dstd::String(file),
                    dstd::fmt<"unknown per-process counter category {}">(cat));
            case trace::RecordPhase::Metadata:
                if (name == "HH" && has_args)
                    host_hash[dstd::String(get_sv(args, "name"))] =
                        dstd::String(get_sv(args, "value"));
                return {};
            default:
                return {};
        }
    }

    GResult<void> handle_host(dstd::StringView file, dstd::StringView cat,
                              dstd::StringView name, dstd::StringView hhash,
                              std::int64_t ts, simdjson::dom::object args) {
        const bool sys = cat == "sys";
        const bool net = cat == "net";
        const bool io = cat == "io";
        // Variorum power records use the device family as the category.
        const bool device = cat == "gpu" || cat == "cpu" || cat == "node" ||
                            cat == "memory" || cat == "network" ||
                            cat == "other";
        if (!sys && !net && !io && !device)
            return fail(dstd::String(file),
                        dstd::fmt<"unknown host counter category {}">(cat));
        const dstd::String series_name = strip_spaces(name);
        if (sys && is_per_core_cpu(series_name)) return {};
        auto& host = host_series(hhash);
        for (auto [k, v] : args) {
            if (k == "hhash" || k == "num_gpus_per_socket") continue;
            const auto num = get_number(v);
            if (!num) continue;
            dstd::String key;
            if (device) {
                key += cat;
                key += '.';
            }
            key += series_name;
            key += '.';
            key += k;
            auto& s = host[key];
            s.kind = (net || (io && k != "ios_in_progress")) ? Kind::Delta
                                                             : Kind::Gauge;
            if (auto st = add_sample(s, ts, *num); !st) return st;
        }
        return {};
    }

    GroupMem* mem_;
    Charge charge_;
    dstd::Vector<Call> cur_;
    simdjson::dom::parser parser_;
    dstd::StringViewMap<std::uint32_t> string_ids_;
    dstd::StringViewMap<dstd::HashMap<std::int64_t, std::uint32_t>> proc_ids_;
    // Calls read, and calls of the readers absorbed so far.
    std::uint64_t calls_ = 0;
    std::uint64_t absorbed_calls_ = 0;
    dstd::Map<dstd::Vector<std::uint32_t>, std::uint32_t> gpu_key_ids_;
    std::uint32_t last_keys_ = NO_STRING;
    dstd::Set<dstd::Pair<std::uint32_t, std::uint32_t>> gpu_named_;
    dstd::Vector<std::uint32_t> launch_keys_;
};

void append_run_keys(string_builder& sb, dstd::StringView id,
                     const RunKeys& k) {
    sb.append_key_value("run", id);
    sb.append_comma();
    sb.append_key_value("app", dstd::StringView(k.app));
    sb.append_comma();
    sb.append_key_value("system", dstd::StringView(k.system));
    sb.append_comma();
    sb.append_key_value("unique_input", dstd::StringView(k.unique_input));
    sb.append_comma();
    sb.append_key_value("nodes", k.nodes);
    sb.append_comma();
    sb.append_key_value("ppn", k.ppn);
    sb.append_comma();
    sb.append_key_value("papi_set", dstd::StringView(k.papi_set));
}

// One PAPI set's accumulator, fed the group's calls in sorted order. A set
// that fails a check keeps its error and ignores the rest of the walk.
class SetAcc {
   public:
    // Only one partial of a set checks its processes, so the walk ways do not
    // repeat the same check.
    SetAcc(const GroupReader& r, const RunGroup& g, int set, GroupMem& mem,
           bool check_procs = true)
        : r_(&r),
          g_(&g),
          set_(set),
          charge_(mem),
          spec_(&g.sets[static_cast<std::size_t>(set)]),
          ppn_(static_cast<double>(spec_->keys.ppn)),
          launch_cat_(r.find_string(GPU_COUNTER_CAT)) {
        if (!check_procs) return;
        auto st = check();
        if (!st) failed_ = st.error();
    }

    bool ok() const { return !failed_; }
    const dstd::Optional<GroupError>& error() const { return failed_; }

    void feed(const SortRec& s) {
        if (failed_) return;
        walk(s);
        if (failed_) fail_at_ = s;
    }

    // Adds a partial accumulator of the same set, built from other processes.
    // A failure of either is kept: the one at the earlier call in sort order,
    // which is the failure a single walk over all calls stops at.
    void merge(SetAcc& o) {
        if (o.failed_ && (!failed_ || (o.fail_at_ && fail_at_ &&
                                       SortLess{}(*o.fail_at_, *fail_at_)))) {
            failed_ = o.failed_;
            fail_at_ = o.fail_at_;
        }
        if (failed_) return;
        // Views into recs_, whose paths outlive the map. Each path maps to its
        // head record, and the chain of the head holds its other cats.
        dstd::InternedStringViewMap<std::uint32_t> by_path;
        by_path.reserve(recs_.size());
        for (std::uint32_t i = 0; i < recs_.size(); ++i)
            if (recs_[i]->head == i) by_path.emplace(recs_[i]->path, i);
        for (auto& orec : o.recs_) {
            dstd::Vector<dstd::UniquePtr<CounterAcc>> theirs =
                std::move(orec->counters);
            orec->counters.clear();
            std::uint32_t match = PathRec::NONE;
            std::uint32_t tail = PathRec::NONE;
            if (const auto found = by_path.find(orec->path);
                found != by_path.end()) {
                for (std::uint32_t i = found->second; i != PathRec::NONE;
                     i = recs_[i]->next) {
                    if (recs_[i]->cat == orec->cat) {
                        match = i;
                        break;
                    }
                    tail = i;
                }
            }
            PathRec* rec = nullptr;
            if (match == PathRec::NONE) {
                charge_.take_from(
                    o.charge_, sizeof(PathRec) + orec->path.size() +
                                   PATH_NODE_BYTES + orec->dur.store_bytes());
                const auto id = static_cast<std::uint32_t>(recs_.size());
                orec->next = PathRec::NONE;
                if (tail == PathRec::NONE) {
                    orec->head = id;
                } else {
                    orec->head = recs_[tail]->head;
                    recs_[tail]->next = id;
                }
                recs_.push_back(std::move(orec));
                rec = recs_.back().get();
                if (rec->head == id) by_path.emplace(rec->path, id);
            } else {
                rec = recs_[match].get();
                rec->first_ts = std::min(rec->first_ts, orec->first_ts);
                if (!charge_growth(rec->dur.merge(orec->dur),
                                   "duration statistics"))
                    return;
            }
            for (std::size_t cid = 0; cid < theirs.size(); ++cid) {
                if (!theirs[cid]) continue;
                const std::uint32_t id = counter_id(o.counter_keys_[cid]);
                if (rec->counters.size() <= id) rec->counters.resize(id + 1);
                auto& mine = rec->counters[id];
                if (!mine) {
                    charge_.take_from(o.charge_,
                                      sizeof(CounterAcc) + sizeof(void*) +
                                          theirs[cid]->stats.store_bytes());
                    mine = std::move(theirs[cid]);
                } else if (!charge_growth(mine->stats.merge(theirs[cid]->stats),
                                          "counter statistics")) {
                    return;
                }
            }
        }
    }

    // Fixes the order of the records and counters; once, before append().
    void prepare_output() {
        id_ = run_id(spec_->keys);
        counter_order_.resize(counter_keys_.size());
        for (std::uint32_t i = 0; i < counter_order_.size(); ++i)
            counter_order_[i] = i;
        std::sort(counter_order_.begin(), counter_order_.end(),
                  [&](std::uint32_t a, std::uint32_t b) {
                      return counter_keys_[a] < counter_keys_[b];
                  });
        std::sort(recs_.begin(), recs_.end(),
                  [this](const auto& a, const auto& b) {
                      if (a->path != b->path) return a->path < b->path;
                      return r_->strings[a->cat] < r_->strings[b->cat];
                  });
    }

    // The run record, then one item per call path with its counters.
    std::size_t output_items() const { return recs_.size() + 1; }

    // The run and func records go to `sb`, the counter records to `cb`.
    void append_item(std::size_t item, string_builder& sb, string_builder& cb,
                     dstd::Vector<std::uint8_t>& buf) const {
        if (item == 0) {
            append_run(sb);
            return;
        }
        const PathRec& rec = *recs_[item - 1];
        const dstd::StringView name = r_->strings[rec.name];
        sb.append_raw(R"({"gtype":"func",)");
        sb.append_key_value("run", dstd::StringView(id_));
        sb.append_comma();
        sb.append_key_value("path", dstd::StringView(rec.path));
        const auto semi = rec.path.rfind(';');
        if (semi != dstd::String::npos) {
            sb.append_comma();
            sb.append_key_value("parent",
                                dstd::StringView(rec.path).substr(0, semi));
        }
        sb.append_comma();
        sb.append_key_value("name", name);
        sb.append_comma();
        sb.append_key_value("cat", dstd::StringView(r_->strings[rec.cat]));
        sb.append_comma();
        sb.append_key_value("depth", rec.depth);
        sb.append_comma();
        sb.append_key_value("ts", rec.first_ts);
        sb.append_comma();
        sb.append_key_value("count", rec.dur.n);
        sb.append_comma();
        sb.escape_and_append_with_quotes("dur");
        sb.append_colon();
        append_stats(sb, rec.dur, false, true, buf);
        sb.append_raw("}\n");
        for (const std::uint32_t cid : counter_order_) {
            if (cid >= rec.counters.size() || !rec.counters[cid]) continue;
            const CounterAcc& acc = *rec.counters[cid];
            cb.append_raw(R"({"gtype":"counter",)");
            cb.append_key_value("run", dstd::StringView(id_));
            cb.append_comma();
            cb.append_key_value("path", dstd::StringView(rec.path));
            cb.append_comma();
            cb.append_key_value("name", name);
            cb.append_comma();
            cb.append_key_value("cat", dstd::StringView(r_->strings[rec.cat]));
            cb.append_comma();
            cb.append_key_value("metric", dstd::StringView(counter_keys_[cid]));
            cb.append_raw(acc.scope == Scope::Pid ? R"(,"scope":"pid")"
                                                  : R"(,"scope":"host")");
            cb.append_raw(acc.kind == Kind::Delta ? R"(,"kind":"delta","v":)"
                                                  : R"(,"kind":"gauge","v":)");
            append_stats(cb, acc.stats, true, acc.kind == Kind::Delta, buf);
            cb.append_raw("}\n");
        }
    }

   private:
    void append_run(string_builder& sb) const {
        const RunKeys& keys = spec_->keys;
        sb.append_raw(R"({"gtype":"run","version":0,)");
        append_run_keys(sb, id_, keys);
        sb.append_comma();
        sb.append_key_value("method", dstd::StringView("prorate"));
        sb.append_comma();
        sb.append_key_value("sketch_accuracy", SKETCH_ACCURACY);
        sb.append_comma();
        sb.append_key_value("leaf", dstd::StringView(g_->rel_dir));
        if (!g_->summary_json.empty()) {
            sb.append_comma();
            sb.escape_and_append_with_quotes("summary");
            sb.append_colon();
            sb.append_raw(g_->summary_json);
        }
        sb.append_raw("}\n");
    }

    struct Source {
        SeriesView series;
        Cursor cursor{};
        std::uint32_t id;
        Scope scope;
    };

    void walk(const SortRec& s) {
        if (s.group == 0) {
            const auto id = record(0, s.name, s.cat);
            if (!id) return;
            PathRec& rec = *recs_[*id];
            rec.first_ts = std::min(rec.first_ts, s.ts);
            if (charge_growth(rec.dur.add(static_cast<double>(s.dur)),
                              "duration statistics") &&
                s.cat == launch_cat_)
                add_launch(rec, s.seq);
            return;
        }
        if (!lane_open_ || s.proc != lane_proc_ || s.lane != lane_id_)
            open_lane(s);
        if (s.kind != 0) {
            add(s);
            return;
        }
        const std::int64_t end = s.ts + s.dur;
        pop(s.ts);
        if (!stack_.empty() && end > stack_.back().first) {
            failed_ = GroupError{
                common::ErrorCode::Parse, spec_->keys.papi_set,
                dstd::fmt<"call {} at ts {} ends after its parent {}">(
                    r_->strings[s.name], s.ts,
                    recs_[stack_.back().second]->path)};
            return;
        }
        if (const auto id = add(s)) stack_.emplace_back(end, *id);
    }

    GResult<void> check() const {
        dstd::Vector<std::uint32_t> procs;
        for (std::uint32_t i = 0; i < r_->procs.size(); ++i)
            if (r_->procs[i].active && r_->procs[i].set == set_)
                procs.push_back(i);
        const auto want = spec_->keys.nodes * spec_->keys.ppn;
        if (static_cast<std::int64_t>(procs.size()) != want)
            return fail(spec_->keys.papi_set,
                        dstd::fmt<"expected {} processes, found {}">(
                            want, procs.size()));
        for (const auto i : procs) {
            const Proc& p = r_->procs[i];
            if (p.start < 0 || p.end < 0)
                return fail(
                    spec_->keys.papi_set,
                    dstd::fmt<"process {}:{} lacks dftracer start or end">(
                        p.hhash, p.pid));
        }
        // The processes of one execution overlap in time.
        if (procs.empty()) return {};
        std::sort(procs.begin(), procs.end(), [this](auto a, auto b) {
            return r_->procs[a].start < r_->procs[b].start;
        });
        std::int64_t end = r_->procs[procs.front()].end;
        for (const auto i : procs) {
            const Proc& p = r_->procs[i];
            if (p.start > end)
                return fail(spec_->keys.papi_set,
                            dstd::fmt<"processes from more than one execution, "
                                      "process {}:{} starts after the others "
                                      "end">(p.hhash, p.pid));
            end = std::max(end, p.end);
        }
        return {};
    }

    void fail_with(GroupError error) {
        failed_ = std::move(error);
        failed_->file = spec_->keys.papi_set;
    }

    void pop(std::int64_t ts) {
        while (!stack_.empty() && stack_.back().first <= ts) stack_.pop_back();
    }

    std::uint32_t counter_id(dstd::StringView k) {
        if (auto found = counter_ids_.find(k); found != counter_ids_.end())
            return found->second;
        const auto id = static_cast<std::uint32_t>(counter_keys_.size());
        counter_ids_.emplace(dstd::String(k), id);
        counter_keys_.emplace_back(k);
        return id;
    }

    void open_lane(const SortRec& s) {
        lane_open_ = true;
        lane_proc_ = s.proc;
        lane_id_ = s.lane;
        stack_.clear();
        sources_.clear();
        const Proc& p = r_->procs[s.proc];
        for (const auto& [k, series] : p.papi)
            sources_.push_back(
                {view_of(series), {}, counter_id(k), Scope::Pid});
        if (const auto h = r_->hosts.find(p.hhash); h != r_->hosts.end())
            for (const auto& [k, series] : h->second)
                sources_.push_back(
                    {view_of(series), {}, counter_id(k), Scope::Host});
    }

    // The head record of the parent's path + 1 (0 at the root) and the name
    // id identify a path. The record of `cat` is on the chain of that path.
    dstd::Optional<std::uint32_t> record(std::uint32_t parent_plus_one,
                                         std::uint32_t name,
                                         std::uint32_t cat) {
        if (parent_plus_one)
            parent_plus_one = recs_[parent_plus_one - 1]->head + 1;
        const std::uint64_t key =
            (static_cast<std::uint64_t>(parent_plus_one) << 32) | name;
        std::uint32_t tail = PathRec::NONE;
        if (const auto found = children_.find(key); found != children_.end()) {
            for (std::uint32_t i = found->second; i != PathRec::NONE;
                 i = recs_[i]->next) {
                if (recs_[i]->cat == cat) return i;
                tail = i;
            }
        }
        auto rec = dstd::make_unique<PathRec>();
        if (parent_plus_one) {
            rec->path = dstd::fmt<"{};">(recs_[parent_plus_one - 1]->path);
            rec->depth = recs_[parent_plus_one - 1]->depth + 1;
        } else {
            rec->depth = 0;
        }
        rec->path += r_->strings[name];
        rec->name = name;
        rec->cat = cat;
        if (auto st = charge_.take(
                sizeof(PathRec) + rec->path.size() + PATH_NODE_BYTES,
                "path records");
            !st) {
            fail_with(st.error());
            return dstd::nullopt;
        }
        const auto id = static_cast<std::uint32_t>(recs_.size());
        if (tail == PathRec::NONE) {
            rec->head = id;
            children_.emplace(key, id);
        } else {
            rec->head = recs_[tail]->head;
            recs_[tail]->next = id;
        }
        recs_.push_back(std::move(rec));
        return id;
    }

    dstd::Optional<std::uint32_t> add(const SortRec& s) {
        const std::int64_t end = s.ts + s.dur;
        pop(s.ts);
        const auto id = record(stack_.empty() ? 0 : stack_.back().second + 1,
                               s.name, s.cat);
        if (!id) return dstd::nullopt;
        PathRec& rec = *recs_[*id];
        rec.first_ts = std::min(rec.first_ts, s.ts);
        if (!charge_growth(rec.dur.add(static_cast<double>(s.dur)),
                           "duration statistics"))
            return dstd::nullopt;
        // A launch takes only its own counters. Its times are not the
        // kernel's real ones, so no series is credited to it by time.
        if (s.cat == launch_cat_) {
            if (!add_launch(rec, s.seq)) return dstd::nullopt;
            return id;
        }
        for (Source& src : sources_) {
            const SeriesView& series = src.series;
            const auto v = series.kind == Kind::Delta
                               ? prorate(series, s.ts, end, src.cursor)
                               : weighted_mean(series, s.ts, end, src.cursor);
            if (!v) continue;
            if (!add_value(
                    rec, src.id, src.scope, series.kind,
                    src.scope == Scope::Host && series.kind == Kind::Delta
                        ? *v / ppn_
                        : *v))
                return dstd::nullopt;
        }
        return id;
    }

    // Adds `v` to counter `id` of `rec`, whose accumulator is made on first
    // use; false once over the share.
    bool add_value(PathRec& rec, std::uint32_t id, Scope scope, Kind kind,
                   double v) {
        if (rec.counters.size() <= id) rec.counters.resize(id + 1);
        auto& acc = rec.counters[id];
        if (!acc) {
            if (auto st = charge_.take(sizeof(CounterAcc) + sizeof(void*),
                                       "counter statistics");
                !st) {
                fail_with(st.error());
                return false;
            }
            acc = dstd::make_unique<CounterAcc>(CounterAcc{scope, kind, {}});
        }
        return charge_growth(acc->stats.add(v), "counter statistics");
    }

    // Adds the counter values of the launch with sequence number `seq` to
    // `rec`, each exact. A level counter is a gauge, so it has no sum.
    bool add_launch(PathRec& rec, std::uint64_t seq) {
        const GpuLaunch* l = r_->gpu_launch(seq);
        if (!l) return true;
        const auto& keys = r_->gpu_keys[l->keys];
        if (launch_cids_.size() <= l->keys) launch_cids_.resize(l->keys + 1);
        auto& cids = launch_cids_[l->keys];
        if (cids.empty())
            for (const std::uint32_t k : keys)
                cids.emplace_back(counter_id(r_->strings[k]),
                                  is_level_counter(r_->strings[k])
                                      ? Kind::Gauge
                                      : Kind::Delta);
        for (std::size_t k = 0; k < keys.size(); ++k)
            if (!add_value(rec, cids[k].first, Scope::Pid, cids[k].second,
                           r_->gpu_values[l->first + k]))
                return false;
        return true;
    }

    static constexpr std::uint64_t PATH_NODE_BYTES = 64;

    // Charges the bytes a sketch store grew by; false once over the share.
    bool charge_growth(std::uint64_t grew, dstd::StringView what) {
        if (grew == 0) return true;
        if (auto st = charge_.take(grew, what); !st) {
            fail_with(st.error());
            return false;
        }
        return true;
    }

    const GroupReader* r_;
    const RunGroup* g_;
    int set_;
    Charge charge_;
    const SetSpec* spec_;
    double ppn_;
    std::uint32_t launch_cat_;
    // The counter id and kind of each key of each GPU counter key list,
    // filled on first use.
    dstd::Vector<dstd::Vector<dstd::Pair<std::uint32_t, Kind>>> launch_cids_;
    dstd::Optional<GroupError> failed_;
    dstd::Optional<SortRec> fail_at_;

    dstd::Vector<dstd::UniquePtr<PathRec>> recs_;
    dstd::HashMap<std::uint64_t, std::uint32_t> children_;
    dstd::Vector<dstd::String> counter_keys_;
    dstd::Vector<std::uint32_t> counter_order_;
    dstd::String id_;
    dstd::StringViewMap<std::uint32_t> counter_ids_;

    bool lane_open_ = false;
    std::uint32_t lane_proc_ = 0;
    std::int64_t lane_id_ = 0;
    dstd::Vector<dstd::Pair<std::int64_t, std::uint32_t>> stack_;
    dstd::Vector<Source> sources_;
};

struct FilePart {
    dstd::UniquePtr<GroupReader> reader;
    dstd::Optional<GroupError> error;
};

// Holds one of a group's reader slots until it goes out of scope.
struct SlotGuard {
    coro::AsyncSemaphore& slots;
    std::uint64_t n;
    SlotGuard(coro::AsyncSemaphore& s, std::uint64_t taken)
        : slots(s), n(taken) {}
    ~SlotGuard() { slots.release(n); }
    SlotGuard(const SlotGuard&) = delete;
    SlotGuard& operator=(const SlotGuard&) = delete;
};

// A size that could not be read: the reader takes all of its group's slots,
// so it is never counted as smaller than it is.
constexpr std::uint64_t UNKNOWN_SLOTS =
    std::numeric_limits<std::uint64_t>::max();

// Size probes open a file each, and every file of every group is probed at
// once, so the probes are bounded to stay under the open file limit.
constexpr std::uint64_t PROBE_LIMIT = 256;

coro::AsyncSemaphore& probe_slots() {
    static coro::AsyncSemaphore slots(PROBE_LIMIT);
    return slots;
}

struct ReaderSize {
    std::uint64_t slots = UNKNOWN_SLOTS;
    std::uint64_t file_bytes = 0;
};

// The READER_BYTES slots a reader of `file` takes: one for its buffers and as
// many as its decoded gzip member needs, the size the decoder takes from the
// file's last trailer. A file whose size cannot be read takes UNKNOWN_SLOTS.
coro::CoroTask<ReaderSize> reader_size(dstd::Path file) {
    ReaderSize out;
    co_await probe_slots().acquire(1);
    SlotGuard probe(probe_slots(), 1);
    auto opened = co_await runtime::io::open_file(file, {});
    if (!opened) co_return out;
    const dstd::File guard = std::move(*opened);
    struct stat st{};
    const ssize_t stat_result =
        co_await runtime::io::fstat(guard.native_handle(), &st);
    if (stat_result != 0) co_return out;
    out.file_bytes = static_cast<std::uint64_t>(st.st_size);
    if (st.st_size < 18) {
        out.slots = 1;
        co_return out;
    }
    unsigned char trailer[4];
    const auto trailer_read = co_await runtime::io::pread(
        guard.native_handle(), trailer, sizeof trailer,
        static_cast<std::uint64_t>(st.st_size) - sizeof trailer);
    if (trailer_read != static_cast<ssize_t>(sizeof trailer)) co_return out;
    const std::uint64_t isize = static_cast<std::uint64_t>(trailer[0]) |
                                static_cast<std::uint64_t>(trailer[1]) << 8 |
                                static_cast<std::uint64_t>(trailer[2]) << 16 |
                                static_cast<std::uint64_t>(trailer[3]) << 24;
    out.slots = 1 + (isize + isize / 16 + READER_BYTES - 1) / READER_BYTES;
    co_return out;
}

coro::CoroTask<FilePart> read_file(dstd::Path file, GroupMem* mem,
                                   coro::AsyncSemaphore* slots,
                                   std::uint64_t total_slots,
                                   GroupProgress* progress) {
    const ReaderSize size = co_await reader_size(file);
    const std::uint64_t want = std::min(size.slots, total_slots);
    co_await slots->acquire(want);
    SlotGuard guard(*slots, want);
    FilePart part;
    part.reader = dstd::make_unique<GroupReader>(*mem);
    auto st = co_await part.reader->read(std::move(file));
    if (!st) part.error = std::move(st.error());
    if (progress) {
        progress->read_bytes.fetch_add(size.file_bytes,
                                       std::memory_order_relaxed);
        progress->updated();
    }
    co_return part;
}

// Ranks of one execution overlap in time, and executions in one folder run
// one after another. So each execution takes the union of its ranks' other
// counters. A rank whose GPU counters did not record then stays with its run,
// and executions apart in time stay apart.
void merge_other_names_per_execution(GroupReader& r) {
    dstd::Map<dstd::Vector<dstd::String>, dstd::Vector<std::uint32_t>> lists;
    for (std::uint32_t i = 0; i < r.procs.size(); ++i) {
        const Proc& p = r.procs[i];
        if (p.active && p.start >= 0 && p.end >= 0)
            lists[p.papi_names].push_back(i);
    }
    for (auto& [papi, ids] : lists) {
        std::sort(ids.begin(), ids.end(), [&r](auto a, auto b) {
            return r.procs[a].start < r.procs[b].start;
        });
        std::size_t first = 0;
        while (first < ids.size()) {
            std::int64_t end = r.procs[ids[first]].end;
            std::size_t last = first + 1;
            while (last < ids.size() && r.procs[ids[last]].start <= end) {
                end = std::max(end, r.procs[ids[last]].end);
                ++last;
            }
            dstd::Set<dstd::String> names;
            for (std::size_t i = first; i < last; ++i)
                names.insert(r.procs[ids[i]].other_names.begin(),
                             r.procs[ids[i]].other_names.end());
            for (std::size_t i = first; i < last; ++i)
                r.procs[ids[i]].other_names.assign(names.begin(), names.end());
            first = last;
        }
    }
}

// The set name of a list with no counters.
constexpr dstd::StringView NO_COUNTERS = "none";

void derive_sets(GroupReader& r, RunGroup& g) {
    merge_other_names_per_execution(r);
    const SetSpec tmpl = g.sets.at(0);
    using Names = dstd::Vector<dstd::String>;
    dstd::Map<Names, dstd::Set<Names>> lists;
    for (const auto& p : r.procs)
        if (p.active) lists[p.papi_names].insert(p.other_names);
    dstd::Set<dstd::StringView> gpu_counters;
    for (const auto& keys : r.gpu_keys)
        for (const std::uint32_t k : keys) gpu_counters.insert(r.strings[k]);
    const auto has_gpu_counter = [&](const dstd::Set<Names>& lists_of) {
        for (const auto& names : lists_of)
            for (const auto& n : names)
                if (gpu_counters.count(n)) return true;
        return false;
    };
    g.sets.clear();
    for (const auto& [papi, others] : lists) {
        // Other counters split a PAPI list only when its executions differ in
        // them, so the names and run ids of CPU-only sets stay as they were.
        // GPU_COUNTER names always name their set, so a lone GPU pass is
        // never named as a run with no counters.
        const bool split = others.size() > 1 || has_gpu_counter(others);
        for (const auto& other : others) {
            SetSpec spec = tmpl;
            spec.papi_counters = papi;
            spec.match_other = split;
            if (split) spec.other_counters = other;
            // A backslash goes before each '+' or backslash in a name, and
            // before a name that is the empty list's name, so two lists never
            // join to the same set name.
            auto join = [&spec](dstd::Span<const dstd::String> names) {
                for (const auto& n : names) {
                    if (!spec.keys.papi_set.empty()) spec.keys.papi_set += '+';
                    if (n == NO_COUNTERS) spec.keys.papi_set += '\\';
                    for (const char c : n) {
                        if (c == '+' || c == '\\') spec.keys.papi_set += '\\';
                        spec.keys.papi_set += c;
                    }
                }
            };
            join(papi);
            join(spec.other_counters);
            if (spec.keys.papi_set.empty()) spec.keys.papi_set = NO_COUNTERS;
            g.sets.push_back(std::move(spec));
            if (!split) break;
        }
    }
}

GResult<void> assign_sets(GroupReader& r, const RunGroup& g) {
    for (auto& p : r.procs) {
        if (!p.active) continue;
        if (g.sets.size() == 1) {
            p.set = 0;
            continue;
        }
        for (std::size_t i = 0; i < g.sets.size(); ++i) {
            const SetSpec& spec = g.sets[i];
            if (spec.papi_counters != p.papi_names) continue;
            if (spec.match_other && spec.other_counters != p.other_names)
                continue;
            if (p.set >= 0)
                return fail("", dstd::fmt<"process {}:{} matches several sets">(
                                    p.hhash, p.pid));
            p.set = static_cast<int>(i);
        }
        if (p.set < 0)
            return fail("",
                        dstd::fmt<"process {}:{} PAPI counters match no set">(
                            p.hhash, p.pid));
    }
    return {};
}

using CallSorter = common::ExternalSorter<SortRec, SortLess>;

// What a group keeps while its runs are written: the memory share, the strings
// and processes the records name, and the sets' records.
// "genesis/" and the end of the group's directory, which tells groups apart
// within the 47 bytes a pool name keeps.
dstd::String group_pool_name(const RunGroup& g) {
    constexpr std::size_t KEEP = 39;
    const dstd::StringView dir = g.dir.str();
    return dstd::fmt<"genesis/{}">(
        dir.size() > KEEP ? dir.substr(dir.size() - KEEP) : dir);
}

struct GroupState {
    GroupState(RunGroup group, std::uint64_t share)
        : g(std::move(group)), mem(share, group_pool_name(g)), r(mem) {}

    RunGroup g;
    GroupMem mem;
    GroupReader r;
    dstd::Deque<SetAcc> sets;
};

class SetSource final : public RunOutput::Source {
   public:
    SetSource(dstd::SharedPtr<GroupState> group, const SetAcc* set)
        : group_(std::move(group)), set_(set) {}

    std::size_t items() const override { return set_->output_items(); }

    void append(std::size_t item, dstd::String& head,
                dstd::String& body) const override {
        head_.clear();
        body_.clear();
        set_->append_item(item, head_, body_, buf_);
        head.append(builder_text(head_));
        body.append(builder_text(body_));
    }

   private:
    dstd::SharedPtr<GroupState> group_;
    const SetAcc* set_;
    mutable string_builder head_;
    mutable string_builder body_;
    mutable dstd::Vector<std::uint8_t> buf_;
};

// One call chunk of one file, with the sequence number of its first call.
struct ChunkRef {
    std::size_t part;
    std::size_t chunk;
    std::uint64_t seq;
};

// The group's chunks in file order. Sequence numbers count every call, so they
// do not depend on how the chunks are split between tasks.
dstd::Vector<ChunkRef> chunk_refs(dstd::Span<const FilePart> parts,
                                  std::uint64_t* calls) {
    dstd::Vector<ChunkRef> out;
    std::uint64_t seq = 0;
    for (std::size_t i = 0; i < parts.size(); ++i) {
        const auto& chunks = parts[i].reader->chunks;
        for (std::size_t k = 0; k < chunks.size(); ++k) {
            out.push_back({i, k, seq});
            seq += chunks[k].count;
        }
    }
    *calls = seq;
    return out;
}

// The lane of a GPU call: its host thread (args.tid, else its own tid) when
// that thread has host calls. Else the main thread, as for a callback thread.
// Else thread 0, the only host thread when thread ids are off.
std::int64_t gpu_lane(const Proc& p, const Call& c) {
    const std::int64_t t = c.host_tid >= 0 ? c.host_tid : c.tid;
    if (p.has_host_tid(t)) return t;
    if (p.has_host_tid(p.pid)) return p.pid;
    if (p.has_host_tid(0)) return 0;
    return p.pid;
}

// Gives each call of `refs` its group-wide ids, its sequence number and its
// place in a lane, and hands it to `emit`. Calls of a set that already failed
// are dropped. Each chunk's memory is freed once replayed.
template <class Emit>
GResult<void> replay_chunks(dstd::Vector<FilePart>& parts,
                            dstd::Span<const GroupReader::IdMap> maps,
                            const GroupReader& r,
                            const dstd::Deque<SetAcc>& sets, GroupMem& mem,
                            const ChunkRef* refs, std::size_t n,
                            GroupProgress* progress, Emit&& emit) {
    dstd::Vector<Call> scratch;
    for (std::size_t j = 0; j < n; ++j) {
        const ChunkRef& ref = refs[j];
        const GroupReader::IdMap& m = maps[ref.part];
        auto& chunk = parts[ref.part].reader->chunks[ref.chunk];
        const Call* calls = chunk.mem.data();
        if (chunk.spilled) {
            auto file = mem.spill_file();
            if (!file) return dstd::Unexpected(file.error());
            scratch.resize(chunk.count);
            coro::BlockingRegion blocking;
            auto got = (*file)->read(chunk.offset, scratch.data(),
                                     chunk.count * sizeof(Call));
            if (!got) return fail_from(got.error());
            calls = scratch.data();
        }
        for (std::uint64_t k = 0; k < chunk.count; ++k) {
            const Call& c = calls[k];
            const std::uint64_t sq = ref.seq + k;
            const std::uint32_t proc = m.pid[c.proc];
            const Proc& p = r.procs[proc];
            if (p.set < 0 || !sets[static_cast<std::size_t>(p.set)].ok())
                continue;
            SortRec s{0, c.ts, c.dur, sq, proc, m.sid[c.name], m.sid[c.cat],
                      0, 0};
            if (c.ts >= p.start && c.ts + c.dur <= p.end) {
                s.group = 1;
                s.kind = c.gpu ? 1 : 0;
                s.lane = c.gpu ? gpu_lane(p, c) : c.tid;
            }
            if (auto st = emit(s); !st) return st;
        }
        if (progress) {
            progress->sorted.fetch_add(chunk.count, std::memory_order_relaxed);
            progress->updated();
        }
        chunk.mem = {};
        chunk.res.release();
    }
    return {};
}

// Tasks that replay a group too large for its sort buffer, each into sorted
// runs of its own; the sorter would write runs of that size anyway.
constexpr std::size_t REPLAY_TASKS = 16;

// Parts a group's processes are sorted and walked in, at most; see
// process_group.
constexpr std::size_t WALK_WAYS = 64;

// Replays every call in file order into the sorter of its process's part
// (process p into sorters[p % sorters.size()]). A group whose calls fit the
// sort buffer is replayed in one pass and sorted in memory. A larger one is
// split into REPLAY_TASKS ranges of chunks that are read, mapped and sorted at
// the same time, each with its part of the sort buffer, so the spilled chunks
// are read back in parallel. Each part's merge gives the same order either
// way, because the order is total.
coro::CoroTask<GResult<void>> replay(coro::Scope& ctx,
                                     dstd::Vector<FilePart>& parts,
                                     dstd::Vector<GroupReader::IdMap> maps,
                                     const GroupReader& r,
                                     const dstd::Deque<SetAcc>& sets,
                                     dstd::Deque<CallSorter>& sorters,
                                     GroupMem& mem, GroupProgress* progress) {
    const std::size_t ways = sorters.size();
    std::uint64_t calls = 0;
    const dstd::Vector<ChunkRef> refs = chunk_refs(parts, &calls);
    if (progress) progress->calls.store(calls, std::memory_order_relaxed);
    if (calls * sizeof(SortRec) <= mem.sort_budget || refs.size() < 2) {
        co_return replay_chunks(parts, maps, r, sets, mem, refs.data(),
                                refs.size(), progress,
                                [&](const SortRec& s) -> GResult<void> {
                                    auto added = sorters[s.proc % ways].add(s);
                                    if (!added) return fail_from(added.error());
                                    return {};
                                });
    }
    const std::size_t tasks = std::min(REPLAY_TASKS, refs.size());
    const std::size_t cap = std::max<std::size_t>(
        1024, mem.sort_budget / tasks / ways / sizeof(SortRec));
    // Contiguous ranges of about calls / tasks calls each.
    dstd::Vector<std::size_t> starts{0};
    for (std::size_t j = 1; j < refs.size() && starts.size() < tasks; ++j)
        if (refs[j].seq >= calls / tasks * starts.size()) starts.push_back(j);
    starts.push_back(refs.size());
    dstd::Vector<coro::SpawnFuture<GResult<void>>> runs;
    for (std::size_t t = 0; t + 1 < starts.size(); ++t) {
        const ChunkRef* first = refs.data() + starts[t];
        const std::size_t n = starts[t + 1] - starts[t];
        runs.push_back(ctx.spawn_future(
            [&parts, &maps, &r, &sets, &sorters, &mem, first, n, cap, ways,
             progress]() -> coro::CoroTask<GResult<void>> {
                dstd::Vector<dstd::Vector<SortRec>> bufs(ways);
                auto st =
                    replay_chunks(parts, maps, r, sets, mem, first, n, progress,
                                  [&](const SortRec& s) -> GResult<void> {
                                      const std::size_t w = s.proc % ways;
                                      auto& buf = bufs[w];
                                      if (buf.capacity() == 0) buf.reserve(cap);
                                      buf.push_back(s);
                                      if (buf.size() < cap) return {};
                                      auto added = sorters[w].add_run(buf);
                                      if (!added)
                                          return fail_from(added.error());
                                      return {};
                                  });
                for (std::size_t w = 0; st && w < ways; ++w) {
                    if (bufs[w].empty()) continue;
                    auto added = sorters[w].add_run(bufs[w]);
                    if (!added) st = fail_from(added.error());
                }
                co_return st;
            }));
    }
    auto done = co_await coro::when_all(std::move(runs));
    for (auto& st : done) {
        if (!st) {
            // The first error stands for the batch.
            for (const auto& other : done) other.discard();
            co_return std::move(st);
        }
    }
    co_return GResult<void>{};
}

}  // namespace

RunOutput::RunOutput(dstd::UniquePtr<Source> source)
    : source_(std::move(source)) {}
RunOutput::RunOutput(RunOutput&&) noexcept = default;
RunOutput& RunOutput::operator=(RunOutput&&) noexcept = default;
RunOutput::~RunOutput() = default;

bool RunOutput::next(dstd::String& head, dstd::String& body,
                     std::size_t bytes) {
    const std::size_t start = head.size() + body.size();
    const std::size_t items = source_->items();
    while (next_item_ < items &&
           head.size() + body.size() - start < std::max<std::size_t>(bytes, 1))
        source_->append(next_item_++, head, body);
    return head.size() + body.size() > start;
}

dstd::String RunOutput::lines() const {
    dstd::String out;
    for (std::size_t i = 0; i < source_->items(); ++i)
        source_->append(i, out, out);
    return out;
}

coro::CoroTask<GroupResult> process_group(coro::Scope& ctx, RunGroup group,
                                          std::uint64_t memory_share,
                                          GroupProgress* progress,
                                          const BorrowFn* borrow) {
    GroupResult result;
    if (progress) progress->enter(GroupProgress::Phase::Read);
    auto state = dstd::make_shared<GroupState>(std::move(group), memory_share);
    RunGroup& g = state->g;
    GroupMem& mem = state->mem;
    mem.borrow = borrow;
    GroupReader& r = state->r;
    auto skip_all = [&](dstd::StringView file, dstd::StringView reason) {
        for (const auto& s : g.sets)
            result.skips.push_back(
                {g.dir, dstd::String(file),
                 dstd::fmt<"{}: {}">(s.keys.papi_set, reason)});
    };
    if (!mem.open()) {
        skip_all("", "no memory pool is free for the group");
        co_return result;
    }

    const std::uint64_t total_slots =
        std::max<std::uint64_t>(1, (memory_share / 4) / READER_BYTES);
    coro::AsyncSemaphore slots(total_slots);
    dstd::Vector<coro::SpawnFuture<FilePart>> reads;
    reads.reserve(g.files.size());
    for (const auto& f : g.files)
        reads.push_back(ctx.spawn_future(
            [f, mem_ptr = &mem, slots_ptr = &slots, total_slots, progress]() {
                return read_file(f, mem_ptr, slots_ptr, total_slots, progress);
            }));
    auto parts = co_await coro::when_all(std::move(reads));
    if (progress) progress->enter(GroupProgress::Phase::Sort);

    dstd::Vector<GroupReader::IdMap> maps;
    maps.reserve(parts.size());
    for (auto& part : parts) {
        if (part.error) {
            result.over_budget = part.error->over_budget;
            skip_all(part.error->file, part.error->reason);
            co_return result;
        }
        maps.push_back(r.absorb(*part.reader));
    }

    auto prepared = [&]() -> GResult<void> {
        r.finish();
        for (const auto& s : g.sets) {
            auto csv = r.load_gpu_csv(s.gpu_csvs);
            if (!csv) return csv;
        }
        if (g.sets_from_counters) derive_sets(r, g);
        return assign_sets(r, g);
    }();
    if (!prepared) {
        result.over_budget = prepared.error().over_budget;
        skip_all(prepared.error().file, prepared.error().reason);
        co_return result;
    }

    // The processes go into `ways` parts, process p into part p % ways, so the
    // split and the merge order depend on the group alone and the output is
    // the same whatever the thread count. Each part is sorted and walked into
    // partial accumulators of its own, at the same time as the others, and
    // the partials are merged in part order.
    const std::size_t ways = std::min<std::size_t>(
        WALK_WAYS, std::max<std::size_t>(1, r.procs.size()));
    dstd::Vector<dstd::Deque<SetAcc>> partials(ways);
    for (std::size_t w = 0; w < ways; ++w)
        for (std::size_t i = 0; i < g.sets.size(); ++i)
            partials[w].emplace_back(r, g, static_cast<int>(i), mem, w == 0);
    dstd::Deque<CallSorter> sorters;
    for (std::size_t w = 0; w < ways; ++w)
        sorters.emplace_back(
            SortLess{}, std::max<std::uint64_t>(1, mem.sort_budget / ways));
    auto replayed = co_await replay(ctx, parts, std::move(maps), r, partials[0],
                                    sorters, mem, progress);
    if (!replayed) {
        result.over_budget = replayed.error().over_budget;
        skip_all(replayed.error().file, replayed.error().reason);
        co_return result;
    }
    // The walk reads no files and keeps no calls of its own: the readers'
    // quarter and the calls pool, empty once replayed, go to its state.
    memory::detail::PoolAccess::raise_limit(
        *mem.state,
        memory_share / 4 + (mem.calls->limit() - mem.calls->reserved()));
    if (progress) progress->enter(GroupProgress::Phase::Walk);
    dstd::Vector<coro::SpawnFuture<dstd::Result<void>>> walks;
    walks.reserve(ways);
    for (std::size_t w = 0; w < ways; ++w)
        walks.push_back(ctx.spawn_future(
            [&sorters, &partials, &r, w,
             progress]() -> coro::CoroTask<dstd::Result<void>> {
                dstd::Deque<SetAcc>& part_sets = partials[w];
                std::uint64_t fed = 0;
                auto walked = sorters[w].drain([&](const SortRec& s) {
                    part_sets[static_cast<std::size_t>(r.procs[s.proc].set)]
                        .feed(s);
                    if (progress && ++fed == CHUNK_CALLS) {
                        progress->walked.fetch_add(fed,
                                                   std::memory_order_relaxed);
                        progress->updated();
                        fed = 0;
                    }
                });
                if (progress)
                    progress->walked.fetch_add(fed, std::memory_order_relaxed);
                co_return walked;
            }));
    auto walked = co_await coro::when_all(std::move(walks));
    for (auto& st : walked) {
        if (!st) {
            // The first error stands for the walk.
            for (const auto& other : walked) other.discard();
            skip_all("", dstd::String(st.error().message()));
            co_return result;
        }
    }
    r.drop_launches();
    dstd::Deque<SetAcc>& sets = state->sets;
    sets = std::move(partials[0]);
    for (std::size_t w = 1; w < ways; ++w) {
        for (std::size_t i = 0; i < sets.size(); ++i)
            sets[i].merge(partials[w][i]);
        partials[w].clear();
    }

    result.spilled_bytes = mem.spilled_bytes();
    for (const auto& sorter : sorters) result.sort_runs += sorter.runs();
    parts.clear();
    for (auto& set : sets) {
        if (set.ok()) {
            set.prepare_output();
            result.runs.emplace_back(dstd::make_unique<SetSource>(state, &set));
        } else {
            result.over_budget = result.over_budget || set.error()->over_budget;
            result.skips.push_back(
                {g.dir, set.error()->file, set.error()->reason});
        }
    }
    co_return result;
}

}  // namespace dftracer::utils::domains::workload::genesis
