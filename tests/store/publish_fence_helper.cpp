// SPDX-License-Identifier: MIT
// One store process for test_publish_fence. It opens the store in argv[1],
// reads one command per line on stdin and answers one line on stdout: "OK"
// with the result, or "ERR" with the error.
//
// "open <dir>" makes the store in <dir> the one later commands use.
// "lockerrno <errno name> [times]", "noexchange 0|1", "failrename" and
// "failretire" set the test probes of the flock, the root exchange, the
// second rename of a replace and the rename of a retire; "failmove <n>"
// fails the n-th data file move of an adopt and "failundo <n>" the n-th move
// back; "failfloor 0|1" fails every floor read while set; "failretireof
// <root>" fails the next retire of that root; "movesupport <n>" takes away
// the rename that does not replace (1) and the hard link too (2) from the
// data file moves of an adopt, or reads its source as on another file system
// (3); "pid" says the
// process id. "bigput <ns> <scope> <key>" commits one value of 2 MiB,
// "closeall" runs Store::close_all() and "closeatexit" the close of every
// store at exit. "removetree <tree> [<root>...]" removes a tree with the
// roots it names, "sweep <tree>" sweeps the leftover containers of its
// removals and "crash" ends the process at once.
//
// "pause <point>[#<n>] <command>" runs the command and stops it at the probe
// point, at its n-th pass when given, with "PAUSED"; while it stops, each line
// but "GO" runs as a command. A "bg" command that paused goes on at "GO
// <point>", so two can stop at once. "report <point> <command>" says "AT
// <point>" when the command reaches the point and does not stop it. "bg
// <command>" runs the command on a thread of its own and answers "BG" with its
// reply when it ends.
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/store/store.h>
#include <dftracer/utils/store/transaction.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <mutex>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::store;

namespace {

dstd::ByteView view_of(dstd::StringView bytes) {
    return {bytes.data(), bytes.size()};
}

dstd::String to_string(dstd::ByteView bytes) {
    return dstd::String(reinterpret_cast<const char*>(bytes.data()),
                        bytes.size());
}

std::mutex g_say_mutex;

void say(dstd::StringView line) {
    dstd::String out(line);
    out += '\n';
    std::lock_guard<std::mutex> lock(g_say_mutex);
    std::size_t done = 0;
    while (done < out.size()) {
        const ssize_t wrote = ::write(1, out.data() + done, out.size() - done);
        if (wrote <= 0) std::_Exit(3);
        done += static_cast<std::size_t>(wrote);
    }
}

bool read_line(dstd::String& line) {
    line.clear();
    char c = 0;
    for (;;) {
        const ssize_t got = ::read(0, &c, 1);
        if (got <= 0) return !line.empty();
        if (c == '\n') return true;
        line += c;
    }
}

dstd::Vector<dstd::String> words_of(dstd::StringView line) {
    dstd::Vector<dstd::String> words;
    dstd::String word;
    for (const char c : line) {
        if (c == ' ') {
            if (!word.empty()) words.push_back(std::move(word));
            word.clear();
            continue;
        }
        word += c;
    }
    if (!word.empty()) words.push_back(std::move(word));
    return words;
}

template <typename T>
coro::TaskResult<T> run(coro::CoroTask<T> task) {
    return default_runtime().submit(std::move(task)).get();
}

/// The number that is all of `text`; anything else ends the helper.
std::uint64_t number_of(dstd::StringView text) {
    const auto number = dstd::from_chars<std::uint64_t>(text);
    if (!number) std::_Exit(7);
    return *number;
}

dstd::String error_line(const dstd::Error& error) {
    return dstd::fmt<"ERR {} {}">(static_cast<int>(error.condition()),
                                  error.format());
}

class Session;
Session* g_session = nullptr;
dstd::String handle_line(dstd::Span<const dstd::String> words);

#if DFTRACER_UTILS_TEST_PROBES
constexpr int NO_POINT = -1;
std::atomic<int> g_pause_at{NO_POINT};
std::atomic<int> g_report_at{NO_POINT};
/// Passes of the pause point to let go by before the pause.
std::atomic<int> g_pause_skip{0};

int point_of(dstd::StringView name) {
    using internal::FencePoint;
    struct Named {
        dstd::StringView name;
        FencePoint point;
    };
    static constexpr Named NAMES[] = {
        {"held", FencePoint::Held},
        {"packstaged", FencePoint::PackStaged},
        {"contended", FencePoint::Contended},
        {"batchchecked", FencePoint::BatchChecked},
        {"installstaged", FencePoint::InstallStaged},
        {"replaced", FencePoint::Replaced},
        {"localwait", FencePoint::LocalWait},
        {"closesettled", FencePoint::CloseSettled},
        {"replacemoved", FencePoint::ReplaceMoved},
        {"adoptheld", FencePoint::AdoptHeld},
        {"drained", FencePoint::Drained},
        {"stagederase", FencePoint::StagedErase},
        {"flushsettled", FencePoint::FlushSettled},
        {"pendingdrained", FencePoint::PendingDrained},
        {"admitted", FencePoint::Admitted},
        {"landwait", FencePoint::LandWait},
        {"writerchecked", FencePoint::WriterChecked},
        {"adoptmoved", FencePoint::AdoptMoved},
        {"retireheld", FencePoint::RetireHeld},
        {"closerecorded", FencePoint::CloseRecorded},
        {"packproved", FencePoint::PackProved},
        {"retirelocked", FencePoint::RetireLocked},
        {"closewait", FencePoint::CloseWait},
        {"footermarked", FencePoint::FooterMarked},
        {"bigwrite", FencePoint::BigWrite},
        {"closesyncing", FencePoint::CloseSyncing},
        {"retiremoved", FencePoint::RetireMoved},
        {"flushrecorded", FencePoint::FlushRecorded},
        {"ticketsync", FencePoint::TicketSync},
        {"releasewait", FencePoint::ReleaseWait},
        {"bigplaced", FencePoint::BigPlaced},
        {"treemoved", FencePoint::TreeMoved},
        {"lifecyclewait", FencePoint::LifecycleWait},
        {"closestart", FencePoint::CloseStart},
        {"queuedsync", FencePoint::QueuedSync},
        {"flushjoined", FencePoint::FlushJoined},
        {"closelastrecord", FencePoint::CloseLastRecord},
        {"closediscard", FencePoint::CloseDiscard},
        {"treelocked", FencePoint::TreeLocked},
        {"adoptchecked", FencePoint::AdoptChecked},
        {"closerundone", FencePoint::CloseRunDone},
        {"floorschecked", FencePoint::FloorsChecked},
        {"removalstaged", FencePoint::RemovalStaged},
        {"rootslocked", FencePoint::RootsLocked},
        {"deleteread", FencePoint::DeleteRead},
        {"registryscan", FencePoint::RegistryScan},
        {"fencedviewread", FencePoint::FencedViewRead},
        {"deleteopened", FencePoint::DeleteOpened},
        {"deletelisted", FencePoint::DeleteListed},
        {"deletecleared", FencePoint::DeleteCleared},
    };
    for (const Named& named : NAMES) {
        if (named.name == name) return static_cast<int>(named.point);
    }
    std::_Exit(6);
}
#endif

// A command that paused waits for "GO <point>" or a bare "GO", which the
// reader of stdin hands over.
std::mutex g_go_mutex;
std::condition_variable g_go_cv;
int g_go = 0;

/// A bare "GO" lets one waiting command go on.
void go_any() {
    {
        std::lock_guard<std::mutex> lock(g_go_mutex);
        ++g_go;
    }
    g_go_cv.notify_one();
}

/// Waits for a bare "GO".
void wait_go() {
    std::unique_lock<std::mutex> lock(g_go_mutex);
    g_go_cv.wait(lock, [] { return g_go > 0; });
    --g_go;
}

#if DFTRACER_UTILS_TEST_PROBES
int g_go_at[256] = {};

/// "GO <point>" lets the paused "bg" command at that point go on.
void go_at(dstd::StringView name) {
    {
        std::lock_guard<std::mutex> lock(g_go_mutex);
        ++g_go_at[point_of(name)];
    }
    g_go_cv.notify_all();
}

void probe(internal::FencePoint point) {
    const int at = static_cast<int>(point);
    int expected = at;
    if (g_report_at.compare_exchange_strong(expected, NO_POINT)) {
        say(dstd::fmt<"AT {}">(at));
    }
    if (g_pause_at.load() != at) return;
    if (g_pause_skip.load() > 0) {
        g_pause_skip.fetch_sub(1);
        return;
    }
    expected = at;
    if (!g_pause_at.compare_exchange_strong(expected, NO_POINT)) return;
    say("PAUSED");
    std::unique_lock<std::mutex> lock(g_go_mutex);
    g_go_cv.wait(lock, [at] { return g_go_at[at] > 0 || g_go > 0; });
    if (g_go_at[at] > 0) {
        --g_go_at[at];
    } else {
        --g_go;
    }
}
#endif

class Session {
   public:
    explicit Session(Store store) : store_(std::move(store)) {}

    dstd::String handle(dstd::Span<const dstd::String> w) {
        const dstd::String& cmd = w[0];
#if DFTRACER_UTILS_TEST_PROBES
        if ((cmd == "pause" || cmd == "report") && w.size() > 2) {
            // "<point>#<n>" pauses at the n-th pass of the point.
            const dstd::StringView word = w[1];
            const std::size_t hash = word.find('#');
            const int point = point_of(word.substr(0, hash));
            if (cmd == "pause") {
                g_pause_skip.store(
                    hash == dstd::StringView::npos
                        ? 0
                        : static_cast<int>(number_of(word.substr(hash + 1))) -
                              1);
                g_pause_at.store(point);
            } else {
                g_report_at.store(point);
            }
            return handle(w.subspan(2));
        }
#endif
        if (cmd == "bg" && w.size() > 1) {
            dstd::Vector<dstd::String> rest(w.begin() + 1, w.end());
            dstd::Thread([this, rest = std::move(rest)] {
                say(dstd::fmt<"BG {}">(handle(
                    dstd::Span<const dstd::String>(rest.data(), rest.size()))));
            }).detach();
            return "OK";
        }
        if (cmd == "touch") {
            Batch batch = store_.batch(ns(w[1]), scope(w[2]));
            (void)batch;
            return "OK";
        }
        if (cmd == "empty") {
            Batch batch = store_.batch(ns(w[1]), scope(w[2]));
            return done(run(store_.commit(std::move(batch))));
        }
        if (cmd == "stage") {
            Batch batch = store_.building_batch(ns(w[1]), scope(w[2]));
            batch.put(view_of(w[3]), view_of(w[4]));
            return done(run(store_.commit(std::move(batch))));
        }
        if (cmd == "stageerase") {
            Batch batch = store_.building_batch(ns(w[1]), scope(w[2]));
            batch.erase(view_of(w[3]));
            return done(run(store_.commit(std::move(batch))));
        }
        if (cmd == "publish") {
            const Namespace held = ns(w[1]);
            const ScopeKey key = scope(w[2]);
            Publish target{&held,      &key, 0, nullptr, Publish::Change::Ready,
                           w[3] == "1"};
            return done(
                run(store_.publish(dstd::Span<const Publish>(&target, 1))));
        }
        if (cmd == "pubns") return publish_in(w);
        if (cmd == "infons") return info_in(w);
        if (cmd == "put" || cmd == "putnf") {
            Batch batch = store_.batch(ns(w[1]), scope(w[2]));
            batch.put(view_of(w[3]), view_of(w[4]));
            auto committed = run(store_.commit(std::move(batch)));
            if (!committed || cmd == "putnf") return done(committed);
            return done(run(store_.flush()));
        }
        if (cmd == "bigput") {
            // One value of 2 MiB, which goes to the data file at commit.
            Batch batch = store_.batch(ns(w[1]), scope(w[2]));
            const dstd::String value(std::size_t{2} << 20, 'b');
            batch.put(view_of(w[3]), view_of(value));
            return done(run(store_.commit(std::move(batch))));
        }
        if (cmd == "putmany") {
            // "<prefix><i>" for i below the count, each with 100 bytes.
            Batch batch = store_.batch(ns(w[1]), scope(w[2]));
            const dstd::String value(100, 'v');
            const std::uint64_t count = number_of(w[4]);
            for (std::uint64_t i = 0; i < count; ++i) {
                const dstd::String key = dstd::fmt<"{}{}">(w[3], i);
                batch.put(view_of(key), view_of(value));
            }
            return done(run(store_.commit(std::move(batch))));
        }
        if (cmd == "drop") return done(store_.drop(ns(w[1]), scope(w[2])));
        if (cmd == "fail") {
            return done(store_.fail(ns(w[1]), scope(w[2]), number_of(w[3])));
        }
        if (cmd == "erase") {
            dstd::String end = w[3];
            end += '\0';
            return done(store_.erase(ns(w[1]), scope(w[2]), view_of(w[3]),
                                     view_of(end)));
        }
        if (cmd == "flush") return done(run(store_.flush()));
        if (cmd == "close") return done(run(store_.close()));
        if (cmd == "closeall") return done(Store::close_all());
        if (cmd == "info") {
            auto view = fresh();
            if (!view) return error_line(view.error());
            const CopyInfo info = view->copy_info(ns(w[1]), scope(w[2]));
            return dstd::fmt<"OK {} {}">(static_cast<int>(info.state),
                                         info.generation);
        }
        if (cmd == "gens") return generations(w[1], w[2]);
        if (cmd == "get") {
            auto view = fresh();
            if (!view) return error_line(view.error());
            auto found = view->get(ns(w[1]), scope(w[2]), view_of(w[3]));
            if (!found) return error_line(found.error());
            if (!found->has_value()) return "OK -";
            return dstd::fmt<"OK {}">(to_string((*found)->bytes()));
        }
        if (cmd == "pack") {
            PackOptions options;
            options.keep_seconds = 0;
            auto packed = run(store_.pack(options));
            if (!packed) return error_line(packed.error());
            return dstd::fmt<"OK {} {}">(packed->copies_written,
                                         packed->copies_skipped);
        }
        if (cmd == "replace") {
            return done(internal::replace_dir(dstd::PathView(w[1]),
                                              dstd::PathView(w[2])));
        }
        if (cmd == "install") {
            auto installed = internal::install_dir(dstd::PathView(w[1]),
                                                   dstd::PathView(w[2]));
            if (!installed.has_value()) return error_line(installed.error());
            return *installed ? "OK won" : "OK lost";
        }
        if (cmd == "adopt") {
            auto adopted =
                Store::adopt(dstd::PathView(w[1]), dstd::PathView(w[2]));
            if (!adopted) return error_line(adopted.error());
            return "OK";
        }
        if (cmd == "adoptretire") {
            auto adopted = internal::adopt_retire(dstd::PathView(w[1]),
                                                  dstd::PathView(w[2]));
            if (!adopted) return error_line(adopted.error());
            return "OK";
        }
        if (cmd == "removeroot") {
            auto removed = internal::remove_root(dstd::PathView(w[1]));
            if (!removed.has_value()) return error_line(removed.error());
            return *removed ? "OK removed" : "OK absent";
        }
        if (cmd == "removetree") {
            dstd::Vector<dstd::PathView> roots;
            for (std::size_t at = 2; at < w.size(); ++at) {
                roots.push_back(dstd::PathView(w[at]));
            }
            auto removed = internal::remove_tree(
                dstd::PathView(w[1]),
                dstd::Span<const dstd::PathView>(roots.data(), roots.size()));
            if (!removed) return error_line(removed.error());
            return "OK";
        }
        if (cmd == "sweep") {
            return done(internal::sweep_removed(dstd::PathView(w[1])));
        }
        if (cmd == "crash") std::_Exit(0);
        if (cmd == "open") {
            auto opened = Store::open(dstd::PathView(w[1]));
            if (!opened) return error_line(opened.error());
            store_ = std::move(*opened);
            return "OK";
        }
        if (cmd == "pid")
            return dstd::fmt<"OK {}">(static_cast<long>(::getpid()));
#if DFTRACER_UTILS_TEST_PROBES
        if (cmd == "lockerrno") {
            const int error = w[1] == "enolck"    ? ENOLCK
                              : w[1] == "enotsup" ? ENOTSUP
                                                  : 0;
            const auto times =
                w.size() > 2 ? static_cast<std::uint32_t>(number_of(w[2])) : 0U;
            internal::set_lock_errno(error, times);
            return "OK";
        }
        if (cmd == "noexchange") {
            internal::set_no_exchange(w[1] == "1");
            return "OK";
        }
        if (cmd == "failrename") {
            internal::fail_next_second_rename();
            return "OK";
        }
        if (cmd == "failretire") {
            internal::fail_next_retire_rename();
            return "OK";
        }
        if (cmd == "failmove") {
            internal::fail_data_move(
                static_cast<std::uint32_t>(number_of(w[1])));
            return "OK";
        }
        if (cmd == "failundo") {
            internal::fail_undo_move(
                static_cast<std::uint32_t>(number_of(w[1])));
            return "OK";
        }
        if (cmd == "failfloor") {
            internal::fail_floor_reads(w[1] == "1");
            return "OK";
        }
        if (cmd == "failretireof") {
            internal::fail_retire_rename_of(dstd::PathView(w[1]));
            return "OK";
        }
        if (cmd == "movesupport") {
            internal::set_data_move_support(static_cast<int>(number_of(w[1])));
            return "OK";
        }
        if (cmd == "closeatexit") {
            internal::close_all_at_exit();
            return "OK";
        }
#endif
        if (cmd == "groups") return groups(w[1], w[2]);
        return "ERR unknown command";
    }

   private:
    // Two groups of one publish: the first expects scope `first` as this
    // process read it before the pause, the second expects nothing.
    dstd::String groups(dstd::StringView first, dstd::StringView second) {
        const Namespace held = ns("raw");
        const ScopeKey a = scope(first);
        const ScopeKey b = scope(second);
        auto before = fresh();
        if (!before) return error_line(before.error());
        auto seen = internal::mark(*before, held, a);
        if (!seen) return error_line(seen.error());
        const std::uint64_t build = Store::new_build();
        for (const ScopeKey* key : {&a, &b}) {
            Batch batch = store_.building_batch(held, *key, build);
            batch.put(view_of("k"), view_of("grouped"));
            auto committed = run(store_.commit(std::move(batch)));
            if (!committed) return error_line(committed.error());
        }
        say("READY");
        wait_go();
        const OwnedPublish first_target{
            Publish{&held, &a, 0, nullptr, Publish::Change::Ready}, build};
        const OwnedPublish second_target{
            Publish{&held, &b, 0, nullptr, Publish::Change::Ready}, build};
        const internal::ScopeExpect expect{&held, &a, std::move(*seen)};
        internal::PublishGroup parts[2];
        parts[0].targets = dstd::Span<const OwnedPublish>(&first_target, 1);
        parts[0].expects = dstd::Span<const internal::ScopeExpect>(&expect, 1);
        parts[1].targets = dstd::Span<const OwnedPublish>(&second_target, 1);
        auto results = run(internal::publish_groups(
            store_, dstd::Span<const internal::PublishGroup>(parts, 2)));
        store_.abandon(build);
        if (!results) return error_line(results.error());
        const auto word = [](const dstd::Expected<void, dstd::Error>& r) {
            if (r) return dstd::String("ok");
            return dstd::String(internal::is_conflict(r.error()) ? "conflict"
                                                                 : "error");
        };
        return dstd::fmt<"OK {} {}">(word((*results)[0]), word((*results)[1]));
    }

    // The generation of each copy of the scope that reads see, oldest first.
    dstd::String generations(dstd::StringView name, dstd::StringView path) {
        auto view = fresh();
        if (!view) return error_line(view.error());
        auto seen = internal::mark(*view, ns(name), scope(path));
        if (!seen) return error_line(seen.error());
        // Four words for the scope, then eight per copy, the fourth of which
        // is its generation.
        constexpr std::size_t HEAD = 4;
        constexpr std::size_t PER_COPY = 8;
        constexpr std::size_t GENERATION = 3;
        dstd::String out("OK");
        const dstd::Vector<std::uint64_t>& words = seen->words;
        for (std::size_t at = HEAD; at + PER_COPY <= words.size();
             at += PER_COPY) {
            out += dstd::fmt<" {}">(words[at + GENERATION]);
        }
        return out;
    }

    // <namespace> <format version> <shared 0|1>: a namespace this helper
    // does not name.
    dstd::Expected<Namespace, dstd::Error> named(
        dstd::Span<const dstd::String> w) {
        NamespaceSpec spec;
        spec.name = w[1];
        spec.format_version = static_cast<std::uint32_t>(number_of(w[2]));
        spec.shared = w[3] == "1";
        return store_.ns(spec);
    }

    // infons <namespace> <format version> <shared 0|1> <scope>
    dstd::String info_in(dstd::Span<const dstd::String> w) {
        auto made = named(w);
        if (!made) return error_line(made.error());
        auto view = fresh();
        if (!view) return error_line(view.error());
        const CopyInfo info = view->copy_info(*made, scope(w[4]));
        return dstd::fmt<"OK {} {}">(static_cast<int>(info.state),
                                     info.generation);
    }

    // pubns <namespace> <format version> <shared 0|1> <scope> <key> <value>:
    // a published copy.
    dstd::String publish_in(dstd::Span<const dstd::String> w) {
        auto made = named(w);
        if (!made) return error_line(made.error());
        const bool shared = w[3] == "1";
        const ScopeKey key = scope(w[4]);
        Batch batch = store_.building_batch(*made, key);
        batch.put(view_of(w[5]), view_of(w[6]));
        auto committed = run(store_.commit(std::move(batch)));
        if (!committed) return error_line(committed.error());
        Publish target{&*made, &key, 0, nullptr, Publish::Change::Ready,
                       shared};
        return done(run(store_.publish(dstd::Span<const Publish>(&target, 1))));
    }

    Namespace ns(dstd::StringView name) {
        NamespaceSpec spec;
        spec.name = dstd::fmt<"dftu.fence.{}">(name);
        spec.shared = name == "shared";
        spec.durable = name == "durable";
        auto made = store_.ns(spec);
        if (!made) std::_Exit(5);
        return *made;
    }

    // "@root" is the scope of the whole store.
    static ScopeKey scope(dstd::StringView path) {
        return path == "@root" ? ScopeKey::root() : ScopeKey::file(path);
    }

    dstd::Expected<Snapshot, dstd::Error> fresh() {
        auto refreshed = store_.refresh();
        if (!refreshed) return dstd::Unexpected<dstd::Error>(refreshed.error());
        return store_.snapshot();
    }

    static dstd::String done(const dstd::Expected<void, dstd::Error>& result) {
        return result ? dstd::String("OK") : error_line(result.error());
    }

    Store store_;
};

dstd::String handle_line(dstd::Span<const dstd::String> words) {
    return g_session->handle(words);
}

// One thread reads stdin. It hands a command to the main thread while the
// main thread runs none; else, as while a command of the main thread is
// paused, it runs the command itself.
std::mutex g_lines_mutex;
std::condition_variable g_lines_cv;
dstd::Vector<dstd::String> g_lines;
bool g_lines_end = false;
/// From the hand-over of a command to the main thread until its reply.
bool g_main_busy = false;

void read_stdin() {
    dstd::String line;
    while (read_line(line)) {
        const dstd::Vector<dstd::String> words = words_of(line);
        if (words.empty()) continue;
        if (words[0] == "GO") {
#if DFTRACER_UTILS_TEST_PROBES
            if (words.size() > 1) {
                go_at(words[1]);
                continue;
            }
#endif
            go_any();
            continue;
        }
        {
            std::lock_guard<std::mutex> lock(g_lines_mutex);
            if (!g_main_busy || words[0] == "quit") {
                g_main_busy = true;
                g_lines.push_back(line);
                g_lines_cv.notify_one();
                if (words[0] == "quit") return;
                continue;
            }
        }
        say(handle_line(
            dstd::Span<const dstd::String>(words.data(), words.size())));
    }
    std::lock_guard<std::mutex> lock(g_lines_mutex);
    g_lines_end = true;
    g_lines_cv.notify_one();
}

}  // namespace

int main(int argc, char** argv) {
    if (argc < 2) return 2;
#if DFTRACER_UTILS_TEST_PROBES
    internal::set_fence_probe(&probe);
#endif
    auto opened = Store::open(dstd::PathView(argv[1]));
    if (!opened) {
        say(error_line(opened.error()));
        return 1;
    }
    Session session(std::move(*opened));
    g_session = &session;
    say("OK");
    dstd::Thread(read_stdin).detach();
    for (;;) {
        dstd::String line;
        {
            std::unique_lock<std::mutex> lock(g_lines_mutex);
            g_lines_cv.wait(lock,
                            [] { return !g_lines.empty() || g_lines_end; });
            if (g_lines.empty()) break;
            line = std::move(g_lines.front());
            g_lines.erase(g_lines.begin());
        }
        const dstd::Vector<dstd::String> words = words_of(line);
        if (words[0] == "quit") break;
        const dstd::String reply = session.handle(
            dstd::Span<const dstd::String>(words.data(), words.size()));
        {
            std::lock_guard<std::mutex> lock(g_lines_mutex);
            g_main_busy = false;
        }
        say(reply);
    }
    return 0;
}
