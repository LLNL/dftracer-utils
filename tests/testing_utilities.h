// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_TESTING_UTILITIES_H
#define DFTRACER_UTILS_TESTS_TESTING_UTILITIES_H

#ifdef __cplusplus
#include <dftracer/utils/common/config.h>
#include <dftracer/utils/dstd/ascii.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/temp_dir.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <fcntl.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <functional>
#include <type_traits>

#ifdef DFTRACER_UTILS_VALGRIND_MODE
#include <valgrind/memcheck.h>
#endif

extern "C" {
#endif

// `n`, or under Valgrind `n / d` but at least `floor`. C++ tests only.
#ifdef __cplusplus
#ifdef DFTRACER_UTILS_VALGRIND_MODE
#define DFTRACER_UTILS_VALGRIND_SCALE_MIN(n, d, floor)             \
    ((size_t)(n) / (size_t)(d) < (size_t)(floor) ? (size_t)(floor) \
                                                 : (size_t)(n) / (size_t)(d))
#else
#define DFTRACER_UTILS_VALGRIND_SCALE_MIN(n, d, floor) ((size_t)(n))
#endif
#define DFTRACER_UTILS_VALGRIND_SCALE(n, d) \
    DFTRACER_UTILS_VALGRIND_SCALE_MIN(n, d, 10)
#endif

// C API for testing utilities
typedef struct test_environment* test_environment_handle_t;

/**
 * Create a test environment with default number of lines (100)
 */
test_environment_handle_t test_environment_create(void);

/**
 * Create a test environment with specified number of lines
 */
test_environment_handle_t test_environment_create_with_lines(size_t lines);

/**
 * Destroy a test environment and clean up resources
 */
void test_environment_destroy(test_environment_handle_t env);

/**
 * Check if test environment is valid
 */
int test_environment_is_valid(test_environment_handle_t env);

/**
 * Get the test directory path
 * Returns a pointer to internal string - do not free
 */
const char* test_environment_get_dir(test_environment_handle_t env);

/**
 * Archive formats supported by the test environment
 */
typedef enum { TestFormatGzip = 0 } test_format_t;

/**
 * Create a test gzip file and return the path
 * Returns allocated string - caller must free
 */
char* test_environment_create_test_gzip_file(test_environment_handle_t env);

/**
 * Create a dftracer trace (.gz) of `event_count` events and return the path
 * Returns allocated string - caller must free
 */
char* test_environment_create_dft_gzip_file(test_environment_handle_t env,
                                            int event_count);

/**
 * Create a test file with specified format and return the path
 * Returns allocated string - caller must free
 */
char* test_environment_create_test_file_with_format(
    test_environment_handle_t env, test_format_t format);

/**
 * Get the `.dftindex` path for a given gzip file
 * Returns allocated string - caller must free
 */
char* test_environment_get_index_path(test_environment_handle_t env,
                                      const char* gz_file);

/**
 * Compress a file to gzip format
 * Returns 1 on success, 0 on failure
 */
int compress_file_to_gzip_c(const char* input_file, const char* output_file);

size_t mb_to_b(double mb);

/**
 * Generate a unique path for temporary tests.
 * Returns allocated string - caller must free
 */
char* test_make_unique_test_path(const char* name);

#ifdef __cplusplus
}

namespace dftu_utils_test {

enum class Format { Gzip = 0 };

inline std::size_t valgrind_scale(std::size_t n,
                                  [[maybe_unused]] std::size_t divisor = 10) {
#ifdef DFTRACER_UTILS_VALGRIND_MODE
    return std::max(std::size_t(10), n / divisor);
#else
    return n;
#endif
}

inline int valgrind_threads(int n) {
#ifdef DFTRACER_UTILS_VALGRIND_MODE
    return std::min(n, 2);
#else
    return n;
#endif
}

/// Ends a forked child with `code`. A child keeps only the thread that forked,
/// so under Valgrind its exit leak check reports what the parent's pool
/// threads held (thread locals, thread arguments) and turns the exit code into
/// 1. Reports of the child's own code, up to this call, stay on; only the
/// exit leak check is turned off.
[[noreturn]] inline void exit_forked_child(int code) {
#ifdef DFTRACER_UTILS_VALGRIND_MODE
    VALGRIND_CLO_CHANGE("--leak-check=no");
#endif
    ::_exit(code);
}

/// The file descriptors of this process that are open now, below 1024.
inline int open_descriptor_count() {
    int open = 0;
    for (int fd = 0; fd < 1024; ++fd)
        if (::fcntl(fd, F_GETFD) != -1) ++open;
    return open;
}

/// Removes `path` when this process exits normally, so a test that never
/// cleans up leaves nothing in the temp directory. A forked child that calls
/// exit() leaves its parent's paths alone.
void remember_test_path(const dftracer::utils::dstd::Path& path);

inline dftracer::utils::dstd::Path make_unique_test_path(
    dftracer::utils::dstd::StringView name) {
    static std::atomic<unsigned long long> counter{0};
    // The pid is what keeps concurrently running test processes apart. None
    // of the other components do: steady_clock reads the same on processes
    // started in the same tick, the main thread's id hashes identically in
    // every process, and the counter restarts at 0. Two processes agreeing on
    // a path means one TestEnvironment destructor removes the other's fixture
    // mid-test, which surfaces as a file that was just written having
    // vanished.
    const auto pid = static_cast<unsigned long long>(::getpid());
    const auto now = std::chrono::duration_cast<std::chrono::nanoseconds>(
                         dftracer::utils::dstd::steady_now().time_since_epoch())
                         .count();
    const auto tid =
        dftracer::utils::dstd::Hash<dftracer::utils::dstd::Thread::Id>{}(
            dftracer::utils::dstd::Thread::current_id());
    const auto unique_id = dftracer::utils::dstd::to_string(pid) + "_" +
                           dftracer::utils::dstd::to_string(now) + "_" +
                           dftracer::utils::dstd::to_string(tid) + "_" +
                           dftracer::utils::dstd::to_string(
                               counter.fetch_add(1, std::memory_order_relaxed));
    dftracer::utils::dstd::Path path =
        dftracer::utils::dstd::fs::temp_directory() /
        (dftracer::utils::dstd::String(name) + "_" + unique_id);
    remember_test_path(path);
    return path;
}

/// `path` as one command line argument.
inline dftracer::utils::dstd::String cli_arg(
    dftracer::utils::dstd::PathView path) {
    return dftracer::utils::dstd::String(path.str());
}

/// `path` with `suffix` appended to its last component.
inline dftracer::utils::dstd::Path with_suffix(
    dftracer::utils::dstd::PathView path,
    dftracer::utils::dstd::StringView suffix) {
    return dftracer::utils::dstd::Path(
        dftracer::utils::dstd::fmt<"{}{}">(path, suffix));
}

/// Write `content` as a gzip trace at `path` and return that path. Traces
/// must be gzip, so fixtures that used to be written as plain .pfw go
/// through this.
dftracer::utils::dstd::Path write_gz_trace(
    dftracer::utils::dstd::CStringView path,
    dftracer::utils::dstd::StringView content);

/// Like write_gz_trace, but in stored (uncompressed) deflate blocks written
/// here, so the file has the same bytes whichever zlib the process loads. For
/// tests that compare an index with recorded digests.
dftracer::utils::dstd::Path write_stored_gz_trace(
    dftracer::utils::dstd::PathView path,
    dftracer::utils::dstd::StringView content);

bool compress_file_to_gzip(dftracer::utils::dstd::PathView input_file,
                           dftracer::utils::dstd::CStringView output_file);

/// Like compress_file_to_gzip but emits a multi-member gzip: the input is
/// split into `member_bytes`-sized uncompressed chunks, each written as an
/// independent gzip stream and concatenated. The reader seeks random access
/// by member, so multi-member output keeps a read from re-inflating the whole
/// file to reach a mid-file offset.
bool compress_file_to_gzip_multimember(
    dftracer::utils::dstd::PathView input_file,
    dftracer::utils::dstd::PathView output_file, std::size_t member_bytes);

/// Build the index for a single gzip trace via the batch pipeline, blocking.
/// Returns true if indexed or already up to date. Empty `index_dir` writes
/// next to the trace; a 0 checkpoint size means the default.
bool build_index(dftracer::utils::dstd::PathView gz,
                 dftracer::utils::dstd::PathView index_dir = "",
                 std::size_t checkpoint_size = 0);

class TestEnvironment {
   public:
    TestEnvironment() : TestEnvironment(100, Format::Gzip) {}
    TestEnvironment(std::size_t lines) : TestEnvironment(lines, Format::Gzip) {}
    TestEnvironment(std::size_t lines, Format format);
    TestEnvironment(const TestEnvironment&) = delete;
    TestEnvironment& operator=(const TestEnvironment&) = delete;
    ~TestEnvironment();

    const dftracer::utils::dstd::Path& dir() const;
    bool is_valid() const;
    dftracer::utils::dstd::Path
    create_test_file();  // Format-aware file creation
    dftracer::utils::dstd::Path create_test_gzip_file();
    dftracer::utils::dstd::Path get_index_path(
        dftracer::utils::dstd::PathView gz_file);
    Format format() const { return format_; }

    // DFTracer-specific test file creation
    dftracer::utils::dstd::Path create_dft_test_file(int event_count = 100);
    dftracer::utils::dstd::Path create_dft_test_gzip_file(
        int event_count = 100);

    // Multi-run trace: `run_count` app spans (one pid each), separated by
    // `gap_us` idle time. Returns the .pfw.gz path.
    dftracer::utils::dstd::Path create_dft_multirun_gzip_file(
        int run_count, std::uint64_t run_us = 10000,
        std::uint64_t gap_us = 5000);

   private:
    std::size_t line_count_;
    dftracer::utils::dstd::Path test_dir_;
    Format format_;

    dftracer::utils::dstd::Path create_test_gzip_file_impl();
};

// -- Running a built binary from a test --

// Run `binary` with `args` (no shell). Returns the exit code, or -1 on failure.
// Everything between fork and exec must be async-signal-safe, which is why the
// argv is built before the fork. A test process that links a threaded runtime
// cannot use this at all: use posix_spawn there.
inline int run_process(
    dftracer::utils::dstd::CStringView binary,
    dftracer::utils::dstd::Span<const dftracer::utils::dstd::String> args) {
    // A fixed array, so the forked child (which exits with _exit and never
    // unwinds) holds no heap block of its own for a leak checker to count.
    constexpr std::size_t MAX_ARGS = 64;
    if (args.size() + 2 > MAX_ARGS) return -1;
    const char* argv[MAX_ARGS];
    std::size_t n = 0;
    argv[n++] = binary.c_str();
    for (const auto& a : args) argv[n++] = a.c_str();
    argv[n] = nullptr;
    pid_t pid = ::fork();
    if (pid < 0) return -1;
    if (pid == 0) {
        ::execv(binary.c_str(), const_cast<char* const*>(argv));
        ::_exit(127);
    }
    int status = 0;
    ::waitpid(pid, &status, 0);
    return WIFEXITED(status) ? WEXITSTATUS(status) : -1;
}

// Locate a built binary by name: prefer $env_name (set by CMake), else search
// the common build-output locations relative to the test's working directory.
inline dftracer::utils::dstd::String find_binary_by_name(
    dftracer::utils::dstd::CStringView env_name,
    dftracer::utils::dstd::StringView name) {
    const auto env_path = dftracer::utils::common::Env::get(env_name);
    if (env_path.has_value()) {
        const dftracer::utils::dstd::String path(*env_path);
        if (::access(path.c_str(), X_OK) == 0) return path;
    }
    for (const dftracer::utils::dstd::String prefix :
         {"./", "../", "../../", "../bin/", "../../bin/"}) {
        dftracer::utils::dstd::String path = prefix;
        path += name;
        if (::access(path.c_str(), X_OK) == 0) return path;
    }
    return "";
}

/// Point LD_LIBRARY_PATH at the build tree's lib dirs so a binary exec'd from
/// a test finds the shared libraries it was linked against. `binary` is the
/// path the build root is derived from.
void set_test_library_path(dftracer::utils::dstd::StringView binary);

/// Run `binary` with `args`, capturing what it writes to stdout (and to stderr
/// too when `capture_stderr`). Returns the captured text; writes the exit code
/// to `exit_code` when it is not NULL, or -1 if the process did not exit
/// normally. The output is read to EOF before the wait, so a child that writes
/// more than a pipe buffer does not deadlock.
dftracer::utils::dstd::String run_process_capture(
    dftracer::utils::dstd::CStringView binary,
    dftracer::utils::dstd::Span<const dftracer::utils::dstd::String> args,
    bool capture_stderr = false, int* exit_code = nullptr);

/// The first non-empty line of a gzip file, with any trailing CR/LF removed,
/// or "" if the file cannot be read.
dftracer::utils::dstd::String gz_first_line(
    dftracer::utils::dstd::CStringView gz_path);

/// Prints the error and aborts when a setup call failed. For code that runs
/// outside a doctest assertion, such as a constructor of a shared fixture.
template <class T>
inline void require_ok(const dftracer::utils::dstd::Expected<
                           T, dftracer::utils::dstd::Error>& result,
                       const char* what) {
    if (result.has_value()) return;
    const auto& error = result.error();
    std::fprintf(stderr, "%s failed: %.*s %.*s\n", what,
                 static_cast<int>(error.name().size()), error.name().data(),
                 static_cast<int>(error.message().size()),
                 error.message().data());
    std::abort();
}

/// Appends `value` to `out` the way operator<< of a std::ostream prints it.
template <class T>
void append_text(dftracer::utils::dstd::String& out, const T& value) {
    if constexpr (std::is_same_v<T, char>) {
        out.push_back(value);
    } else if constexpr (std::is_same_v<T, bool>) {
        out.push_back(value ? '1' : '0');
    } else if constexpr (std::is_integral_v<T>) {
        out += dftracer::utils::dstd::to_string(value);
    } else if constexpr (std::is_floating_point_v<T>) {
        char text[32];
        const char* const end = dftracer::utils::dstd::to_chars_general(
            text, text + sizeof(text), static_cast<double>(value), 6);
        out.append(text,
                   end != nullptr ? static_cast<std::size_t>(end - text) : 0);
    } else if constexpr (std::is_same_v<T, dftracer::utils::dstd::Path>) {
        out.append(value.str());
    } else {
        out.append(value);
    }
}

/// Stands in for std::ostringstream. What is streamed in is kept in str().
class TextOut {
   public:
    template <class T>
    TextOut& operator<<(const T& value) {
        append_text(buffer_, value);
        return *this;
    }

    const dftracer::utils::dstd::String& str() const { return buffer_; }

   private:
    dftracer::utils::dstd::String buffer_;
};

/// Stands in for std::ofstream. The file is created and emptied on
/// construction, what is streamed in is kept in memory, and close() or the
/// destructor writes it with dstd::fs::write_file.
class FileOut {
   public:
    explicit FileOut(dftracer::utils::dstd::PathView path)
        : path_(path.str()),
          open_(dftracer::utils::dstd::fs::write_file(path, "").has_value()) {}
    FileOut(const FileOut&) = delete;
    FileOut& operator=(const FileOut&) = delete;
    ~FileOut() { close(); }

    template <class T>
    FileOut& operator<<(const T& value) {
        append_text(buffer_, value);
        return *this;
    }

    FileOut& write(const char* data, std::size_t size) {
        buffer_.append(data, size);
        return *this;
    }

    bool is_open() const { return open_; }
    bool good() const { return open_; }
    explicit operator bool() const { return open_; }

    /// Writes the buffer to the file. False when the file was not opened or
    /// the write failed.
    bool close() {
        if (!open_) return false;
        open_ = false;
        return dftracer::utils::dstd::fs::write_file(path_, buffer_)
            .has_value();
    }

   private:
    dftracer::utils::dstd::String path_;
    dftracer::utils::dstd::String buffer_;
    bool open_ = false;
};

/// The number at the start of `text` after any white space, as std::stol and
/// its siblings read it. Ends the test binary when there is none.
template <class T>
T to_number(dftracer::utils::dstd::StringView text) {
    std::size_t begin = 0;
    while (begin < text.size() &&
           dftracer::utils::dstd::is_ascii_space(text[begin]))
        ++begin;
    if (begin < text.size() && text[begin] == '+') ++begin;
    std::size_t end = begin;
    if (end < text.size() && text[end] == '-') ++end;
    while (end < text.size()) {
        const char c = text[end];
        const bool digit = dftracer::utils::dstd::is_ascii_digit(c);
        const bool real = std::is_floating_point_v<T> &&
                          (c == '.' || c == 'e' || c == 'E' ||
                           ((c == '-' || c == '+') &&
                            (text[end - 1] == 'e' || text[end - 1] == 'E')));
        if (!digit && !real) break;
        ++end;
    }
    auto value =
        dftracer::utils::dstd::from_chars<T>(text.substr(begin, end - begin));
    if (!value.has_value()) {
        std::fprintf(stderr, "not a number: %.*s\n",
                     static_cast<int>(text.size()), text.data());
        std::abort();
    }
    return *value;
}

/// Contents of the file at `path`, empty when it cannot be read.
inline dftracer::utils::dstd::String read_text(
    dftracer::utils::dstd::PathView path) {
    auto text = dftracer::utils::dstd::fs::read_file(path);
    return text.has_value() ? std::move(*text)
                            : dftracer::utils::dstd::String();
}

/// Stands in for a std::istringstream read with std::getline. A final newline
/// does not start another line.
class LineStream {
   public:
    explicit LineStream(dftracer::utils::dstd::StringView text) : text_(text) {}

    bool next(dftracer::utils::dstd::String& line) {
        if (pos_ >= text_.size()) return false;
        std::size_t end = text_.find('\n', pos_);
        if (end == dftracer::utils::dstd::String::npos) end = text_.size();
        line.assign(text_, pos_, end - pos_);
        pos_ = end + 1;
        return true;
    }

   private:
    dftracer::utils::dstd::String text_;
    std::size_t pos_ = 0;
};

/// A scratch directory that exists for the lifetime of the object. The path is
/// unique per process (make_unique_test_path), and the destructor removes the
/// tree, so a test case that returns early or throws still cleans up.
class ScopedTestDir {
   public:
    explicit ScopedTestDir(dftracer::utils::dstd::StringView tag)
        : path_(make_unique_test_path(tag)) {
        dftu_utils_test::require_ok(
            dftracer::utils::dstd::fs::create_directories(path_.view()),
            "create_directories");
    }
    ScopedTestDir(const ScopedTestDir&) = delete;
    ScopedTestDir& operator=(const ScopedTestDir&) = delete;
    ~ScopedTestDir() {
        (void)dftracer::utils::dstd::fs::remove_all(path_.view()).has_value();
    }

    const dftracer::utils::dstd::Path& path() const { return path_; }
    /// `name` resolved inside the directory.
    dftracer::utils::dstd::Path file(
        dftracer::utils::dstd::StringView name) const {
        return path_ / name;
    }

    /// Write `content` at `relative_path`, creating any parent directories.
    void create_file(dftracer::utils::dstd::StringView relative_path,
                     dftracer::utils::dstd::StringView content = "test") const {
        const dftracer::utils::dstd::Path p = path_ / relative_path;
        dftu_utils_test::require_ok(
            dftracer::utils::dstd::fs::create_directories(p.view().parent()),
            "create_directories");
        FileOut ofs(p.view());
        ofs << content;
    }

    void create_dir(dftracer::utils::dstd::StringView relative_path) const {
        dftu_utils_test::require_ok(
            dftracer::utils::dstd::fs::create_directories(
                (path_ / relative_path).view()),
            "create_directories");
    }

   private:
    dftracer::utils::dstd::Path path_;
};

/// The template `folder / stem` written to `buf` and NUL-terminated, for
/// mkstemp or mkdtemp to number: a folder short enough leaves `stem`'s six
/// X's in place, and one that fills `buf` is cut to `N - 1` characters, which
/// cuts the X's too and makes the call fail.
template <std::size_t N>
char* temp_template(char (&buf)[N], dftracer::utils::dstd::PathView folder,
                    dftracer::utils::dstd::StringView stem) {
    const dftracer::utils::dstd::Path path = folder / stem;
    const std::size_t size =
        path.str().size() < N - 1 ? path.str().size() : N - 1;
    std::memcpy(buf, path.str().data(), size);
    buf[size] = '\0';
    return buf;
}

/// A new empty directory in `folder`, named `prefix` and six random
/// characters, removed with the returned object. Aborts when it cannot be made.
inline dftracer::utils::dstd::TempDir make_temp_dir(
    dftracer::utils::dstd::StringView prefix,
    dftracer::utils::dstd::PathView folder =
        dftracer::utils::dstd::fs::temp_directory()) {
    auto dir = dftracer::utils::dstd::TempDir::create(prefix, folder);
    require_ok(dir, "TempDir::create");
    return std::move(*dir);
}

/// One entry of a listing, with the kind and size of the entry itself.
struct ListedEntry {
    dftracer::utils::dstd::Path path;
    dftracer::utils::dstd::fs::FileKind kind =
        dftracer::utils::dstd::fs::FileKind::Unknown;
    std::uint64_t size = 0;
};

/// The direct children of `dir` in directory order, each with its own stat.
dftracer::utils::dstd::Vector<ListedEntry> list_dir(
    dftracer::utils::dstd::PathView dir);
/// Every descendant of `dir` below it, in walk order, skipping symlinks.
dftracer::utils::dstd::Vector<ListedEntry> walk_dir(
    dftracer::utils::dstd::PathView dir);

/// The contents of each file below `dir`, by its path.
inline dftracer::utils::dstd::Map<dftracer::utils::dstd::Path,
                                  dftracer::utils::dstd::String>
file_texts(dftracer::utils::dstd::PathView dir) {
    dftracer::utils::dstd::Map<dftracer::utils::dstd::Path,
                               dftracer::utils::dstd::String>
        out;
    for (const auto& entry : walk_dir(dir))
        if (entry.kind == dftracer::utils::dstd::fs::FileKind::File)
            out.emplace(entry.path, read_text(entry.path));
    return out;
}

}  // namespace dftu_utils_test
#endif

#endif  // DFTRACER_UTILS_TESTS_TESTING_UTILITIES_H
