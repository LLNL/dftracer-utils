// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_INDEX_PLAN_PREFILTER_H
#define DFTRACER_UTILS_TRACE_INDEX_PLAN_PREFILTER_H

#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/simd.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/literal_set.h>
#include <dftracer/utils/duql/query.h>

#include <cstddef>
#include <cstdint>

namespace dftracer::utils::trace::index::plan {

struct PrefilterKernel;

/// Byte tests a line must pass to match a query, run before the line is
/// parsed; with none, every line may match. Each clause needs one of its
/// needles: a quoted string or an integer's digits from `==` and `in`, an
/// integer also passing when written with a fraction or an exponent that
/// reads as it. Each range needs a
/// number after a key ending in its field's last segment (`"ts"`, `"args.ts"`)
/// that meets its bounds and, for a long `in` list of integers, is one of
/// them. JSON may spell a key or a string in escapes, so a line with a
/// backslash passes a range and a clause with a string needle.
class Prefilter {
   public:
    /// No clauses: every line may match.
    Prefilter();
    explicit Prefilter(const duql::Query& q);

    bool empty() const {
        return parts_.clauses.empty() && parts_.ranges.empty();
    }
    /// `line` may be a whole chunk of lines.
    bool may_match(dstd::StringView line) const;
    /// The per-needle reference path of `may_match`; same result.
    bool may_match_per_needle(dstd::StringView line) const;
    const dstd::Vector<dstd::Vector<dstd::String>>& clauses() const {
        return parts_.clauses;
    }

    /// What a Gate counts; see PrefilterKernel::gate_may_match.
    struct GateState {
        bool on;
        std::size_t checked = 0;
        std::size_t passed = 0;
    };

    /// One scan unit's use of a prefilter: after CHECK_WINDOW lines, a pass
    /// rate above MAX_PASS_RATE turns it off for the rest of the unit.
    class Gate {
       public:
        explicit Gate(const Prefilter& p) : p_(&p), state_{!p.empty()} {}
        bool may_match(dstd::StringView line);

       private:
        const Prefilter* p_;
        GateState state_;
    };

    static constexpr std::size_t CHECK_WINDOW = 1024;
    static constexpr double MAX_PASS_RATE = 0.9;
    /// Fewest needles in some clause for `may_match` to use Vectorscan; below
    /// it the per-needle scan is faster.
    static constexpr std::size_t HS_MIN_ALTERNATIVES = 4;

    /// `op` a bound, for one number.
    struct Bound {
        duql::CompareOp op;
        bool integral = true;
        std::int64_t ibound = 0;
        double dbound = 0;
    };
    /// A field's bounds: its one resolved value, written after a key ending
    /// in `segment`, satisfies them all and is one of `integers` when they
    /// are some.
    struct Range {
        dstd::String path;
        dstd::String segment;
        dstd::Vector<Bound> bounds;
        /// Offset in `segment` of the byte the search looks for.
        std::size_t pivot = 0;
        /// Whether the search looks for the byte before `pivot` too.
        bool pair = false;
        /// The values of an `in` list of integers, sorted.
        dstd::Vector<std::int64_t> integers;
        /// `integers` as doubles, sorted.
        dstd::Vector<double> numbers;
        /// A bit per value hash, so most numbers skip the search in
        /// `integers`; a power of two of words.
        dstd::Vector<std::uint64_t> filter;
    };

    /// How the per-line kernels test a clause.
    enum class Test : std::uint8_t {
        /// Each needle by its pivot byte, or all by `literals`.
        Needles,
        /// One pass for a needle's pair of bytes or for what hides a needle:
        /// an escape, or for integer needles a number with a fraction or an
        /// exponent.
        Pairs,
    };

    /// The shift that leaves a value hash an index into a filter of `words`
    /// words, a power of two.
    static int filter_shift(std::size_t words) {
        return 64 - dstd::bits::ctz_u64(words * 64);
    }

    /// What the per-line kernels read.
    struct Parts {
        dstd::Vector<dstd::Vector<dstd::String>> clauses;
        dstd::Vector<Range> ranges;
        /// One literal set over the distinct needles; empty with none, or
        /// when no clause has HS_MIN_ALTERNATIVES needles.
        duql::LiteralSet literals;
        /// Per clause needle, its id in `literals`; empty for a clause that
        /// is not Test::Needles.
        dstd::Vector<dstd::Vector<unsigned>> ids;
        /// Per clause, its ids in `literals` as words of bits, so a scan's
        /// hits are tested a word at a time; empty as `ids` is.
        dstd::Vector<dstd::Vector<std::uint64_t>> masks;
        /// Per needle, the offset of its rarest byte, which memchr looks for;
        /// in a Test::Pairs clause, the offset of its pair's first byte.
        dstd::Vector<dstd::Vector<std::size_t>> pivots;
        /// Per clause, how it is tested.
        dstd::Vector<Test> tests;
        /// Per clause, the values of its integer needles.
        dstd::Vector<dstd::Vector<double>> numbers;
        /// Per Test::Pairs clause, the distinct pairs of its needles.
        dstd::Vector<dstd::Vector<dstd::simd::BytePair>> pairs;
        /// Per Test::Pairs clause, its needles ordered by pair, so a hit
        /// compares only the needles of its pair.
        dstd::Vector<dstd::Vector<std::uint32_t>> by_pair;
        /// Per Test::Pairs clause and pair, where its needles start in
        /// `by_pair`, with the end of the last pair's needles last.
        dstd::Vector<dstd::Vector<std::uint32_t>> pair_first;
        /// Per Test::Pairs clause, four words per pair: the bytes that follow
        /// the pair in one of its needles, every byte when a needle ends with
        /// the pair.
        dstd::Vector<dstd::Vector<std::uint64_t>> pair_next;
    };

    const Parts& parts() const { return parts_; }

   private:
    Parts parts_;
    /// The build of the per-line code this process uses, fixed at
    /// construction.
    const PrefilterKernel* kernel_;
};

}  // namespace dftracer::utils::trace::index::plan

#endif  // DFTRACER_UTILS_TRACE_INDEX_PLAN_PREFILTER_H
