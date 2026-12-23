// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/cpu_features.h>
#include <dftracer/utils/common/jcc_variant.h>
#include <dftracer/utils/dstd/ascii.h>
#include <dftracer/utils/dstd/hash/splitmix64.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/simd.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/detail/ast.h>
#include <dftracer/utils/duql/literal_set.h>
#include <dftracer/utils/duql/pattern_engine.h>
#include <dftracer/utils/trace/index/plan/condition.h>
#include <dftracer/utils/trace/index/plan/prefilter.h>
#include <dftracer/utils/trace/index/plan/prefilter_kernel.h>

#include <algorithm>
#include <bit>
#include <cstdint>
#include <type_traits>
#include <variant>

#ifndef DFTRACER_UTILS_HAS_JCC_VARIANT
#define DFTRACER_UTILS_HAS_JCC_VARIANT 0
#endif

namespace dftracer::utils::trace::index::plan {

namespace {

// A needle and, for an integer literal, its value.
struct Needle {
    dstd::String text;
    dstd::Optional<double> number;
};
using Clauses = dstd::Vector<dstd::Vector<Needle>>;

// Past this many clauses an `or` distributes into, it adds none.
constexpr std::size_t MAX_CLAUSES = 16;
constexpr std::size_t MIN_NEEDLE = 3;
// Letters from rarest to most common in English text, which key names follow;
// the rarest letter of a key is the one memchr stops on least.
constexpr dstd::StringView LETTERS_BY_RARITY = "zqxjkvbpygfwmucldrhsnioate";

// Keys and numbers fill a line with punctuation and digits, so any other
// byte ranks below every letter.
std::size_t letter_rank(char c) {
    const auto i = LETTERS_BY_RARITY.find(dstd::to_ascii_lower(c));
    return i == dstd::StringView::npos ? LETTERS_BY_RARITY.size() : i;
}

// Letters ranked below this are rare enough to search for alone.
constexpr std::size_t RARE_LETTERS = 10;

// A pair hit compares each needle of its clause, so a clause of more needles
// keeps the literal scan.
constexpr std::size_t MAX_PAIR_NEEDLES = 64;

// A reader repairs a bad byte in a string to '?', so a '?' of the value need
// not be in the text.
bool safe(dstd::StringView v) {
    for (unsigned char c : v)
        if (c < 0x20 || c > 0x7E || c == '"' || c == '\\' || c == '/' ||
            c == '?')
            return false;
    return true;
}

dstd::Optional<Needle> needle(const duql::LiteralNode& lit) {
    Needle out;
    if (const auto* s = std::get_if<dstd::String>(&lit.value)) {
        if (!safe(*s)) return dstd::nullopt;
        out.text = "\"" + *s + "\"";
    } else if (const auto* i = std::get_if<std::int64_t>(&lit.value)) {
        out.text = dstd::to_string(*i);
        out.number = static_cast<double>(*i);
    } else if (const auto* u = std::get_if<std::uint64_t>(&lit.value)) {
        out.text = dstd::to_string(*u);
        out.number = static_cast<double>(*u);
    } else {
        return dstd::nullopt;
    }
    if (out.text.size() < MIN_NEEDLE) return dstd::nullopt;
    return out;
}

// A segment a key can end in: not an array index, no byte a JSON key would
// escape.
bool plain_key(dstd::StringView k) {
    bool digits_only = true;
    for (char c : k) {
        if (!(dstd::is_ascii_alnum(c) || c == '_')) return false;
        digits_only = digits_only && dstd::is_ascii_digit(c);
    }
    return !k.empty() && !digits_only;
}

// The last segment of `field` when a range can read it: a plain key, not an
// any() key, which is followed by an array and not the number a range reads.
dstd::Optional<dstd::StringView> range_key(
    const duql::detail::FieldNode& field) {
    if (field.any) return dstd::nullopt;
    const dstd::StringView path = field.path;
    const dstd::StringView key = path.substr(path.rfind('.') + 1);
    if (!plain_key(key)) return dstd::nullopt;
    return key;
}

// The integers of `in`, when a range checks them by value after the key:
// more than a needle pass takes, all integers, on a key a range can read.
dstd::Optional<dstd::Vector<std::int64_t>> keyed_set(
    const duql::detail::InNode& in) {
    const auto& elements = in.values.elements;
    if (elements.size() <= dstd::simd::MAX_PAIRS ||
        elements.size() > SEMI_JOIN_CAP || !range_key(in.field))
        return dstd::nullopt;
    dstd::Vector<std::int64_t> out;
    out.reserve(elements.size());
    for (const auto& e : elements) {
        if (const auto* i = std::get_if<std::int64_t>(&e.value)) {
            out.push_back(*i);
        } else if (const auto* u = std::get_if<std::uint64_t>(&e.value);
                   u && *u <= static_cast<std::uint64_t>(INT64_MAX)) {
            out.push_back(static_cast<std::int64_t>(*u));
        } else {
            return dstd::nullopt;
        }
    }
    return out;
}

// The clauses a line matching `node` must satisfy; empty when nothing can be
// required of its bytes. Under an `or`, no range checks a keyed set.
Clauses clauses_of(const duql::detail::QueryNode& node, bool under_or) {
    return std::visit(
        [under_or](auto&& n) -> Clauses {
            using T = std::decay_t<decltype(n)>;
            if constexpr (std::is_same_v<T, duql::detail::CompareNode>) {
                if (n.op != duql::CompareOp::Eq) return {};
                auto s = needle(n.value);
                if (!s) return {};
                return {{std::move(*s)}};
            } else if constexpr (std::is_same_v<T, duql::detail::InNode>) {
                if (n.values.elements.size() > SEMI_JOIN_CAP) return {};
                if (!under_or && keyed_set(n)) return {};
                dstd::Vector<Needle> any;
                for (const auto& e : n.values.elements) {
                    auto s = needle(e);
                    if (!s) return {};
                    any.push_back(std::move(*s));
                }
                if (any.empty()) return {};
                return {std::move(any)};
            } else if constexpr (std::is_same_v<T, duql::detail::MatchNode>) {
                // A case-sensitive pattern's required literals sit in the
                // value's bytes unless JSON escaping hides them.
                if (n.negated || !n.compiled ||
                    (n.op != duql::MatchOp::Like &&
                     n.op != duql::MatchOp::Regex))
                    return {};
                Clauses out;
                for (const auto& lit : duql::required_literals(*n.compiled))
                    if (lit.size() >= MIN_NEEDLE && safe(lit))
                        out.push_back({{dstd::String(lit), dstd::nullopt}});
                return out;
            } else if constexpr (std::is_same_v<T, duql::detail::AndNode>) {
                Clauses out = clauses_of(*n.left, under_or);
                Clauses right = clauses_of(*n.right, under_or);
                out.insert(out.end(), std::make_move_iterator(right.begin()),
                           std::make_move_iterator(right.end()));
                return out;
            } else if constexpr (std::is_same_v<T, duql::detail::OrNode>) {
                // (a1 and a2) or (b1 and b2) holds each ai-or-bj clause.
                const Clauses l = clauses_of(*n.left, true);
                const Clauses r = clauses_of(*n.right, true);
                if (l.empty() || r.empty() || l.size() * r.size() > MAX_CLAUSES)
                    return {};
                Clauses out;
                for (const auto& a : l)
                    for (const auto& b : r) {
                        auto& c = out.emplace_back(a);
                        c.insert(c.end(), b.begin(), b.end());
                    }
                return out;
            } else {
                return {};
            }
        },
        node.data);
}

// The range of `path`, made when `out` has none.
Prefilter::Range& range_at(dstd::Vector<Prefilter::Range>& out,
                           dstd::StringView path, dstd::StringView key) {
    for (auto& r : out)
        if (r.path == path) return r;
    std::size_t pivot = 0;
    for (std::size_t i = 1; i < key.size(); ++i)
        if (letter_rank(key[i]) < letter_rank(key[pivot])) pivot = i;
    auto& r = out.emplace_back();
    r.path = dstd::String(path);
    r.segment = dstd::String(key) + "\"";
    r.pivot = pivot;
    r.pair = pivot > 0 && letter_rank(key[pivot]) >= RARE_LETTERS;
    return r;
}

// Adds the keyed set of `in` to its range; a range keeps its first set.
void add_set(const duql::detail::InNode& in,
             dstd::Vector<Prefilter::Range>& out) {
    auto integers = keyed_set(in);
    if (!integers) return;
    auto& r = range_at(out, in.field.path, *range_key(in.field));
    if (!r.integers.empty()) return;
    std::sort(integers->begin(), integers->end());
    r.integers = std::move(*integers);
    for (const std::int64_t v : r.integers)
        r.numbers.push_back(static_cast<double>(v));
    // About 8 bits a value keeps few false hits.
    r.filter.assign(
        std::bit_ceil(std::max<std::size_t>(1, r.integers.size() * 8 / 64)), 0);
    const int shift = Prefilter::filter_shift(r.filter.size());
    for (const std::int64_t v : r.integers) {
        const std::uint64_t h =
            dstd::hash::splitmix64(static_cast<std::uint64_t>(v)) >> shift;
        r.filter[h >> 6] |= std::uint64_t{1} << (h & 63);
    }
}

// The ranges a line matching `node` must satisfy: numeric order leaves and
// long `in` lists of integers joined by `and`.
void ranges_of(const duql::detail::QueryNode& node,
               dstd::Vector<Prefilter::Range>& out) {
    if (const auto* a = std::get_if<duql::detail::AndNode>(&node.data)) {
        ranges_of(*a->left, out);
        ranges_of(*a->right, out);
        return;
    }
    if (const auto* in = std::get_if<duql::detail::InNode>(&node.data)) {
        add_set(*in, out);
        return;
    }
    const auto* n = std::get_if<duql::detail::CompareNode>(&node.data);
    if (!n || n->op == duql::CompareOp::Ne) return;
    const auto key = range_key(n->field);
    if (!key) return;
    Prefilter::Bound bound{n->op};
    if (const auto* i = std::get_if<std::int64_t>(&n->value.value)) {
        bound.ibound = *i;
    } else if (const auto* u = std::get_if<std::uint64_t>(&n->value.value)) {
        if (*u > static_cast<std::uint64_t>(INT64_MAX)) return;
        bound.ibound = static_cast<std::int64_t>(*u);
    } else if (const auto* d = std::get_if<double>(&n->value.value)) {
        bound.integral = false;
        bound.dbound = *d;
    } else {
        return;
    }
    // A number equals the bound when it is at both ends of [bound, bound].
    dstd::Vector<Prefilter::Bound> bounds{bound};
    if (n->op == duql::CompareOp::Eq) {
        bounds[0].op = duql::CompareOp::Ge;
        bounds.push_back(bounds[0]);
        bounds[1].op = duql::CompareOp::Le;
    }
    auto& r = range_at(out, n->field.path, *key);
    r.bounds.insert(r.bounds.end(), bounds.begin(), bounds.end());
}

// JSON lines are mostly structure, digits and lowercase keys; a needle's
// byte outside those is rare, so memchr on it stops seldom.
int rarity(char c) {
    if (c == '"' || c == ':' || c == ',' || c == '{' || c == '}' || c == ' ')
        return 0;
    if (dstd::is_ascii_digit(c)) return 1;
    if (dstd::is_ascii_lower(c)) return 2;
    return 3;
}

// The distinct pairs of some needles and where each needle's pair starts.
struct PairPick {
    dstd::Vector<dstd::simd::BytePair> pairs;
    dstd::Vector<std::size_t> starts;
};

template <class Start>
PairPick pick_pairs(dstd::Span<const dstd::String> texts, Start start) {
    PairPick out;
    for (std::size_t k = 0; k < texts.size(); ++k) {
        const std::size_t at = start(k);
        out.starts.push_back(at);
        const dstd::simd::BytePair pair{texts[k][at], texts[k][at + 1]};
        if (std::none_of(
                out.pairs.begin(), out.pairs.end(), [&](const auto& q) {
                    return q.first == pair.first && q.second == pair.second;
                }))
            out.pairs.push_back(pair);
    }
    return out;
}

std::size_t pivot_of(dstd::StringView n) {
    std::size_t best = 0;
    for (std::size_t i = 1; i < n.size(); ++i)
        if (rarity(n[i]) > rarity(n[best])) best = i;
    return best;
}

}  // namespace

Prefilter::Prefilter(const duql::Query& q) : kernel_(&prefilter_kernel()) {
    Clauses clauses = clauses_of(duql::detail::QueryAccess::root(q), false);
    ranges_of(duql::detail::QueryAccess::root(q), parts_.ranges);
    parts_.clauses.reserve(clauses.size());
    parts_.pivots.reserve(clauses.size());
    parts_.tests.reserve(clauses.size());
    parts_.numbers.reserve(clauses.size());

    parts_.pairs.reserve(clauses.size());
    std::size_t widest = 0;
    for (auto& clause : clauses) {
        auto& texts = parts_.clauses.emplace_back();
        auto& p = parts_.pivots.emplace_back();
        auto& values = parts_.numbers.emplace_back();

        dstd::Vector<std::uint8_t> number;
        number.reserve(clause.size());
        for (auto& n : clause) {
            if (n.number) values.push_back(*n.number);
            number.push_back(n.number ? 1 : 0);
            p.push_back(pivot_of(n.text));
            texts.push_back(std::move(n.text));
        }
        auto& pairs = parts_.pairs.emplace_back();
        auto& order = parts_.by_pair.emplace_back();
        auto& first = parts_.pair_first.emplace_back();
        auto& follow = parts_.pair_next.emplace_back();
        auto& test = parts_.tests.emplace_back(Test::Needles);
        if (texts.size() > MAX_PAIR_NEEDLES) {
            widest = std::max(widest, texts.size());
            continue;
        }
        // Each pair costs every block of the line, so the fewest win; ties
        // keep the rarest bytes. A pair starts at the rarest byte, the first
        // or the last, picked apart for numbers and strings, whose bytes
        // differ.
        const auto start = [&](int rule, std::size_t k) {
            return rule == 0   ? std::min(p[k], texts[k].size() - 2)
                   : rule == 1 ? std::size_t{0}
                               : texts[k].size() - 2;
        };
        PairPick pick =
            pick_pairs(texts, [&](std::size_t k) { return start(0, k); });
        for (int numbers = 0; numbers < 3; ++numbers)
            for (int strings = 0; strings < 3; ++strings) {
                PairPick other = pick_pairs(texts, [&](std::size_t k) {
                    return start(number[k] ? numbers : strings, k);
                });
                if (other.pairs.size() < pick.pairs.size())
                    pick = std::move(other);
            }
        if (pick.pairs.size() > dstd::simd::MAX_PAIRS) {
            widest = std::max(widest, texts.size());
            continue;
        }
        test = Test::Pairs;
        pairs = std::move(pick.pairs);
        p = std::move(pick.starts);
        // A counting sort of the needles by the index of their pair.
        dstd::Vector<std::uint32_t> pair_of(texts.size(), 0);
        first.assign(pairs.size() + 1, 0);
        for (std::size_t k = 0; k < texts.size(); ++k) {
            const dstd::simd::BytePair own{texts[k][p[k]], texts[k][p[k] + 1]};
            std::uint32_t j = 0;
            while (pairs[j].first != own.first || pairs[j].second != own.second)
                ++j;
            pair_of[k] = j;
            ++first[j + 1];
        }
        follow.assign(4 * pairs.size(), 0);
        for (std::size_t k = 0; k < texts.size(); ++k) {
            std::uint64_t* words = follow.data() + 4 * pair_of[k];
            if (p[k] + 2 == texts[k].size()) {
                for (std::size_t w = 0; w < 4; ++w)
                    words[w] = ~std::uint64_t{0};
                continue;
            }
            const auto b = static_cast<unsigned char>(texts[k][p[k] + 2]);
            words[b >> 6] |= std::uint64_t{1} << (b & 63);
        }
        for (std::size_t j = 1; j < first.size(); ++j) first[j] += first[j - 1];
        order.assign(texts.size(), 0);
        dstd::Vector<std::uint32_t> next(first.begin(), first.end() - 1);
        for (std::size_t k = 0; k < texts.size(); ++k)
            order[next[pair_of[k]]++] = static_cast<std::uint32_t>(k);
    }
    if (!duql::LiteralSet::AVAILABLE || widest < HS_MIN_ALTERNATIVES) return;
    dstd::HashMap<dstd::String, unsigned> seen;
    dstd::Vector<dstd::StringView> literals;
    parts_.ids.reserve(parts_.clauses.size());
    for (std::size_t c = 0; c < parts_.clauses.size(); ++c) {
        auto& ids = parts_.ids.emplace_back();
        if (parts_.tests[c] != Test::Needles) continue;
        for (const auto& n : parts_.clauses[c]) {
            auto [it, fresh] =
                seen.try_emplace(n, static_cast<unsigned>(literals.size()));
            if (fresh) literals.push_back(n);
            ids.push_back(it->second);
        }
    }
    parts_.literals = duql::LiteralSet::make(literals);
    const std::size_t words = (literals.size() + 63) / 64;
    parts_.masks.reserve(parts_.ids.size());
    for (const auto& ids : parts_.ids) {
        auto& mask = parts_.masks.emplace_back();
        if (ids.empty()) continue;
        mask.assign(words, 0);
        for (const unsigned id : ids)
            mask[id >> 6] |= std::uint64_t{1} << (id & 63);
    }
}

namespace {

const PrefilterKernel* jcc_kernel() {
#if DFTRACER_UTILS_HAS_JCC_VARIANT
    return &jcc::kernel();
#else
    return nullptr;
#endif
}

}  // namespace

const common::JccBuilds<PrefilterKernel>& prefilter_kernel_builds() {
    static constexpr common::JccBuilds<PrefilterKernel> BUILDS{
        &plain::kernel, &jcc_kernel, "prefilter kernel"};
    return BUILDS;
}

const PrefilterKernel& prefilter_kernel() {
    static const PrefilterKernel& chosen =
        common::resolve_process_jcc_variant(prefilter_kernel_builds());
    return chosen;
}

Prefilter::Prefilter() : kernel_(&prefilter_kernel()) {}

bool Prefilter::may_match_per_needle(dstd::StringView line) const {
    return kernel_->may_match_per_needle(parts_, line);
}

bool Prefilter::may_match(dstd::StringView line) const {
    return kernel_->may_match(parts_, line);
}

bool Prefilter::Gate::may_match(dstd::StringView line) {
    return p_->kernel_->gate_may_match(p_->parts_, state_, line);
}

}  // namespace dftracer::utils::trace::index::plan
