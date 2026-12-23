// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/json/parser.h>

namespace dftracer::utils::json {

JsonParser::JsonParser(std::size_t capacity) : parser_(capacity) {}

bool JsonParser::parse(dstd::StringView json_line) {
    // Reuse padbuf_'s capacity instead of allocating a padded_string per line;
    // resize() zero-fills the SIMDJSON_PADDING tail On-Demand requires.
    padbuf_.assign(json_line.data(), json_line.size());
    padbuf_.resize(json_line.size() + simdjson::SIMDJSON_PADDING);
    text_ = dstd::StringView(padbuf_.data(), json_line.size());
    auto result =
        parser_.iterate(padbuf_.data(), json_line.size(), padbuf_.size());
    if (detail::is_repairable(result.error())) {
        detail::repair_line(padbuf_.data(), json_line.size());
        result =
            parser_.iterate(padbuf_.data(), json_line.size(), padbuf_.size());
    }
    if (result.error()) {
        valid_ = false;
        return false;
    }
    doc_ = std::move(result.value_unsafe());
    active_ = simdjson::ondemand::document_reference(doc_);
    valid_ = true;
    return true;
}

simdjson::simdjson_result<simdjson::ondemand::value> JsonParser::field(
    dstd::StringView key) {
    auto raw = active_[key];
    // The raw lookup matches names as spelled. Only a name with an escape
    // before the member it found, or anywhere when it found none, can be an
    // earlier member of the same name.
    const char* const begin = text_.data();
    std::size_t before = text_.size();
    if (!raw.error()) {
        const char* at = raw.value_unsafe().raw_json_token().data();
        before = static_cast<std::size_t>(at - begin);
    }
    if (dstd::StringView(begin, before).find('\\') == dstd::StringView::npos)
        return raw;
    active_.rewind();
    simdjson::ondemand::object root;
    if (active_.get_object().get(root)) return raw;
    for (auto member : root) {
        simdjson::ondemand::field f;
        if (std::move(member).get(f)) break;
        dstd::StringView name;
        if (f.unescaped_key().get(name)) break;
        if (name == key) return std::move(f).value();
    }
    return simdjson::NO_SUCH_FIELD;
}

void JsonParser::rewind() {
    // A document a read error abandoned cannot be rewound.
    if (readable()) {
        active_.rewind();
    }
}

dstd::Optional<std::int64_t> JsonParser::get_int64(dstd::StringView key) {
    if (!readable()) return dstd::nullopt;
    auto result = field(key).get_int64();
    if (result.error()) return dstd::nullopt;
    return result.value_unsafe();
}

dstd::Optional<std::uint64_t> JsonParser::get_uint64(dstd::StringView key) {
    if (!readable()) return dstd::nullopt;
    auto result = field(key).get_uint64();
    if (result.error()) return dstd::nullopt;
    return result.value_unsafe();
}

dstd::Optional<double> JsonParser::get_double(dstd::StringView key) {
    if (!readable()) return dstd::nullopt;
    auto result = field(key);
    if (result.error()) return dstd::nullopt;
    auto value = result.value_unsafe();
    return detail::get_double_or_refused(value);
}

dstd::Optional<bool> JsonParser::get_bool(dstd::StringView key) {
    if (!readable()) return dstd::nullopt;
    auto result = field(key).get_bool();
    if (result.error()) return dstd::nullopt;
    return result.value_unsafe();
}

dstd::Optional<dstd::StringView> JsonParser::get_string(dstd::StringView key) {
    if (!readable()) return dstd::nullopt;
    auto result = field(key);
    if (result.error()) return dstd::nullopt;
    auto value = result.value_unsafe();
    return detail::get_string_or_raw(value);
}

dstd::Optional<simdjson::ondemand::value> JsonParser::get_value(
    dstd::StringView key) {
    if (!readable()) return dstd::nullopt;
    auto result = field(key);
    if (result.error()) return dstd::nullopt;
    return result.value_unsafe();
}

}  // namespace dftracer::utils::json
