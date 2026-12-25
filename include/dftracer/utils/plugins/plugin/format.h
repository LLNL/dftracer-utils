// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_PLUGINS_PLUGIN_FORMAT_H
#define DFTRACER_UTILS_PLUGINS_PLUGIN_FORMAT_H

#include <dftracer/utils/dataframe/plugin_error.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/plugins/abi.h>
#include <dftracer/utils/plugins/plugin/map.h>
#include <dftracer/utils/plugins/plugin/types.h>

#include <cstddef>
#include <cstdint>
#include <type_traits>

namespace dftracer::utils::plugins {

/// A parsed JSON or YAML document. Move only; frees the host document, and so
/// every value below @ref root, when destroyed.
class Doc {
   public:
    Doc(Doc&&) noexcept = default;
    Doc(const Doc&) = delete;
    Doc& operator=(const Doc&) = delete;
    Doc& operator=(Doc&&) = delete;

    /// The root of the tree, valid until this document is destroyed; read it
    /// with @ref ConfigValue.
    ConfigValue root() const noexcept {
        return detail::config_value_from_raw(doc_.service()->root(doc_.get()));
    }

   private:
    friend class Format;
    Doc(const dftu_svc_format* e, dftu_doc* doc) noexcept : doc_(e, doc) {}

    detail::OwnedHandle<dftu_svc_format, dftu_doc, &dftu_svc_format::doc_free>
        doc_;
};

/// A streaming writer of one document. Move only. A call that breaks the
/// grammar returns an error with DFTU_E_INVALID and leaves the writer as it
/// was; see abi/format.h.
class FormatWriter {
   public:
    FormatWriter(FormatWriter&&) noexcept = default;
    FormatWriter(const FormatWriter&) = delete;
    FormatWriter& operator=(const FormatWriter&) = delete;
    FormatWriter& operator=(FormatWriter&&) = delete;

    dstd::Result<void> begin_object() const {
        return call(&dftu_svc_format::begin_object);
    }
    dstd::Result<void> end_object() const {
        return call(&dftu_svc_format::end_object);
    }
    dstd::Result<void> begin_array() const {
        return call(&dftu_svc_format::begin_array);
    }
    dstd::Result<void> end_array() const {
        return call(&dftu_svc_format::end_array);
    }
    dstd::Result<void> key(dstd::StringView k) const {
        return call(&dftu_svc_format::key, k.data(), k.size());
    }
    dstd::Result<void> value(std::int64_t v) const {
        return call(&dftu_svc_format::i64, v);
    }
    dstd::Result<void> value(double v) const {
        return call(&dftu_svc_format::f64, v);
    }
    dstd::Result<void> value(dstd::StringView v) const {
        return call(&dftu_svc_format::str, v.data(), v.size());
    }
    /// The text of a literal or a `char` array, up to its NUL terminator; a
    /// buffer writes what it holds, not `N - 1` bytes.
    template <class S>
        requires(std::is_array_v<std::remove_reference_t<S>> &&
                 std::is_same_v<char, std::remove_cv_t<std::remove_extent_t<
                                          std::remove_reference_t<S>>>>)
    dstd::Result<void> value(S&& v) const {
        return value(dstd::StringView(v));
    }
    /// A bare pointer carries no length, so only its holder knows its text.
    template <class T>
        requires(std::is_pointer_v<std::remove_reference_t<T>>)
    dstd::Result<void> value(T&&) const = delete;
    dstd::Result<void> value(std::nullptr_t) const = delete;
    dstd::Result<void> value(bool v) const {
        return call(&dftu_svc_format::boolean, v ? 1 : 0);
    }
    dstd::Result<void> null() const { return call(&dftu_svc_format::null); }
    /// One scalar token written as is; the caller guarantees it is valid.
    dstd::Result<void> raw(dstd::StringView token) const {
        return call(&dftu_svc_format::raw, token.data(), token.size());
    }

    /// The text of the finished document. The writer takes no more calls.
    dstd::Result<dstd::String> finish() const {
        dftu_bytes out{};
        DFTRACER_UTILS_TRY_VOID(call(&dftu_svc_format::finish, &out));
        dstd::String text(static_cast<const char*>(out.data),
                          static_cast<std::size_t>(out.len));
        if (out.free_fn) out.free_fn(const_cast<void*>(out.data), out.ud);
        return text;
    }

   private:
    friend class Format;
    FormatWriter(const dftu_svc_format* e, dftu_ctx* ctx,
                 dftu_format_writer* w) noexcept
        : ctx_(ctx), w_(e, w) {}

    template <class Slot, class... Args>
    dstd::Result<void> call(Slot slot, Args... args) const {
        return detail::reported((w_.service()->*slot)(ctx_, w_.get(), args...));
    }

    dftu_ctx* ctx_;
    detail::OwnedHandle<dftu_svc_format, dftu_format_writer,
                        &dftu_svc_format::writer_free>
        w_;
};

/// Typed wrapper over one dftu_svc_format (see abi/format.h). A call the host
/// refuses, or a host without the service, returns its error; the message of
/// a refused call is on the call's dftu_ctx.
class Format {
   public:
    /// DFTU_E_PARSE with the message `line:column: reason` for a text that does
    /// not parse.
    dstd::Result<Doc> parse(dstd::StringView text) const {
        if (!e_) return unsupported();
        dftu_doc* doc = nullptr;
        DFTRACER_UTILS_TRY_VOID(detail::reported(
            e_->parse(ctx_, h_->h, text.data(), text.size(), &doc)));
        return Doc(e_, doc);
    }

    dstd::Result<FormatWriter> writer() const {
        if (!e_) return unsupported();
        dftu_format_writer* w = nullptr;
        DFTRACER_UTILS_TRY_VOID(
            detail::reported(e_->writer_new(ctx_, h_->h, &w)));
        return FormatWriter(e_, ctx_, w);
    }

   protected:
    /// `id` names the service, such as DFTU_SVC_JSON.
    Format(const dftu_plugin_host* h, dftu_ctx* ctx, dstd::CStringView id)
        : h_(h), ctx_(ctx), e_(detail::service_table<dftu_svc_format>(h, id)) {}

   private:
    static dstd::Error unsupported() noexcept {
        return make_error(dstd::Condition::Unsupported,
                          "host lacks the format service");
    }

    const dftu_plugin_host* h_;
    dftu_ctx* ctx_;
    const dftu_svc_format* e_;
};

/// The `dftu.svc.json` service.
class Json : public Format {
   private:
    friend class Host;

    Json(const dftu_plugin_host* h, dftu_ctx* ctx)
        : Format(h, ctx, DFTU_SVC_JSON) {}
};

/// The `dftu.svc.yaml` service.
class Yaml : public Format {
   private:
    friend class Host;

    Yaml(const dftu_plugin_host* h, dftu_ctx* ctx)
        : Format(h, ctx, DFTU_SVC_YAML) {}
};

inline Json Host::json() const { return Json{h_, ctx_}; }
inline Yaml Host::yaml() const { return Yaml{h_, ctx_}; }

}  // namespace dftracer::utils::plugins

#endif /* DFTRACER_UTILS_PLUGINS_PLUGIN_FORMAT_H */
