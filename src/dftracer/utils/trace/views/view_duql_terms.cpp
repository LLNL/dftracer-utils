// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/column_name.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/internal/lazy_plan.h>
#include <dftracer/utils/dataframe/internal/rest_column.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/query/vectorize.h>
#include <dftracer/utils/dataframe/udf_registry.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/fields.h>
#include <dftracer/utils/duql/pipeline.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/views/native_row_fold.h>
#include <dftracer/utils/trace/views/view.h>
#include <dftracer/utils/trace/views/view_duql_internal.h>
#include <dftracer/utils/trace/views/view_plan.h>
#include <dftracer/utils/trace/views/view_plan_ops.h>

#include <algorithm>
#include <cstdint>
#include <limits>
#include <mutex>
#include <utility>

namespace dftracer::utils::trace::views::duql_detail {

void Applier::columns_from_view(bool records) {
    cols_.clear();
    for (const auto& f : v_.output_schema().fields) {
        dataframe::DataType type = f.type;
        const dstd::StringView field = detail::window_inner(f.name);
        if (detail::is_own_token(f.name) && schema_.args_fallback &&
            !common::has_args_prefix(field))
            type = dataframe::scalar(root_first_type(field));
        else if (type.id == dataframe::TypeId::Unknown)
            type = dataframe::scalar(observed(field));
        cols_.push_back(
            {dstd::String(f.name), std::move(type), is_json(field), records});
    }
    if (!records) return;
    for (const auto& a : arrays_) {
        const auto i = field_index(a);
        if (i && cols_[*i].type.fields.empty() &&
            (cols_[*i].type.id == dataframe::TypeId::List ||
             cols_[*i].type.id == dataframe::TypeId::Unknown)) {
            auto [token, type] = list_type(tree(), a, schema_.args_fallback);
            cols_[*i].type = std::move(type);
            cols_[*i].json = token.starts_with(JSON_LIST);
        }
    }
}

dstd::Optional<dataframe::query::VectorColumn> Applier::scan_column(
    dstd::StringView base) {
    if (auto i = field_index(base)) {
        auto column = cols_[*i];
        if (scan_ && column.name != base && can_root_hold(base))
            column.type = dataframe::scalar(root_first_type(base));
        return column;
    }
    if (!scan_) return dstd::nullopt;
    dataframe::TypeId t = observed(base);
    if (t == dataframe::TypeId::Unknown && schema_.args_fallback)
        t = observed(dstd::fmt<"args.{}">(base));
    if (t == dataframe::TypeId::Unknown) return dstd::nullopt;
    return dataframe::query::VectorColumn{dstd::String(base),
                                          dataframe::scalar(t), is_json(base)};
}

dataframe::TypeId Applier::root_first_type(dstd::StringView f) {
    using T = dataframe::TypeId;
    const T root = observed(f);
    const T arg = observed(dstd::fmt<"args.{}">(f));
    const auto numeric = [](T t) { return t == T::Int64 || t == T::Float64; };
    if (arg == T::Unknown || arg == root) return root;
    if (root == T::Unknown && !can_root_hold(f)) return arg;
    return numeric(root) && numeric(arg) ? T::Float64 : T::Unknown;
}

bool Applier::can_root_hold(dstd::StringView f) {
    // The catalog leaves out the root `id`.
    return indexed(f, false) ||
           (f == "id" && schema_.decoder != trace::index::Decoder::Path);
}

bool Applier::indexed(dstd::StringView f, bool args) {
    const dstd::String d = dotted(f);
    for (const auto& leaf : tree()) {
        if (args && is_container(leaf)) continue;
        for (const dstd::String& p :
             {d, args && schema_.args_fallback ? "args." + d : dstd::String()})
            if (!p.empty() && (leaf.path == p || (leaf.path.size() > p.size() &&
                                                  leaf.path.starts_with(p) &&
                                                  leaf.path[p.size()] == '.')))
                return true;
    }
    return false;
}

void Applier::leave_scan(dstd::StringView stage) {
    if (!scan_) return;
    // A closed pipeline reads only its fields; otherwise every column
    // stays and the fields add what the scan does not give yet.
    dstd::Vector<dstd::String> read = names();
    dstd::Vector<dstd::String> only;
    bool narrow = closed_;
    const bool by_path = schema_.decoder == trace::index::Decoder::Path;
    const auto has = [](dstd::Span<const dstd::String> v, dstd::StringView n) {
        return std::find(v.begin(), v.end(), n) != v.end();
    };
    // Of two reads of one column the first stays: both give its value.
    const auto add = [&](dstd::Vector<dstd::String>& v, dstd::String f) {
        const auto name = detail::canonical_row_column_name(f, by_path);
        if (std::none_of(v.begin(), v.end(), [&](dstd::StringView x) {
                return detail::canonical_row_column_name(x, by_path) == name;
            }))
            v.push_back(std::move(f));
    };
    // Reads only list-skipping aggregates take, and the reads others take.
    dstd::Vector<dstd::String> scalar;
    dstd::Vector<dstd::String> whole;
    for (const auto& f : fields_) {
        const dstd::String arg = dstd::fmt<"args.{}">(f);
        const bool is_object = has(objects_, f);
        // A name whose column is an arg's, which its root value stays out of.
        const bool is_bare = schema_.args_fallback &&
                             !common::has_args_prefix(f) && f != "args" &&
                             detail::canonical_row_column_name(f, false) == arg;
        if (!is_object && (index(f) || arg_index(f))) {
            const dstd::String r = index(f)           ? f
                                   : can_root_hold(f) ? detail::own_token(f)
                                                      : arg;
            add(only, r);
            add(read, r);
            continue;
        }
        // A field the index does not list may still be in the events.
        const bool is_listed = indexed(f);
        narrow = narrow && is_listed;
        if (is_bare && !is_listed) {
            if (!closed_) add(read, arg);
            if (is_object) add(read, detail::member_token(f, f));
        }
        for (auto& r : scan_reads(tree(), f, is_array(f), arrays_,
                                  schema_.args_fallback, is_object)) {
            (has(scalars_, f) ? scalar : whole).push_back(r);
            const dstd::StringView path = common::strip_args_prefix(r);
            if (is_bare && (r == f || detail::select_source_field(r) != r))
                r = detail::own_token(r);
            else if (is_bare && can_root_hold(f))
                r = is_object ? detail::member_token(f, path)
                              : detail::own_token(path);
            add(only, r);
            add(read, std::move(r));
        }
    }
    if (narrow && !only.empty()) read = std::move(only);
    // A read the scan does not give yet needs a column, also when a narrow
    // read leaves out as many columns as it adds.
    const bool grows =
        std::any_of(read.begin(), read.end(),
                    [&](dstd::StringView r) { return !index(r).has_value(); });
    std::erase_if(scalar, [&](dstd::StringView r) { return has(whole, r); });
    if (!narrow && grows && name_paths(read, scalar)) {
        lines.push_back("scan names: " + joined(read));
    } else if (grows || (narrow && read.size() < cols_.size())) {
        for (auto& r : read)
            if (!detail::is_own_token(r) &&
                !index(detail::canonical_row_column_name(r, by_path)))
                r = detail::own_token(r);
        lines.push_back("scan select: " + joined(read));
        v_ = v_.select(std::move(read));
        columns_from_view(true);
    }
    for (const auto& c : cols_) {
        const dstd::StringView field = detail::window_inner(c.name);
        if (detail::is_own_token(c.name) && schema_.args_fallback &&
            detail::member_object(c.name).empty() &&
            !common::has_args_prefix(field) &&
            detail::column_name_of(detail::arg_key_of(field)) == field &&
            !index(dstd::fmt<"args.{}">(field)))
            only_hidden_.emplace_back(field);
    }
    scan_ = false;
    blocker_ = stage;
    lines.push_back("scan order: file, then line");
    v_ = ctx_.order(v_);
}

bool Applier::name_paths(dstd::Span<const dstd::String> read,
                         dstd::Vector<dstd::String> scalar) {
    if (!v_.filters_events()) return false;
    const bool by_path = schema_.decoder == trace::index::Decoder::Path;
    dstd::Vector<dataframe::Field> named;
    dstd::Vector<dstd::String> scalar_reads;
    for (std::size_t i = cols_.size(); i < read.size(); ++i) {
        // The scan names a column by its flat key, so `a[0]` comes as `a.0`.
        const bool is_own = detail::is_own_token(read[i]);
        const dstd::StringView field = detail::window_inner(read[i]);
        if (field != detail::select_source_field(field) ||
            field.starts_with(detail::list_token("", "").substr(0, 2)) ||
            detail::column_name_of(detail::arg_key_of(field)) != field)
            return false;
        named.push_back(
            dataframe::Field{dstd::String(read[i]),
                             dataframe::scalar(is_own ? root_first_type(field)
                                                      : observed(field)),
                             true});
        if (std::find(scalar.begin(), scalar.end(), field) != scalar.end())
            scalar_reads.push_back(
                detail::canonical_row_column_name(read[i], by_path));
    }
    scalar_reads_ = std::move(scalar_reads);
    v_ = detail::with_named_columns(v_, std::move(named), std::move(scalar));
    columns_from_view(true);
    return true;
}

dstd::Vector<dstd::String> Applier::names() const {
    dstd::Vector<dstd::String> out;
    out.reserve(cols_.size());
    for (const auto& c : cols_) out.push_back(c.name);
    return out;
}

dstd::Vector<dstd::String> Applier::visible_names() const {
    dstd::Vector<dstd::String> out = names();
    std::erase_if(out, detail::is_own_token);
    return out;
}

namespace {

// `cols` as terms read them: a hidden column has the name of its field, unless
// a visible column has that name.
dstd::Vector<dataframe::query::VectorColumn> as_terms_read(
    dstd::Vector<dataframe::query::VectorColumn> cols) {
    for (auto& c : cols) {
        if (!detail::is_own_token(c.name) ||
            !detail::member_object(c.name).empty())
            continue;
        dstd::String field(detail::window_inner(c.name));
        if (std::none_of(cols.begin(), cols.end(),
                         [&](const auto& x) { return x.name == field; }))
            c.name = std::move(field);
    }
    return cols;
}

}  // namespace

dstd::Vector<dataframe::query::VectorColumn> Applier::term_columns() const {
    return as_terms_read(cols_);
}

dstd::Vector<dstd::String> Applier::hidden_reads(dstd::StringView name) const {
    dstd::Set<dstd::String> out;
    if (!schema_.args_fallback || !common::has_args_prefix(name)) return {};
    const dstd::StringView field = common::strip_args_prefix(name);
    for (const auto& c : cols_) {
        const dstd::StringView object = detail::member_object(c.name);
        if (c.name == detail::own_token(field))
            out.insert(c.name);
        else if (!object.empty() && field.starts_with(object) &&
                 field.substr(object.size()).starts_with("."))
            out.insert(detail::member_token(object, field));
    }
    return {out.begin(), out.end()};
}

dstd::Vector<dataframe::DataType> Applier::types() const {
    dstd::Vector<dataframe::DataType> out;
    out.reserve(cols_.size());
    for (const auto& c : cols_) out.push_back(c.type);
    return out;
}

dstd::Optional<std::size_t> Applier::index(dstd::StringView name) const {
    for (std::size_t i = 0; i < cols_.size(); ++i)
        if (cols_[i].name == name) return i;
    return dstd::nullopt;
}

dstd::Optional<std::size_t> Applier::arg_index(dstd::StringView base) const {
    if (!schema_.args_fallback) return dstd::nullopt;
    return index(dstd::fmt<"args.{}">(base));
}

dataframe::Expr Applier::col(dstd::StringView name) const {
    return dataframe::expr_col(static_cast<std::int32_t>(*index(name)));
}

bool Applier::has_column_for(dstd::StringView base) const {
    auto under = [](dstd::StringView a, dstd::StringView b) {
        return a.size() > b.size() && a.starts_with(b) &&
               (a[b.size()] == '.' || a[b.size()] == '[');
    };
    dstd::String path_scratch;
    dstd::String name_scratch;
    auto reads = [&](dstd::StringView path) {
        const dstd::StringView flat = common::flat_key_view(path, path_scratch);
        for (const auto& c : term_columns()) {
            const dstd::StringView name = common::flat_key_view(
                detail::window_inner(c.name), name_scratch);
            if (name == flat || under(flat, name) || under(name, flat))
                return true;
        }
        return false;
    };
    return reads(base) ||
           (schema_.args_fallback && reads(dstd::fmt<"args.{}">(base)));
}

dstd::Result<dataframe::Expr> Applier::compile(const duql::TermRef& t,
                                               dstd::StringView text,
                                               bool condition) {
    if (auto h = hidden(t); !h) return h.error();
    // After the scan the columns are fixed, so a name none of them holds
    // is a mistake, not a missing field.
    if (!scan_) {
        dstd::Optional<dstd::String> missing;
        duql::for_each_term_field(*t, [&](const duql::TField& f) {
            if (!missing && f.root == duql::FieldRoot::Record &&
                !has_column_for(dstd::String(f.base)))
                missing = dstd::String(f.base);
        });
        if (missing)
            return refuse<"has no column '{}'; the columns here are {}">(
                *missing, joined(visible_names()));
    }
    const bool fb = schema_.args_fallback;
    if (untyped(*t)) return per_batch(t, text, condition);
    const auto cols = term_columns();
    auto e = condition ? dataframe::query::vectorize_condition(*t, cols, fb)
                       : dataframe::query::vectorize(*t, cols, fb);
    if (!e) return refuse<"{} in '{}'">(e.error().message(), text);
    return std::move(*e);
}

bool Applier::untyped(const duql::Term& t) const {
    bool out = false;
    const auto cols = term_columns();
    duql::for_each_term_field(t, [&](const duql::TField& f) {
        if (f.root != duql::FieldRoot::Record) return;
        for (const auto& c : cols)
            if (c.type.id == dataframe::TypeId::Unknown && !c.json &&
                (c.name == dstd::String(f.base) ||
                 (schema_.args_fallback &&
                  c.name == dstd::String("args." + f.base)) ||
                 (f.base.size() > c.name.size() && f.base.starts_with(c.name) &&
                  f.base[c.name.size()] == '.')))
                out = true;
    });
    return out;
}

dstd::Result<dataframe::Expr> Applier::per_batch(const duql::TermRef& t,
                                                 dstd::StringView text,
                                                 bool condition) {
    const dstd::String name = "__duql_t_" + dstd::to_string(typed_++);
    dstd::Vector<dataframe::query::VectorColumn> next = cols_;
    next.push_back(
        {name, dataframe::scalar(condition ? dataframe::TypeId::Bool
                                           : dataframe::TypeId::Unknown)});
    next.back().term = t.get();
    struct Cache {
        std::mutex mu;
        dstd::Map<dstd::Vector<dataframe::TypeId>, dataframe::Expr> exprs;
    };
    map_rows(
        [t, text = dstd::String(text), condition, name, cols = term_columns(),
         fb = schema_.args_fallback, cache = dstd::make_shared<Cache>()](
            dataframe::DataFrame f) -> dstd::Result<dataframe::DataFrame> {
            dstd::Vector<dataframe::query::VectorColumn> typed = cols;
            dstd::Vector<dataframe::TypeId> types;
            for (std::size_t i = 0; i < typed.size(); ++i) {
                if (typed[i].type.id == dataframe::TypeId::Unknown)
                    typed[i].type = f.columns[i].data_type();
                types.push_back(typed[i].type.id);
            }
            dataframe::Expr e;
            {
                std::lock_guard<std::mutex> lock(cache->mu);
                auto it = cache->exprs.find(types);
                if (it == cache->exprs.end()) {
                    auto built =
                        condition ? dataframe::query::vectorize_condition(
                                        *t, typed, fb)
                                  : dataframe::query::vectorize(*t, typed, fb);
                    if (!built)
                        return common::make_error<"{} in '{}'">(
                            common::ErrorCode::InvalidArgument,
                            built.error().message(), text);
                    it = cache->exprs.emplace(types, std::move(*built)).first;
                }
                e = it->second;
            }
            // Series*>
            dstd::Vector<const dataframe::Series*> inputs;
            for (const auto& c : f.columns) inputs.push_back(&c);
            auto out = dataframe::eval(e, inputs);
            if (!out) return out.error();
            f.names.emplace_back(name);
            f.columns.push_back(std::move(*out));
            return f;
        },
        std::move(next), dstd::fmt<"per batch {} = {}">(name, text));
    return dataframe::expr_col(static_cast<std::int32_t>(cols_.size() - 1));
}

void Applier::map_rows(FrameFn fn,
                       dstd::Vector<dataframe::query::VectorColumn> next,
                       dstd::String line) {
    lines.push_back(std::move(line));
    dataframe::Schema schema;
    for (const auto& c : next)
        schema.fields.push_back(
            dataframe::Field{dstd::String(c.name), c.type, true});
    dstd::Vector<dstd::Pair<dstd::String, dataframe::TypeId>> in;
    for (const auto& c : cols_) in.emplace_back(c.name, c.type.id);
    v_ = v_.with_lazy(map_source(
        v_.lazy(), std::move(schema),
        [in = std::move(in), fn = std::move(fn)](
            dataframe::DataFrame f) -> dstd::Result<dataframe::DataFrame> {
            auto out = fn(aligned(std::move(f), in));
            if (out || out.error().message().starts_with("View::duql "))
                return out;
            // A batch error names the View, as the errors of the compile do,
            // and keeps its code, so a cancelled batch still reads as one.
            const dstd::Error& e = out.error();
            const common::ErrorCode code = common::errorcode_of(e);
            if (e.is_code(code))
                return common::make_error<"View::duql {}">(code, e.message());
            return dstd::Unexpected(dstd::Error::from_format<"View::duql {}">(
                e.condition(), e.message()));
        }));
    cols_ = std::move(next);
}

Status Applier::hidden(const duql::TermRef& t) {
    // A call inside a quantifier's condition reads the element, which
    // only the quantifier's own frame holds.
    dstd::Vector<const duql::Term*> inner;
    duql::for_each_term(*t, [&](const duql::Term& x) {
        if (const auto* q = std::get_if<duql::TQuant>(&x.node))
            duql::for_each_term(
                *q->cond, [&](const duql::Term& y) { inner.push_back(&y); });
    });
    // The vectorizer reads a list literal that contains() tests directly.
    dstd::Vector<const duql::Term*> literal;
    duql::for_each_term(*t, [&](const duql::Term& x) {
        if (const auto* c = std::get_if<duql::TCall>(&x.node);
            c && c->fn == duql::Fn::Contains &&
            std::holds_alternative<duql::TList>(c->args[0]->node))
            literal.push_back(c->args[0].get());
    });
    dstd::Vector<const duql::Term*> found;
    duql::for_each_term(*t, [&](const duql::Term& x) {
        const auto* l = std::get_if<duql::TLookup>(&x.node);
        if (std::holds_alternative<duql::TQuant>(x.node) || (l && !l->all) ||
            (dataframe::query::is_column_term(x) &&
             std::find(inner.begin(), inner.end(), &x) == inner.end() &&
             std::find(literal.begin(), literal.end(), &x) == literal.end()))
            found.push_back(&x);
    });
    for (auto it = found.rbegin(); it != found.rend(); ++it) {
        Status done;
        if (std::holds_alternative<duql::TQuant>((*it)->node))
            done = quantifier(t, *it);
        else if (dataframe::query::is_column_term(**it))
            done = call(t, *it);
        else
            done = lookup(t, *it);
        if (!done) return done;
    }
    return {};
}

namespace {

// The keys of the object whose columns in `cols` start with `prefix` into
// `keys`, `args` and `types`, one per key; a key over deeper columns reads
// whether any of them holds a value.
Status keys_under(dstd::Span<const dataframe::query::VectorColumn> cols,
                  dstd::StringView prefix, dstd::StringView text, bool values,
                  dstd::Vector<dstd::String>& keys,
                  dstd::Vector<dataframe::Expr>& args,
                  dstd::Vector<dataframe::DataType>& types) {
    auto col = [](std::size_t i) {
        return dataframe::expr_col(static_cast<std::int32_t>(i));
    };
    dstd::Map<dstd::String, dstd::Vector<std::size_t>> under;
    for (std::size_t i = 0; i < cols.size(); ++i) {
        if (!cols[i].name.starts_with(prefix)) continue;
        const dstd::String rest = cols[i].name.substr(prefix.size());
        under[rest.substr(0, common::column_key_end(rest))].push_back(i);
    }
    for (const auto& [key, at] : under) {
        const dstd::String direct = dstd::String(prefix) + key;
        const dstd::StringView shown = detail::window_inner(direct);
        keys.push_back(common::decode_column_key(key, false));
        if (at.size() == 1 && cols[at.front()].name == direct &&
            !cols[at.front()].json) {
            args.push_back(col(at.front()));
            types.push_back(cols[at.front()].type);
            continue;
        }
        if (values)
            return refuse<
                "'{}' reads '{}', which holds an object or list; only a scan "
                "filter evaluates it">(text, shown);
        dataframe::Expr any;
        for (const std::size_t i : at) {
            const dataframe::Expr has = dataframe::expr_is_null(col(i), false);
            any = any.valid() ? dataframe::expr_logical(
                                    dataframe::LogicalOp::Or, any, has)
                              : has;
        }
        args.push_back(dataframe::expr_select(
            any, dataframe::expr_lit_bool(true),
            dataframe::expr_lit_null(dataframe::TypeId::Bool)));
        types.push_back(dataframe::scalar(dataframe::TypeId::Bool));
    }
    return {};
}

// The path of the columns under the object `base`: that of its member_token
// columns, `base.`, or `args.base.` when `cols` has none of the two and bare
// names read args.
dstd::String object_prefix(
    dstd::Span<const dataframe::query::VectorColumn> cols,
    dstd::StringView base, bool args_fallback) {
    const auto has = [&](dstd::StringView p) {
        return std::any_of(cols.begin(), cols.end(), [&](const auto& c) {
            return c.name.starts_with(p);
        });
    };
    dstd::String prefix = dstd::String(base) + ".";
    dstd::String members = detail::member_token(base, prefix);
    if (has(members)) return members;
    return args_fallback && !has(prefix) ? "args." + prefix : prefix;
}

}  // namespace

Status Applier::object_fields(const duql::TField& f, dstd::StringView text,
                              bool values, dstd::Vector<dstd::String>& keys,
                              dstd::Vector<dataframe::Expr>& args,
                              dstd::Vector<dataframe::DataType>& types) {
    if (f.root != duql::FieldRoot::Record || f.neg_at != f.steps.size())
        return {};
    // A scan column of the object's own name has the events' other values.
    if (const auto i = field_index(f.base);
        i && cols_[*i].type.id != dataframe::TypeId::Struct) {
        if (!cols_[*i].record && !detail::is_own_token(cols_[*i].name))
            return {};
    } else if (i) {
        for (const auto& x : cols_[*i].type.fields) keys.emplace_back(x.name);
        args.push_back(col(cols_[*i].name));
        types.push_back(cols_[*i].type);
        return {};
    }
    const auto cols = term_columns();
    return keys_under(cols, object_prefix(cols, f.base, schema_.args_fallback),
                      text, values, keys, args, types);
}

namespace {

// The constant operands of the UDF call `c`, as bind reads them: borrowed
// from the term, null where an operand is no constant.
struct UdfConsts {
    dstd::Vector<dftu_scalar> scalars;
    dstd::Vector<const dftu_scalar*> pointers;
};

UdfConsts udf_consts(const duql::TCall& c) {
    UdfConsts out;
    out.scalars.resize(c.args.size());
    out.pointers.assign(c.args.size(), nullptr);
    for (std::size_t i = 0; i < c.args.size(); ++i) {
        const auto* k = std::get_if<duql::TConst>(&c.args[i]->node);
        if (!k) continue;
        dftu_scalar& s = out.scalars[i];
        if (const auto* v = std::get_if<std::int64_t>(&k->value)) {
            s.kind = DFTU_SCALAR_TAG_I64;
            s.value.i = *v;
        } else if (const auto* u = std::get_if<std::uint64_t>(&k->value)) {
            s.kind = DFTU_SCALAR_TAG_U64;
            s.value.u = *u;
        } else if (const auto* d = std::get_if<double>(&k->value)) {
            s.kind = DFTU_SCALAR_TAG_F64;
            s.value.d = *d;
        } else if (const auto* b = std::get_if<bool>(&k->value)) {
            s.kind = DFTU_SCALAR_TAG_I64;
            s.value.i = *b ? 1 : 0;
        } else if (const auto* str = std::get_if<dstd::String>(&k->value)) {
            s.kind = DFTU_SCALAR_TAG_STR;
            s.value.s = str->data();
            s.len = static_cast<std::uint32_t>(str->size());
        } else {
            continue;
        }
        out.pointers[i] = &s;
    }
    return out;
}

// `f` with the column `name` appended: the Series `compute(inputs, rows)`
// returns for the columns of `f`, or its error.
template <class Compute>
dstd::Result<dataframe::DataFrame> with_computed(dataframe::DataFrame f,
                                                 dstd::StringView name,
                                                 Compute compute) {
    dstd::Vector<const dataframe::Series*> inputs;
    for (const auto& x : f.columns) inputs.push_back(&x);
    auto column = compute(inputs, f.num_rows());
    if (!column) return column.error();
    f.names.emplace_back(name);
    f.columns.push_back(std::move(*column));
    return f;
}

dstd::Result<void> eval_args(dstd::Span<const dataframe::Expr> args,
                             dstd::Span<const dataframe::Series* const> inputs,
                             dstd::Vector<dataframe::Series>& values) {
    for (const auto& a : args) {
        auto value = dataframe::eval(a, inputs);
        if (!value) return value.error();
        values.push_back(std::move(*value));
    }
    return {};
}

// with_computed over `finish(values, rows)`, `values` being `args` evaluated
// over the columns of `f`.
template <class Finish>
dstd::Result<dataframe::DataFrame> with_evaluated(
    dataframe::DataFrame f, dstd::StringView name,
    dstd::Span<const dataframe::Expr> args, Finish finish) {
    return with_computed(
        std::move(f), name,
        [&](dstd::Span<const dataframe::Series* const> inputs,
            std::int64_t rows) -> dstd::Result<dataframe::Series> {
            dstd::Vector<dataframe::Series> values;
            if (auto evaluated = eval_args(args, inputs, values); !evaluated)
                return evaluated.error();
            return finish(values, rows);
        });
}

dstd::Result<dataframe::DataFrame> run_udf_batch(
    const dataframe::UdfBinding& binding,
    dstd::Span<const dataframe::Expr> args, dstd::StringView name,
    dataframe::DataFrame f) {
    return with_evaluated(
        std::move(f), name, args,
        [&](dstd::Vector<dataframe::Series>& values,
            std::int64_t rows) -> dstd::Result<dataframe::Series> {
            dstd::Vector<const dataframe::Series*> columns;
            for (const auto& v : values) columns.push_back(&v);
            return binding.run(dstd::Span<const dataframe::Series* const>(
                                   columns.data(), columns.size()),
                               rows);
        });
}

// keys() or values() of the object `f` over the columns of one batch `f`
// whose fields no plan typed: its struct column, else the columns under it.
// The batch may hold columns under the object that the plan does not list.
dstd::Result<dataframe::DataFrame> batch_object_call(
    const duql::Term& term, const duql::TField& field, bool values,
    bool args_fallback, dstd::StringView text, dstd::StringView name,
    dataframe::DataFrame f) {
    dstd::Vector<dataframe::query::VectorColumn> have;
    have.reserve(f.names.size());
    for (std::size_t i = 0; i < f.names.size(); ++i)
        have.push_back(
            {dstd::String(f.names[i].view()), f.columns[i].data_type()});
    have = as_terms_read(std::move(have));
    dstd::Vector<dstd::String> keys;
    dstd::Vector<dataframe::Expr> args;
    dstd::Vector<dataframe::DataType> types;
    const dstd::String base(field.base);
    const dstd::String in_args = "args." + base;
    const auto st = std::find_if(have.begin(), have.end(), [&](const auto& c) {
        return c.type.id == dataframe::TypeId::Struct &&
               (c.name == base || (args_fallback && c.name == in_args));
    });
    // A list flattens its items under the same path as an object its
    // members, so a row that holds a list reads no keys.
    const auto ls = std::find_if(have.begin(), have.end(), [&](const auto& c) {
        return (c.type.id == dataframe::TypeId::List ||
                c.type.id == dataframe::TypeId::LargeList) &&
               (c.name == base || (args_fallback && c.name == in_args));
    });
    const dstd::String prefix = object_prefix(have, base, args_fallback);
    const bool has_members = detail::is_own_token(prefix);
    const bool all_lists = !has_members && ls != have.end() &&
                           f.columns[ls - have.begin()].null_count() == 0;
    if (st != have.end()) {
        for (const auto& x : st->type.fields) keys.emplace_back(x.name);
        args.push_back(
            dataframe::expr_col(static_cast<std::int32_t>(st - have.begin())));
        types.push_back(st->type);
    } else if (!all_lists) {
        if (auto done =
                keys_under(have, prefix, text, values, keys, args, types);
            !done)
            return done.error();
        if (!has_members && ls != have.end()) {
            const dataframe::Expr no_list =
                dataframe::expr_is_null(dataframe::expr_col(
                    static_cast<std::int32_t>(ls - have.begin())));
            for (std::size_t k = 0; k < args.size(); ++k)
                if (!dataframe::is_nested(types[k].id))
                    args[k] = dataframe::expr_select(
                        no_list, args[k],
                        dataframe::expr_lit_null(types[k].id));
        }
    }
    auto called = dataframe::query::call_type(term, types);
    if (!called)
        return common::make_error<"'{}': {}">(
            common::ErrorCode::InvalidArgument, text, called.error().message());
    const dstd::Optional<dataframe::DataType> type = *called;
    return with_evaluated(
        std::move(f), name, args,
        [&](dstd::Vector<dataframe::Series>& got,
            std::int64_t rows) -> dstd::Result<dataframe::Series> {
            if (!type)
                return dataframe::Series::nulls(dataframe::TypeId::Bool, rows);
            return dataframe::query::call_column(term, got, keys, *type, rows);
        });
}

}  // namespace

Status Applier::push_arg(const duql::Term& a, dstd::StringView text,
                         dstd::Vector<dataframe::Expr>& args) {
    if (const auto* inner = std::get_if<duql::TCall>(&a.node);
        inner && inner->fn == duql::Fn::ParseJson)
        return refuse<
            "'{}' reads a parse_json() value, which only a scan "
            "filter evaluates">(text);
    auto e =
        dataframe::query::vectorize(a, term_columns(), schema_.args_fallback);
    if (!e) return refuse<"{} in '{}'">(e.error().message(), text);
    args.push_back(std::move(*e));
    return {};
}

Status Applier::udf_call(const duql::TermRef& t, const duql::Term* term) {
    const auto& c = std::get<duql::TCall>(term->node);
    if (std::any_of(cols_.begin(), cols_.end(),
                    [&](const auto& x) { return x.call == &c; }))
        return {};
    const dstd::String text = dstd::String(duql::term_text(*term));
    dstd::SharedPtr<const dataframe::UdfRecord> udf =
        dataframe::find_udf(c.udf);
    if (!udf) return refuse<"udf '{}' is not registered">(c.udf);
    dstd::Vector<dataframe::Expr> args;
    dstd::Vector<dataframe::DataType> arg_types;
    dstd::Vector<bool> per_batch;
    for (const auto& a : c.args) {
        if (auto pushed = push_arg(*a, text, args); !pushed)
            return pushed.error();
        auto inferred = dataframe::infer_type(args.back(), types());
        if (!inferred) return inferred.error();
        arg_types.push_back(std::move(*inferred));
        per_batch.push_back(arg_types.back().id == dataframe::TypeId::Unknown &&
                            untyped(*a));
    }
    const dstd::String name = "__duql_c_" + dstd::to_string(calls_++);
    dstd::Vector<dataframe::query::VectorColumn> next = cols_;
    next.push_back({name, dataframe::scalar(dataframe::TypeId::Unknown)});
    next.back().call = &c;
    if (std::find(per_batch.begin(), per_batch.end(), true) !=
        per_batch.end()) {
        // An operand of no known type: each batch binds the UDF to the
        // types of its own operand columns.
        map_rows(
            [t, term, udf, args, arg_types, per_batch, text, name](
                dataframe::DataFrame f) -> dstd::Result<dataframe::DataFrame> {
                const auto& call = std::get<duql::TCall>(term->node);
                dstd::Vector<const dataframe::Series*> inputs;
                for (const auto& x : f.columns) inputs.push_back(&x);
                dstd::Vector<dataframe::DataType> types = arg_types;
                for (std::size_t i = 0; i < args.size(); ++i) {
                    if (!per_batch[i]) continue;
                    auto value = dataframe::eval(args[i], inputs);
                    if (!value) return value.error();
                    types[i] = value->data_type();
                }
                const UdfConsts consts = udf_consts(call);
                auto bound = dataframe::bind_udf(
                    udf,
                    dstd::Span<const dataframe::DataType>(types.data(),
                                                          types.size()),
                    dstd::Span<const dftu_scalar* const>(
                        consts.pointers.data(), consts.pointers.size()));
                if (!bound)
                    return common::make_error<"{} in '{}'">(
                        common::ErrorCode::InvalidArgument,
                        bound.error().message(), text);
                return run_udf_batch(*bound, args, name, std::move(f));
            },
            std::move(next), dstd::fmt<"udf {} per batch = {}">(name, text));
        return {};
    }
    const UdfConsts consts = udf_consts(c);
    auto bound = dataframe::bind_udf(
        udf,
        dstd::Span<const dataframe::DataType>(arg_types.data(),
                                              arg_types.size()),
        dstd::Span<const dftu_scalar* const>(consts.pointers.data(),
                                             consts.pointers.size()));
    if (!bound) return refuse<"{} in '{}'">(bound.error().message(), text);
    next.back().type = bound->result_type();
    auto binding =
        dstd::make_shared<const dataframe::UdfBinding>(std::move(*bound));
    map_rows(
        [t, binding, args,
         name](dataframe::DataFrame f) -> dstd::Result<dataframe::DataFrame> {
            return run_udf_batch(*binding, args, name, std::move(f));
        },
        std::move(next), dstd::fmt<"udf {} = {}">(name, text));
    return {};
}

Status Applier::call(const duql::TermRef& t, const duql::Term* term) {
    const auto* c = std::get_if<duql::TCall>(&term->node);
    if (c && c->fn == duql::Fn::Udf) return udf_call(t, term);
    const auto* ix = std::get_if<duql::TIndex>(&term->node);
    const auto* ls = std::get_if<duql::TList>(&term->node);
    if (std::any_of(cols_.begin(), cols_.end(), [&](const auto& x) {
            return (c && x.call == c) || (ix && x.index == ix) ||
                   (ls && x.list == ls);
        }))
        return {};
    const dstd::String text = dstd::String(duql::term_text(*term));
    dstd::Vector<const duql::Term*> operands;
    if (c)
        for (const auto& a : c->args) operands.push_back(a.get());
    else if (ix)
        operands = {ix->array.get(), ix->index.get()};
    else
        for (const auto& a : ls->items) operands.push_back(a.get());
    dstd::Vector<dataframe::Expr> args;
    dstd::Vector<dataframe::DataType> arg_types;
    dstd::Vector<dstd::String> keys;
    const duql::TField* object = nullptr;
    if (c && (c->fn == duql::Fn::Keys || c->fn == duql::Fn::Values)) {
        if (const auto* f = std::get_if<duql::TField>(&c->args[0]->node)) {
            if (f->root == duql::FieldRoot::Record &&
                f->neg_at == f->steps.size() && untyped(*c->args[0]))
                object = f;
            else if (auto done =
                         object_fields(*f, text, c->fn == duql::Fn::Values,
                                       keys, args, arg_types);
                     !done)
                return done;
        }
    } else {
        for (const auto* a : operands) {
            if (auto pushed = push_arg(*a, text, args); !pushed)
                return pushed.error();
            if (ls && dataframe::query::is_null_term(*a, term_columns(),
                                                     schema_.args_fallback)) {
                arg_types.push_back(
                    dataframe::scalar(dataframe::TypeId::Unknown));
            } else {
                auto inferred = dataframe::infer_type(args.back(), types());
                if (!inferred) return inferred.error();
                arg_types.push_back(std::move(*inferred));
            }
        }
    }
    const dstd::String name = "__duql_c_" + dstd::to_string(calls_++);
    auto mark = [&](dataframe::query::VectorColumn& col) {
        col.call = c;
        col.index = ix;
        col.list = ls;
    };
    if (object) {
        // The first scan of a source types no field: each batch reads the
        // object's keys from its own columns, as a typed plan reads them.
        dstd::Vector<dataframe::query::VectorColumn> next = cols_;
        next.push_back({name, dataframe::scalar(dataframe::TypeId::Unknown)});
        mark(next.back());
        map_rows(
            [term, object, values = c->fn == duql::Fn::Values,
             fb = schema_.args_fallback, text, name](
                dataframe::DataFrame f) -> dstd::Result<dataframe::DataFrame> {
                return batch_object_call(*term, *object, values, fb, text, name,
                                         std::move(f));
            },
            std::move(next), dstd::fmt<"call {} per batch = {}">(name, text));
        return {};
    }
    // An operand of no known type: each batch types the call from its
    // own operand columns, as a plan that declared them so would.
    dstd::Vector<bool> per_batch(operands.size(), false);
    for (std::size_t i = 0; i < operands.size() && i < arg_types.size(); ++i)
        per_batch[i] = arg_types[i].id == dataframe::TypeId::Unknown &&
                       untyped(*operands[i]);
    if (std::find(per_batch.begin(), per_batch.end(), true) !=
        per_batch.end()) {
        dstd::Vector<dataframe::query::VectorColumn> next = cols_;
        next.push_back({name, dataframe::scalar(dataframe::TypeId::Unknown)});
        mark(next.back());
        map_rows(
            [term, args, keys, arg_types, per_batch, text, name](
                dataframe::DataFrame f) -> dstd::Result<dataframe::DataFrame> {
                // Series*>
                dstd::Vector<const dataframe::Series*> inputs;
                for (const auto& x : f.columns) inputs.push_back(&x);
                dstd::Vector<dataframe::Series> values;
                dstd::Vector<dataframe::DataType> types = arg_types;
                for (std::size_t i = 0; i < args.size(); ++i) {
                    auto value = dataframe::eval(args[i], inputs);
                    if (!value) return value.error();
                    values.push_back(std::move(*value));
                    if (per_batch[i]) types[i] = values.back().data_type();
                }
                auto called = dataframe::query::call_type(*term, types);
                if (!called)
                    return common::make_error<"'{}': {}">(
                        common::ErrorCode::InvalidArgument, text,
                        called.error().message());
                dstd::Optional<dataframe::DataType> type = *called;
                const std::int64_t rows = f.num_rows();
                f.names.emplace_back(name);
                f.columns.push_back(type ? dataframe::query::call_column(
                                               *term, values, keys, *type, rows)
                                         : dataframe::Series::nulls(
                                               dataframe::TypeId::Bool, rows));
                return f;
            },
            std::move(next), dstd::fmt<"call {} per batch = {}">(name, text));
        return {};
    }
    auto called = dataframe::query::call_type(*term, arg_types);
    if (!called) return refuse<"'{}': {}">(text, called.error().message());
    dstd::Optional<dataframe::DataType> type = *called;
    if (!type) {
        if (auto done = with_column(
                name, dataframe::expr_lit_null(dataframe::TypeId::Bool), text);
            !done)
            return done;
        cols_.back().type = dataframe::scalar(dataframe::TypeId::Unknown);
        mark(cols_.back());
        return {};
    }
    dstd::Vector<dataframe::query::VectorColumn> next = cols_;
    next.push_back({name, *type, c && c->fn == duql::Fn::ParseJson, false});
    mark(next.back());
    map_rows(
        [t, term, args, keys, type = *type,
         name](dataframe::DataFrame f) -> dstd::Result<dataframe::DataFrame> {
            return with_evaluated(
                std::move(f), name, args,
                [&](dstd::Vector<dataframe::Series>& values,
                    std::int64_t rows) -> dstd::Result<dataframe::Series> {
                    return dataframe::query::call_column(*term, values, keys,
                                                         type, rows);
                });
        },
        std::move(next), dstd::fmt<"call {} = {}">(name, text));
    return {};
}

Status Applier::ready(const dstd::SharedPtr<const detail::BuildStep>& step) {
    if (!step) return {};
    auto ran = step->run(dstd::nullopt);
    if (!ran) return ran.error();
    return {};
}

template <class Node>
void Applier::map_query_column(
    const duql::TermRef& t, const Node* node,
    dstd::Result<dataframe::Series> (*run)(
        const Node&, dstd::Span<const dataframe::Series* const>,
        dstd::Span<const dataframe::query::VectorColumn>, bool),
    dstd::String name, dstd::Vector<dataframe::query::VectorColumn> in,
    dstd::Vector<dataframe::query::VectorColumn> next, dstd::String line) {
    map_rows(
        [t, node, run, in = std::move(in), name, step = step_,
         fb = schema_.args_fallback](
            dataframe::DataFrame f) -> dstd::Result<dataframe::DataFrame> {
            if (auto bound = ready(step); !bound) return bound.error();
            return with_computed(
                std::move(f), name,
                [&](dstd::Span<const dataframe::Series* const> inputs,
                    std::int64_t) -> dstd::Result<dataframe::Series> {
                    auto column = run(*node, inputs, in, fb);
                    if (!column) return refuse<"{}">(column.error().message());
                    return column;
                });
        },
        std::move(next), std::move(line));
}

Status Applier::quantifier(const duql::TermRef& t, const duql::Term* term) {
    const auto* q = &std::get<duql::TQuant>(term->node);
    if (std::any_of(cols_.begin(), cols_.end(),
                    [q](const auto& c) { return c.quant == q; }))
        return {};
    if (const auto* f = std::get_if<duql::TField>(&q->subject->node);
        f && f->root == duql::FieldRoot::Record && !array_field(*q->subject))
        return refuse<
            "'{}' walks a negative index; only a scan filter evaluates it">(
            duql::term_text(*term));
    if (const auto* f = array_field(*q->subject))
        if (const auto i = field_index(dstd::String(f->base));
            i && cols_[*i].json)
            return refuse<
                "'{}' reads '{}', whose elements mix types; only a scan "
                "filter evaluates it">(duql::term_text(*term), f->base);
    const dstd::String name = "__duql_q_" + dstd::to_string(quants_++);
    dstd::Vector<dataframe::query::VectorColumn> in = term_columns();
    dstd::Vector<dataframe::query::VectorColumn> next = cols_;
    next.push_back(
        {name, dataframe::scalar(dataframe::TypeId::Bool), false, false, q});
    map_query_column(
        t, q, &dataframe::query::quantify, name, std::move(in), std::move(next),
        dstd::fmt<"quantify {} = {}">(name, duql::term_text(*term)));
    return {};
}

dataframe::DataType Applier::side_type(std::size_t side,
                                       dstd::StringView name) const {
    const auto& cols = ctx_.sides->columns[side];
    for (const auto& c : cols)
        if (c.name == name) return c.type;
    if (schema_.args_fallback)
        for (const auto& c : cols)
            if (c.name == "args." + dstd::String(name)) return c.type;
    return dataframe::scalar(dataframe::TypeId::Unknown);
}

dstd::Result<dstd::Vector<dstd::String>> Applier::key_columns(
    const duql::TermRef& t, const duql::TLookup& l, dstd::StringView id) {
    dstd::Vector<dstd::String> out;
    for (std::size_t k = 0; k < l.keys.size(); ++k) {
        const duql::TermRef key(t, l.keys[k].get());
        auto column =
            source({"", key, duql::term_text(*key)},
                   dstd::fmt<"__duql_lk{}_{}">(id, dstd::to_string(k)));
        if (!column) return column.error();
        out.push_back(std::move(*column));
    }
    return out;
}

dstd::Result<dataframe::LazyFrame> Applier::joined_side(
    const duql::TLookup& l, dstd::Vector<dstd::String>& right, bool& memory,
    dstd::StringView marker) {
    const auto& side_cols = ctx_.sides->columns[l.side];
    if (l.kind == duql::LookupKind::In) {
        if (side_cols.size() != l.keys.size())
            return refuse<
                "the sub-query '{}' gives {} columns; 'in' compares {}">(
                l.name, side_cols.size(), l.keys.size() - l.correlated);
        for (const auto& c : side_cols) right.push_back(c.name);
    } else {
        right.clear();
        for (const auto& t : l.target) right.emplace_back(t);
    }
    auto side = side_plan(l.side, memory);
    if (!side) return side.error();
    if (marker.empty()) return std::move(*side);
    return side->with_column(std_str(marker), dataframe::expr_lit_bool(true));
}

bool Applier::typed_keys(const duql::TLookup& l) const {
    const auto& side_cols = ctx_.sides->columns[l.side];
    if (side_cols.size() != l.keys.size()) return false;
    for (std::size_t k = 0; k < l.keys.size(); ++k) {
        const auto* f = whole_field(l.keys[k].get());
        const auto i = f ? index(f->base) : dstd::nullopt;
        if (!i) return false;
        const dataframe::DataType& a = cols_[*i].type;
        const dataframe::DataType& b = side_cols[k].type;
        const bool exact = is_integer(a.id) ||
                           a.id == dataframe::TypeId::String ||
                           a.id == dataframe::TypeId::Bool;
        if (!exact || a.id != b.id || a.is_json() || b.is_json()) return false;
    }
    return true;
}

Status Applier::semi_join(const duql::TermRef& t, const duql::TLookup& l) {
    const dstd::Vector<dstd::String> before = names();
    const dstd::String id = dstd::to_string(lookups_++);
    auto keys = key_columns(t, l, id);
    if (!keys) return keys.error();
    const dstd::Vector<dstd::String>& left = *keys;
    dstd::Vector<dstd::String> right;
    bool memory = false;
    auto joined = joined_side(l, right, memory, "");
    if (!joined) return joined.error();
    dataframe::LazyFrame side = std::move(*joined);
    lines.push_back(dstd::fmt<"semi join {} on {}{}">(
        l.name, duql_detail::joined(left),
        memory ? " (side from memory)" : " (side joined, sharing the scan)"));
    v_ =
        v_.with_lazy(v_.lazy().join(std::move(side), std_strs(left),
                                    std_strs(right), dataframe::JoinHow::Semi));
    if (names() != before) return keep(before);
    return {};
}

Status Applier::join_lookup(const duql::TermRef& t, const duql::Term* term) {
    const auto* l = &std::get<duql::TLookup>(term->node);
    const dstd::Vector<dstd::String> before = names();
    const dstd::String id = dstd::to_string(lookups_++);
    const dstd::String name = "__duql_l_" + id;
    auto keys = key_columns(t, *l, id);
    if (!keys) return keys.error();
    const dstd::Vector<dstd::String> left = std::move(*keys);
    dstd::Vector<dstd::String> right;
    bool memory = false;
    const bool in = l->kind == duql::LookupKind::In;
    const dstd::String matched = "__duql_lm_" + id;
    auto joined_lazy =
        joined_side(*l, right, memory, in ? matched : dstd::String());
    if (!joined_lazy) return joined_lazy.error();
    dataframe::LazyFrame side = std::move(*joined_lazy);
    lines.push_back(dstd::fmt<"{} {} on {}{}">(
        in ? "lookup join" : "nest join", l->name, joined(left),
        memory ? " (side from memory)" : " (side joined, sharing the scan)"));
    dstd::Optional<std::size_t> field;
    dataframe::DataType type = dataframe::scalar(dataframe::TypeId::Bool);
    if (in) {
        v_ = v_.with_lazy(v_.lazy().join(std::move(side), std_strs(left),
                                         std_strs(right),
                                         dataframe::JoinHow::Lookup));
        cols_.push_back({matched, dataframe::scalar(dataframe::TypeId::Bool)});
    } else {
        dstd::Vector<dataframe::Field> fields;
        const auto& side_cols = ctx_.sides->columns[l->side];
        for (std::size_t c = 0; c < side_cols.size(); ++c) {
            fields.push_back(dataframe::Field{std_str(side_cols[c].name),
                                              side_cols[c].type, true});
            if (side_cols[c].name == dstd::String(l->column)) field = c;
        }
        if (!field)
            return refuse<"'{}' has no column '{}'">(l->name, l->column);
        type = side_cols[*field].type;
        v_ = v_.with_lazy(
            v_.lazy().join(std::move(side), std_strs(left), std_strs(right),
                           dataframe::JoinHow::Nest, std_str(matched)));
        cols_.push_back({matched, dataframe::list_of(dataframe::struct_of(
                                      std::move(fields)))});
    }
    dstd::Vector<dataframe::query::VectorColumn> next = cols_;
    next.push_back({name, type, false, false, nullptr, l});
    dstd::SharedPtr<Sides> strong = main_ ? ctx_.sides : nullptr;
    dstd::WeakPtr<Sides> weak = ctx_.sides;
    const std::size_t subject = l->keys.size() - l->correlated;
    const bool negated = l->negated;
    const dstd::String sub = dstd::String(l->name);
    const dstd::Optional<std::size_t> empty = l->empty;
    map_rows(
        [=](dataframe::DataFrame f) -> dstd::Result<dataframe::DataFrame> {
            auto at = [&](dstd::StringView n) -> const dataframe::Series* {
                for (std::size_t i = 0; i < f.names.size(); ++i)
                    if (dstd::StringView(f.names[i]) == n) return &f.columns[i];
                return nullptr;
            };
            dstd::Vector<dataframe::Series> key_series;
            for (const auto& k : left) {
                const dataframe::Series* s = at(k);
                if (!s)
                    return refuse<"the join of '{}' lost column '{}'">(sub, k);
                key_series.push_back(s->materialize());
            }
            dstd::Vector<const dataframe::Series*> ptrs;
            for (const auto& k : key_series) ptrs.push_back(&k);
            const dataframe::Series* marked = at(matched);
            if (!marked)
                return refuse<"the join of '{}' lost column '{}'">(sub,
                                                                   matched);
            dataframe::Series out;
            if (in) {
                out = dataframe::query::in_column(
                    ptrs, subject, marked->materialize(), negated);
            } else {
                dstd::SharedPtr<const dataframe::DataFrame> none;
                if (empty) {
                    dstd::SharedPtr<Sides> sides = strong;
                    if (!sides) {
                        auto owned = owner(weak);
                        if (!owned) return owned.error();
                        sides = std::move(*owned);
                    }
                    auto rows = sides->frame(*empty);
                    if (!rows) return rows.error();
                    none = std::move(*rows);
                }
                auto column = dataframe::query::scalar_column(
                    dstd::String(sub), ptrs, marked->materialize(), *field,
                    none.get());
                if (!column) return column.error();
                out = std::move(*column);
            }
            f.names.emplace_back(name);
            f.columns.push_back(std::move(out));
            return f;
        },
        std::move(next),
        dstd::fmt<"lookup {} = {}">(name, duql::term_text(*term)));
    dstd::Vector<dstd::String> keep_names = before;
    keep_names.push_back(name);
    return keep(std::move(keep_names));
}

Status Applier::lookup(const duql::TermRef& t, const duql::Term* term) {
    const auto* l = &std::get<duql::TLookup>(term->node);
    if (std::any_of(cols_.begin(), cols_.end(),
                    [l](const auto& c) { return c.lookup == l; }))
        return {};
    if (duql::joined(*l)) return join_lookup(t, term);
    dataframe::DataType type = dataframe::scalar(dataframe::TypeId::Bool);
    if (l->kind == duql::LookupKind::Arrow) {
        type = side_type(l->side, l->column);
    } else if (l->kind == duql::LookupKind::Scalar) {
        const auto& cols = ctx_.sides->columns[l->side];
        if (l->range == duql::RangeRead::Sum) {
            const dataframe::TypeId v = side_type(l->side, l->column).id;
            type = dataframe::scalar(v == dataframe::TypeId::Float32 ||
                                             v == dataframe::TypeId::Float64
                                         ? dataframe::TypeId::Float64
                                         : dataframe::TypeId::Int64);
        } else if (l->range == duql::RangeRead::Mean) {
            type = dataframe::scalar(dataframe::TypeId::Float64);
        } else if (l->range == duql::RangeRead::Count ||
                   l->range == duql::RangeRead::CountValues ||
                   l->range == duql::RangeRead::CountIf) {
            type = dataframe::scalar(dataframe::TypeId::Int64);
        } else if (!l->keys.empty())
            type = side_type(l->side, l->column);
        else if (!cols.empty())
            type = side_type(l->side, cols.front().name);
    }
    const dstd::String name = "__duql_l_" + dstd::to_string(lookups_++);
    dstd::Vector<dataframe::query::VectorColumn> in = term_columns();
    dstd::Vector<dataframe::query::VectorColumn> next = cols_;
    next.push_back({name, type, false, false, nullptr, l});
    map_query_column(t, l, &dataframe::query::lookup, name, std::move(in),
                     std::move(next),
                     dstd::fmt<"lookup {} = {}">(name, duql::term_text(*term)));
    return {};
}

Status Applier::with_column(dstd::StringView name, const dataframe::Expr& e,
                            dstd::StringView text) {
    auto type = dataframe::infer_type(e, types());
    if (!type) return type.error();
    v_ = v_.with_column(std_str(name), e);
    if (auto i = index(name))
        cols_[*i] = {dstd::String(name), std::move(*type), false};
    else
        cols_.push_back({dstd::String(name), std::move(*type), false});
    lines.push_back(dstd::fmt<"with_column {} = {}">(name, text));
    return {};
}

Status Applier::keep(dstd::Vector<dstd::String> keep, bool rest) {
    dstd::Vector<dataframe::query::VectorColumn> next;
    for (const auto& n : keep) {
        const auto i = index(n);
        if (!i) return refuse<"has no column '{}'">(n);
        next.push_back(cols_[*i]);
    }
    lines.push_back(dstd::fmt<"select {}">(joined(keep)));
    if (rest) keep.emplace_back(dataframe::REST_COLUMN);
    v_ = v_.with_lazy(v_.lazy().select(std_strs(keep)));
    cols_ = std::move(next);
    return {};
}

void Applier::rename(dstd::Vector<dstd::String> to) {
    for (std::size_t i = 0; i < to.size(); ++i) cols_[i].name = to[i];
    lines.push_back("rename " + joined(to));
    v_ = v_.with_lazy(v_.lazy().rename(std_strs(to)));
}

Status Applier::key_parts(dstd::Span<const duql::PipelineItem> keys,
                          dstd::Vector<dstd::String>& part,
                          dstd::String& text) {
    for (std::size_t k = 0; k < keys.size(); ++k) {
        auto column = source(keys[k], dstd::fmt<"__duql_part_{}">(k));
        if (!column) return column.error();
        part.push_back(std::move(*column));
        if (!text.empty()) text += ", ";
        text += keys[k].text;
    }
    return {};
}

dstd::Result<dstd::String> Applier::source(const duql::PipelineItem& it,
                                           dstd::String tmp) {
    const auto* f = std::get_if<duql::TField>(&it.term->node);
    if (f && f->base == it.name && f->neg_at == f->steps.size() &&
        index(it.name))
        return dstd::String(it.name);
    if (const auto* w = whole_field(it.term))
        if (const auto i = field_index(w->base)) return cols_[*i].name;
    auto compiled = compile(it.term, dstd::String(it.text));
    if (!compiled) return compiled.error();
    if (auto done = with_column(tmp, *compiled, dstd::String(it.text)); !done)
        return done.error();
    return tmp;
}

Status Applier::project(dstd::Span<const duql::PipelineItem> items) {
    dstd::Vector<dstd::String> sources;
    dstd::Vector<dstd::String> final_names;
    for (std::size_t i = 0; i < items.size(); ++i) {
        const dstd::String tmp = "__duql_" + dstd::to_string(i);
        auto found = source(items[i], tmp);
        if (!found) return found.error();
        dstd::String from = std::move(*found);
        if (std::find(sources.begin(), sources.end(), from) != sources.end()) {
            if (auto done =
                    with_column(tmp, col(from), dstd::String(items[i].text));
                !done)
                return done;
            from = tmp;
        }
        sources.push_back(std::move(from));
        final_names.push_back(dstd::String(items[i].name));
    }
    if (auto done = keep(std::move(sources), false); !done) return done;
    if (names() != final_names) rename(std::move(final_names));
    return {};
}

Status Applier::stage(const duql::PipelineWhere& w) {
    leave_scan("where");
    if (const auto* l = std::get_if<duql::TLookup>(&w.condition->node);
        l && l->kind == duql::LookupKind::In && !l->negated &&
        duql::joined(*l) && typed_keys(*l))
        return semi_join(w.condition, *l);
    return filter_after_scan(w.condition, w.text);
}

Status Applier::filter_after_scan(const duql::TermRef& condition,
                                  dstd::StringView text) {
    auto compiled = compile(condition, text, true);
    if (!compiled) return compiled.error();
    v_ = v_.filter(std::move(*compiled));
    lines.push_back(dstd::fmt<"filter after scan: {}">(text));
    return {};
}

Status Applier::stage(const duql::PipelineSelect& s) {
    leave_scan("select");
    return project(s.items);
}

Status Applier::stage(const duql::PipelineDerive& d) {
    leave_scan("derive");
    for (const auto& it : d.items) {
        auto compiled = compile(it.term, dstd::String(it.text));
        if (!compiled) return compiled.error();
        if (auto done = with_column(dstd::String(it.name), *compiled,
                                    dstd::String(it.text));
            !done)
            return done;
    }
    return {};
}

Status Applier::stage(const duql::PipelineDrop& d) {
    leave_scan("drop");
    cols_.erase(std::remove_if(cols_.begin(), cols_.end(),
                               [&](const dataframe::query::VectorColumn& c) {
                                   return std::any_of(
                                       d.names.begin(), d.names.end(),
                                       [&](dstd::StringView n) {
                                           return dstd::StringView(n) == c.name;
                                       });
                               }),
                cols_.end());
    for (const dstd::StringView n : d.names)
        if (common::has_args_prefix(n))
            std::erase(only_hidden_, common::strip_args_prefix(n));
    lines.push_back(dstd::fmt<"drop {}">(joined(d.names)));
    v_ = v_.with_lazy(v_.lazy().drop(std_strs(strings_of(d.names))));
    return {};
}

Status Applier::stage(const duql::PipelineRename& r) {
    leave_scan("rename");
    dstd::Vector<dstd::String> from, to;
    for (const auto& [next, old] : r.pairs) {
        // A field that is no column of the rows, such as a list, was read for
        // this stage. A bare name of an arg names no column.
        const bool is_read = !index(old) && (!schema_.args_fallback ||
                                             common::has_args_prefix(old));
        if (common::has_args_prefix(old))
            std::erase(only_hidden_, common::strip_args_prefix(old));
        from.push_back(is_read ? detail::own_token(old) : dstd::String(old));
        to.push_back(dstd::String(next));
    }
    dstd::Vector<dstd::String> after = names();
    for (std::size_t k = 0; k < from.size(); ++k)
        if (const auto i = index(from[k])) after[*i] = to[k];
    for (std::size_t i = 0; i < cols_.size(); ++i) cols_[i].name = after[i];
    lines.push_back(
        dstd::fmt<"rename_columns {} -> {}">(joined(from), joined(to)));
    v_ = v_.with_lazy(v_.lazy().rename_columns(std_strs(from), std_strs(to)));
    return {};
}

Status Applier::stage(const duql::PipelineDistinct& d) {
    leave_scan("distinct");
    if (!d.items.empty())
        if (auto done = project(d.items); !done) return done;
    // The rows are compared on the columns they show and on the fields that
    // later stages name, up to one that sets the columns anew. The first row
    // keeps the other hidden columns, which a pivot can have as keys.
    const auto sets_columns = [](const duql::PipelineStage& stage) {
        const auto* distinct = std::get_if<duql::PipelineDistinct>(&stage);
        return std::holds_alternative<duql::PipelineSelect>(stage) ||
               std::holds_alternative<duql::PipelineGroup>(stage) ||
               std::holds_alternative<duql::PipelinePivot>(stage) ||
               std::holds_alternative<duql::PipelineCallTree>(stage) ||
               (distinct && !distinct->items.empty());
    };
    const auto last = std::find_if(later_.begin(), later_.end(), sets_columns);
    const Reads read = referenced_fields(
        dstd::Span<const duql::PipelineStage>(
            later_.begin(), last == later_.end() ? last : last + 1),
        [&](const duql::PipelineStage& stage) {
            const auto* l = std::get_if<duql::PipelineLookup>(&stage);
            return l ? lookup_columns(ctx_, *l, schema_.args_fallback)
                     : union_columns(std::get<duql::PipelineUnion>(stage));
        },
        false, visible_names());
    const auto is_read = [paths = [&] {
        dstd::Vector<dstd::String> out;
        for (const dstd::String& f : read.fields)
            out.push_back(dotted(f) + ".");
        return out;
    }()](dstd::StringView column) {
        const dstd::String path = dotted(detail::window_inner(column)) + ".";
        return std::any_of(paths.begin(), paths.end(), [&](const auto& p) {
            return path.starts_with(p) || p.starts_with(path);
        });
    };
    if (auto done = drop_hidden([is_read](dstd::StringView n) {
            return !detail::member_object(n).empty() && !is_read(n);
        });
        !done)
        return done;
    dstd::Vector<dstd::String> skip = names();
    std::erase_if(skip, [&](dstd::StringView n) {
        return !detail::is_own_token(n) || is_read(n);
    });
    v_ = v_.with_lazy(skip.empty() ? v_.unique()
                                   : dataframe::detail::unique_except(
                                         v_.lazy(), std::move(skip)));
    lines.push_back("unique");
    return {};
}

dstd::Result<Applier::SortColumns> Applier::sort_columns(
    dstd::Span<const duql::PipelineSortKey> keys) {
    SortColumns out;
    for (std::size_t k = 0; k < keys.size(); ++k) {
        const auto& key = keys[k];
        dstd::String name = dstd::String(key.key.name);
        if (!index(name)) {
            name = dstd::fmt<"__duql_sort_{}">(k);
            auto compiled = compile(key.key.term, dstd::String(key.key.text));
            if (!compiled) return compiled.error();
            if (auto done =
                    with_column(name, *compiled, dstd::String(key.key.text));
                !done)
                return done.error();
        }
        if (key.nulls_first) {
            dstd::String flag = dstd::fmt<"__duql_nulls_{}">(k);
            if (auto done =
                    with_column(flag, dataframe::expr_is_null(col(name)),
                                dstd::fmt<"{} is null">(key.key.text));
                !done)
                return done.error();
            out.by.push_back(std::move(flag));
            out.desc.push_back(true);
        }
        out.by.push_back(name);
        out.desc.push_back(key.descending);
        out.keys.push_back(name);
    }
    return out;
}

Status Applier::sort(dstd::Span<const duql::PipelineSortKey> keys) {
    const dstd::Vector<dstd::String> before = names();
    auto sorted = sort_columns(keys);
    if (!sorted) return sorted.error();
    SortColumns c = std::move(*sorted);
    lines.push_back(dstd::fmt<"sort_by_multi {}">(joined(c.by)));
    v_ = v_.sort_by_multi(std_strs(c.by), std::move(c.desc));
    if (names() != before) return keep(before);
    return {};
}

Status Applier::stage(const duql::PipelineSort& s) {
    leave_scan("sort");
    return sort(s.keys);
}

Status Applier::stage(const duql::PipelineTake& t) {
    leave_scan("take");
    v_ = v_.head(t.count);
    lines.push_back(dstd::fmt<"head {}">(t.count));
    return {};
}

Status Applier::stage(const duql::PipelineSkip& s) {
    leave_scan("skip");
    v_ = v_.slice(s.count, std::numeric_limits<std::int64_t>::max());
    lines.push_back(dstd::fmt<"slice {}">(s.count));
    return {};
}

Status Applier::stage(const duql::PipelineTakeBy& t) {
    leave_scan("take");
    const dstd::Vector<dstd::String> before = names();
    if (!t.order.empty())
        if (auto done = sort(t.order); !done) return done;
    dstd::Vector<dstd::String> keys;
    for (std::size_t k = 0; k < t.keys.size(); ++k) {
        auto column = source(t.keys[k], dstd::fmt<"__duql_by_{}">(k));
        if (!column) return column.error();
        keys.push_back(std::move(*column));
    }
    lines.push_back(dstd::fmt<"head_by {} {}">(joined(keys), t.count));
    v_ = v_.with_lazy(v_.lazy().head_by(std_strs(keys), t.count));
    if (names() != before) return keep(before);
    return {};
}

}  // namespace dftracer::utils::trace::views::duql_detail
