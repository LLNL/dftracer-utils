# SPDX-License-Identifier: MIT
"""``dftracer_plugin`` console-script: scaffold and build native plugins."""

from __future__ import annotations

import argparse
import importlib
import subprocess
import sys
from pathlib import Path

from . import _build, jit
from ._public import set_home as _set_home
from .jit._package import build as _build_class

__all__ = [
    "main",
]


def _ident(name: str) -> str:
    s = "".join(c if c.isalnum() else "_" for c in name)
    if not s or s[0].isdigit():
        s = "P" + s
    return s


def _c_template(name: str) -> str:
    return f"""#include <dftracer/utils/plugins/abi.h>

#include <stdint.h>
#include <stdlib.h>

static dftu_status make_slice(dftu_ctx* ctx, void* self, void** out) {{
    (void)self;
    *out = calloc(1, 1);
    if (!*out) return dftu_fail(ctx, DFTU_E_NO_MEMORY, "out of memory");
    return DFTU_OK;
}}

static dftu_status on_batch(dftu_ctx* ctx, void* slice, const dftu_dataframe* df,
                            const dftu_plugin_host* host) {{
    const dftu_svc_agg* agg =
        (const dftu_svc_agg*)host->get_service(host->h, DFTU_SVC_AGG);
    static const char* keys[1] = {{"pid"}};
    static const dftu_agg_col specs[1] = {{
        {{DFTU_AGG_COUNT, NULL, "value", 0.0, NULL}}}};
    dftu_agg* a = NULL;
    dftu_status status;
    (void)slice;
    if (!agg || !agg->agg_new || !agg->agg_accumulate)
        return dftu_fail(ctx, DFTU_E_UNSUPPORTED, "the host has no aggregation service");
    status = agg->agg_new(ctx, host->h, "{name}", keys, 1, specs, 1, &a);
    if (status < 0) return status;
    return agg->agg_accumulate(ctx, host->h, a, df);
}}

static dftu_status merge(dftu_ctx* ctx, void* into, void* other) {{
    (void)ctx;
    (void)into;
    (void)other;
    return DFTU_OK;
}}

static dftu_status on_finalize(dftu_ctx* ctx, void* slice,
                               const dftu_plugin_host* host, dftu_task** pending) {{
    (void)ctx;
    (void)slice;
    (void)host;
    *pending = NULL;
    return DFTU_OK;
}}

static void destroy_slice(void* slice) {{ free(slice); }}

static void destroy(void* self) {{ (void)self; }}

static dftu_plugin g_plugin;

DFTU_PLUGIN_INFO("{name}", "1.0")

DFTU_PLUGIN_EXPORT dftu_status dftracer_plugin(dftu_ctx* ctx, dftu_plugin_host* h,
                                               const dftu_value* config,
                                               dftu_plugin** out) {{
    (void)ctx;
    (void)h;
    (void)config;
    g_plugin.struct_size = sizeof(dftu_plugin);
    g_plugin.self = NULL;
    g_plugin.plan_duql = NULL;
    g_plugin.make_slice = make_slice;
    g_plugin.on_batch = on_batch;
    g_plugin.merge = merge;
    g_plugin.on_finalize = on_finalize;
    g_plugin.destroy_slice = destroy_slice;
    g_plugin.destroy = destroy;
    *out = &g_plugin;
    return DFTU_OK;
}}
"""


def _cpp_template(name: str) -> str:
    cls = _ident(name)
    return f"""#include <dftracer/utils/plugins/plugin.h>

#include <cstdint>

using namespace dftracer::utils;
using namespace dftracer::utils::plugins;

struct {cls} {{
    explicit {cls}(const Config&) {{}}

    dstd::Result<void> step(dataframe::FrameView df, Host host) {{
        DFTRACER_UTILS_TRY(Agg a,
                           host.agg("{name}", {{"pid"}}, {{agg::count("value")}}));
        return a.accumulate(df);
    }}

    void merge({cls}&) {{}}
    void finalize(Host) {{}}
}};

DFTU_PLUGIN("{name}", "1.0",
            [](PluginBuilder& p, const Config& config) -> dstd::Result<void> {{
                (void)config;
                p.fold<{cls}>();
                return {{}};
            }})
"""


def _cmd_new(args: argparse.Namespace) -> int:
    ext = "cpp" if args.cpp else "c"
    out_dir = Path(args.output) if args.output else Path.cwd()
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"{args.name}.{ext}"
    source = _cpp_template(args.name) if args.cpp else _c_template(args.name)
    path.write_text(source, encoding="utf-8")
    print(str(path))
    return 0


def _is_plugin_spec(arg: str) -> bool:
    """True for ``module:Class``, never for an existing source path."""
    return ":" in arg and not Path(arg).is_file()


def _resolve_plugin_spec(spec: str) -> type:
    module_name, _, attr = spec.partition(":")
    if not module_name or not attr:
        raise ValueError(f"dftracer_plugin: invalid plugin spec '{spec}', expected module:Class")
    try:
        module = importlib.import_module(module_name)
    except ImportError as exc:
        raise ValueError(f"dftracer_plugin: cannot import module '{module_name}': {exc}") from exc
    cls = getattr(module, attr, None)
    if cls is None:
        raise ValueError(f"dftracer_plugin: module '{module_name}' has no attribute '{attr}'")
    if not jit.is_jit_plugin(cls):
        raise ValueError(f"dftracer_plugin: '{spec}' is not a @jit.plugin class")
    return cls


def _mangle(name: str) -> str:
    return "".join(c if c.isalnum() else "_" for c in name).upper()


def _render_header(cls: type) -> str:
    """A C header of ``#define`` name constants for every name ``cls``
    provides, guarded under the mangled class identity."""
    provided = jit.provided_names(cls)
    stem = next(iter(provided.values()))
    attr = next(iter(provided.keys()))
    stem = stem[: -(len(attr) + 1)]
    guard = _mangle(stem) + "_H"
    macros: dict[str, str] = {}
    lines = []
    for _attr, qid in sorted(provided.items(), key=lambda kv: kv[1]):
        macro = _mangle(qid)
        if macro in macros and macros[macro] != qid:
            raise ValueError(
                f"dftracer_plugin: '{macros[macro]}' and '{qid}' both mangle to "
                f"'{macro}'; rename one of them"
            )
        macros[macro] = qid
        lines.append(f'#define {macro} "{qid}"')
    body = "\n".join(lines)
    return (
        "/* generated by dftracer_plugin build - do not edit */\n"
        f"#ifndef {guard}\n"
        f"#define {guard}\n"
        f"{body}\n"
        "#endif\n"
    )


def _cmd_build_source(args: argparse.Namespace, src_arg: str) -> int:
    src = Path(src_arg)
    if not src.is_file():
        print(f"dftracer_plugin: no such file: {src}", file=sys.stderr)
        return 1
    out = args.output or str(src.with_suffix(".so"))
    try:
        so = _build.compile_file(src, out=out)
    except _build.BuildError as exc:
        print(str(exc), file=sys.stderr)
        return 1
    print(so)
    return 0


def _cmd_build_spec(args: argparse.Namespace, spec: str) -> int:
    try:
        cls = _resolve_plugin_spec(spec)
    except ValueError as exc:
        print(str(exc), file=sys.stderr)
        return 1
    out = args.output or f"{cls.__name__.lower()}.so"
    try:
        so = _build_class(cls, out=out)
    except jit.JitError as exc:
        print(f"dftracer_plugin: {exc}", file=sys.stderr)
        return 1
    print(so)
    if args.no_header:
        return 0
    header_path = args.header or str(Path(so).with_suffix(".h"))
    try:
        header_text = _render_header(cls)
    except ValueError as exc:
        print(str(exc), file=sys.stderr)
        return 1
    Path(header_path).parent.mkdir(parents=True, exist_ok=True)
    Path(header_path).write_text(header_text, encoding="utf-8")
    print(header_path)
    return 0


def _cmd_build(args: argparse.Namespace) -> int:
    if _is_plugin_spec(args.src):
        return _cmd_build_spec(args, args.src)
    return _cmd_build_source(args, args.src)


def _cmd_ops(args: argparse.Namespace) -> int:
    """List the host ops a plugin may call by name, with their signatures.

    A C plugin author reaching dftu.svc.ops otherwise has to read
    exported_series_ops.def to learn what is callable and with what.
    """
    from .jit import ops as _ops

    names = sorted(_ops.list())
    if args.prefix:
        names = [n for n in names if n.startswith(args.prefix)]
    if not names:
        print(f"dftracer_plugin: no ops match '{args.prefix}'", file=sys.stderr)
        return 1
    for n in names:
        info = _ops.info(n)
        print(f"{n}  {info['signature']}  [{info['kind']}, arity {info['arity']}]")
    return 0


def _cmd_cflags(args: argparse.Namespace) -> int:
    print(" ".join(_build.cflags()))
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="dftracer_plugin", description="Scaffold and build native DFTracer plugins."
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_new = sub.add_parser("new", help="scaffold a template plugin source")
    p_new.add_argument("name", help="plugin (and result) name")
    p_new.add_argument("--cpp", action="store_true", help="C++ template against plugin.h")
    p_new.add_argument("-o", "--output", metavar="DIR", help="output directory (default: cwd)")
    p_new.set_defaults(func=_cmd_new)

    p_build = sub.add_parser("build", help="compile a plugin source to a loadable .so")
    p_build.add_argument(
        "src", help="plugin source file (.c or .cpp), or a Python plugin spec module:Class"
    )
    p_build.add_argument("-o", "--output", metavar="OUT", help="output .so path")
    p_build.add_argument(
        "--header",
        metavar="PATH",
        help="header path for a module:Class build (default: OUT with .h)",
    )
    p_build.add_argument(
        "--no-header",
        action="store_true",
        help="skip the generated header for a module:Class build",
    )
    p_build.set_defaults(func=_cmd_build)

    p_ops = sub.add_parser("ops", help="list host ops callable by name")
    p_ops.add_argument(
        "prefix", nargs="?", default="", help="only ops starting with this, e.g. dftu.frame."
    )
    p_ops.set_defaults(func=_cmd_ops)

    p_cflags = sub.add_parser("cflags", help="print the plugin compile flags")
    p_cflags.set_defaults(func=_cmd_cflags)

    sub.add_parser("check", help="load a built plugin, run its golden tests and report leaks")

    argv = sys.argv[1:] if argv is None else argv
    if argv[:1] == ["check"]:
        # The C++ tool owns the check and parses its own options.
        try:
            checker = _build.tool("dftracer_plugin")
        except _build.BuildError as exc:
            print(str(exc), file=sys.stderr)
            return 1
        return subprocess.run([checker, *argv]).returncode
    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    sys.exit(main())

_set_home(__name__, globals(), __all__)
