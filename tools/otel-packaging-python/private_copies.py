# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Gives the payload's SDK private copies of its general libraries; build.sh runs it.

Usage: python3 private_copies.py <payload dir>

Python has one module per name in a process, so a library the payload ships and the application also ships cannot be
loaded twice under the same name: either the application runs on our copy, or our SDK runs on the application's. This
script gives our SDK copies under another name, so that each side runs on its own versions:

<payload>/_adot_private/
    A copy of every general library (any distribution that is not OpenTelemetry's or the ADOT distro's, except those in
    SHARED_WITH_APPLICATION), imported as _adot_private.<name>. The imports of every Python file at the payload root
    (the OpenTelemetry group, the ADOT distro, the bootstrap) and of the copies themselves are rewritten to these
    names, except where an instrumentation imports the library it instruments, which must stay the application's.
    The copies have no .dist-info, so importlib.metadata and the instrumentations' version checks see only the
    application's distributions.
<payload>/deps/
    The original distributions, unmodified, with their .dist-info. The bootstrap puts this directory at the end of
    sys.path, behind the application's packages: an application that ships a library keeps its own, and one that
    imports a library it never installed gets ours instead of ModuleNotFoundError (as it did before private copies).
    The distributions in SHARED_WITH_APPLICATION are only here: our SDK uses the application's copy if it has one.

The rewrite only sees import statements. HAND_FIXES covers the code that names these libraries in strings (module
loaders, package data); a fix that no longer applies exactly fails the build, so that a dependency update cannot change
behavior silently. Checks at the end fail the build on any import, or string module reference, still naming a general
library outside the allowed places.

Compiled modules name their package in C. Those with a pure-Python version next to them are dropped from the copies
(DROPPED_COMPILED); protobuf's upb backend has none that is fast enough, so it is rebuilt from protobuf's source
distribution under the private name (needs a C compiler, and PyPI unless ADOT_PROTOBUF_SDIST names the sdist). Any other
compiled module fails the build.
"""

import ast
import compileall
import fnmatch
import os
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import zipfile

NAMESPACE = "_adot_private"

# Distributions our SDK shares with the application instead of having its own copy; the application's version wins.
# psutil: only the system metrics instrumentation uses it, which checks the version it supports and turns itself off
# otherwise, and the library's compiled module has no pure-Python version.
SHARED_WITH_APPLICATION = {"psutil"}

# Compiled modules dropped from the private copies; the pure-Python module next to each is used instead, as it already
# is on every Python the payload's binaries were not built for. Paths relative to the private copy, as fnmatch patterns.
DROPPED_COMPILED = [
    "wrapt/_wrappers.*",
    "charset_normalizer/md.*",
    "charset_normalizer/cd.*",
    "*__mypyc.*",  # charset_normalizer's mypyc runtime, where a build has one
    "yaml/_yaml.*",
]
# Rebuilt under the private name instead of dropped.
UPB_MODULE = "google/_upb/_message"

# (path relative to the payload, text, replacement, expected count). Applied after the import rewrite, so the texts are
# what the rewrite produced. A path whose directory is absent from the payload is skipped (the library is not in this
# build); a missing file or any other mismatch fails the build.
HAND_FIXES = [
    # importlib.metadata cannot see the private copy, so Dynamic Instrumentation would turn itself off.
    (
        "amazon/opentelemetry/distro/_utils.py",
        'IS_BYTECODE_INSTALLED: bool = is_installed("bytecode")',
        "IS_BYTECODE_INSTALLED: bool = "
        f'__import__("importlib.util").util.find_spec("{NAMESPACE}.bytecode") is not None',
        1,
    ),
    # Our urllib3 is the private copy now, which the rewrite already points this rebind at; the application's copy,
    # which botocore uses, captured ssl.SSLContext the same way if it was imported before pip_system_certs ran.
    (
        "amazon/opentelemetry/distro/patches/_pip_system_certs_patches.py",
        "            # urllib3 not installed; nothing to rebind.\n            pass\n",
        "            # urllib3 not installed; nothing to rebind.\n            pass\n"
        "        # The application's urllib3, if it has imported one: ours above is a private copy.\n"
        '        application_ssl = sys.modules.get("urllib3.util.ssl_")\n'
        "        if application_ssl is not None and application_ssl.SSLContext is not ssl.SSLContext:\n"
        "            application_ssl.SSLContext = ssl.SSLContext\n",
        1,
    ),
    (
        "amazon/opentelemetry/distro/patches/_pip_system_certs_patches.py",
        "from threading import Lock\n",
        "import sys\nfrom threading import Lock\n",
        1,
    ),
    # requests aliases its dependencies under requests.packages by module name.
    (
        f"{NAMESPACE}/requests/packages.py",
        "locals()[package] = __import__(package)",
        f'locals()[package] = __import__("{NAMESPACE}." + package, fromlist=["_"])',
        1,
    ),
    (
        f"{NAMESPACE}/requests/packages.py",
        'if mod == package or mod.startswith(f"{package}."):',
        f'if mod == f"{NAMESPACE}.{{package}}" or mod.startswith(f"{NAMESPACE}.{{package}}."):',
        1,
    ),
    (
        f"{NAMESPACE}/requests/packages.py",
        'sys.modules[f"requests.packages.{mod}"]',
        f"sys.modules[f\"{NAMESPACE}.requests.packages.{{mod.removeprefix('{NAMESPACE}.')}}\"]",
        3,
    ),
    # chardet is not in the payload; the application's would otherwise be picked up by name.
    (
        f"{NAMESPACE}/requests/compat.py",
        'for lib in ("chardet", "charset_normalizer"):',
        f'for lib in ("{NAMESPACE}.charset_normalizer",):',
        1,
    ),
    # certifi finds cacert.pem as package data of "certifi": the application's bundle, without this.
    (f"{NAMESPACE}/certifi/core.py", 'files("certifi")', f'files("{NAMESPACE}.certifi")', 2),
    (f"{NAMESPACE}/certifi/core.py", 'get_path("certifi",', f'get_path("{NAMESPACE}.certifi",', 1),
    (f"{NAMESPACE}/certifi/core.py", 'read_text("certifi",', f'read_text("{NAMESPACE}.certifi",', 1),
    (f"{NAMESPACE}/dateutil/_tzdata_impl.py", '"tzdata.zoneinfo"', f'"{NAMESPACE}.tzdata.zoneinfo"', 1),
    (f"{NAMESPACE}/dateutil/_tzdata_impl.py", '_open_text("tzdata",', f'_open_text("{NAMESPACE}.tzdata",', 1),
    # protobuf picks its backend by module name; unfixed, the private copy probes the application's.
    (
        f"{NAMESPACE}/google/protobuf/internal/api_implementation.py",
        "_CanImport('google._upb._message')",
        f"_CanImport('{NAMESPACE}.google._upb._message')",
        1,
    ),
    (
        f"{NAMESPACE}/google/protobuf/internal/api_implementation.py",
        "_CanImport('google.protobuf.pyext._message')",
        f"_CanImport('{NAMESPACE}.google.protobuf.pyext._message')",
        1,
    ),
    # The application's PROTOCOL_BUFFERS_PYTHON_IMPLEMENTATION is for the application's protobuf.
    (
        f"{NAMESPACE}/google/protobuf/internal/api_implementation.py",
        "os.getenv('PROTOCOL_BUFFERS_PYTHON_IMPLEMENTATION',",
        "os.getenv('_ADOT_PRIVATE_PROTOBUF_PYTHON_IMPLEMENTATION',",
        1,
    ),
]

# String module references the final check found and that are right as they are: (path, module).
REVIEWED_STRING_REFERENCES = {
    # The application's urllib3, deliberately (HAND_FIXES).
    ("amazon/opentelemetry/distro/patches/_pip_system_certs_patches.py", "urllib3.util.ssl_"),
}

# Calls that load a module or package data by a name given as a string.
_STRING_LOADER = re.compile(
    r"""\b(?:import_module|__import__|find_spec|_CanImport|is_installed|files|read_text|open_text|get_path|"""
    r"""sys\.modules\.get|sys\.modules\[)\(?\s*f?["']([A-Za-z_][A-Za-z0-9_.]*)"""
)

# The 4 module-path #defines in protobuf's python/protobuf.h, rebuilt under the private name.
# PYUPB_DESCRIPTOR_PROTO_PACKAGE ("google.protobuf" as a proto package, as in google.protobuf.FileDescriptorProto) is
# not a Python module and stays.
_UPB_DEFINES = [
    ("PYUPB_PROTOBUF_PUBLIC_PACKAGE", "google.protobuf"),
    ("PYUPB_PROTOBUF_INTERNAL_PACKAGE", "google.protobuf.internal"),
    ("PYUPB_MODULE_NAME", "google._upb._message"),
    ("PYUPB_DESCRIPTOR_MODULE", "google.protobuf.descriptor_pb2"),
]
# How protobuf's setup.py declares the extension, and what it gets: the private name and the stable ABI (3.10+), so
# that one module serves every supported Python like the official wheels.
_UPB_SETUP = [
    ("            'google._upb._message',\n", f"            '{NAMESPACE}.google._upb._message',\n"),
    (
        "            extra_link_args=extra_link_args,\n",
        "            extra_link_args=extra_link_args,\n"
        "            py_limited_api=True,\n"
        "            define_macros=[('Py_LIMITED_API', '0x030A0000')],\n",
    ),
]


# Code protobuf guards by the Python version of the headers it is compiled against, using API outside the stable ABI
# of the oldest supported Python: compiled with newer headers, the stable-ABI build would not compile. Guarded by
# Py_LIMITED_API too, the build takes the branches the official stable-ABI wheels, compiled against old headers, take.
_UPB_STABLE_ABI_GUARDS = {
    "descriptor_pool.c": [
        (
            "#if PY_VERSION_HEX >= 0x030C0000\n  PyObject_ClearWeakRefs",
            "#if PY_VERSION_HEX >= 0x030C0000 && !defined(Py_LIMITED_API)\n  PyObject_ClearWeakRefs",
        ),
        (
            "#if PY_VERSION_HEX >= 0x030C0000\n"
            "    Py_TPFLAGS_DEFAULT | Py_TPFLAGS_HAVE_GC | Py_TPFLAGS_MANAGED_WEAKREF,",
            "#if PY_VERSION_HEX >= 0x030C0000 && !defined(Py_LIMITED_API)\n"
            "    Py_TPFLAGS_DEFAULT | Py_TPFLAGS_HAVE_GC | Py_TPFLAGS_MANAGED_WEAKREF,",
        ),
    ],
    "protobuf.c": [
        (
            "#if PY_VERSION_HEX >= 0x030D0000  // >= 3.13\n",
            "#if PY_VERSION_HEX >= 0x030D0000 && !defined(Py_LIMITED_API)  // >= 3.13\n",
        ),
    ],
}


def fail(message):
    sys.exit(f"private_copies.py: {message}")


def read(path):
    with open(path, encoding="utf-8") as source:
        return source.read()


def write(path, text):
    with open(path, "w", encoding="utf-8") as target:
        target.write(text)


def normalized(name):
    return re.sub(r"[-_.]+", "-", name).lower()


def _group(name):
    if name.startswith("opentelemetry-") or name == "aws-opentelemetry-distro":
        return "otel"
    return "shared" if name in SHARED_WITH_APPLICATION else "private"


def read_distributions(payload):
    """[(normalized name, version, dist-info entry, [RECORD paths inside the payload])]"""
    result = []
    for entry in sorted(os.listdir(payload)):
        if not entry.endswith(".dist-info"):
            continue
        fields = {}
        for line in read(os.path.join(payload, entry, "METADATA")).splitlines():
            if not line.strip():
                break
            key, _, value = line.partition(": ")
            fields.setdefault(key, value.strip())
        if not fields.get("Name"):
            fail(f"{entry}: no Name in METADATA")
        record = os.path.join(payload, entry, "RECORD")
        if not os.path.isfile(record):
            fail(f"{entry}: no RECORD, so its files cannot be separated")
        paths = []
        for line in read(record).splitlines():
            path = line.rsplit(",", 2)[0].strip()
            # Scripts are recorded outside the payload (../../bin/...); they stay where pip put them.
            if path and not path.startswith("..") and not os.path.isabs(path) and not path.startswith(entry + "/"):
                paths.append(path)
        result.append((normalized(fields["Name"]), fields.get("Version"), entry, paths))
    return result


def module_roots(payload, paths):
    """Dotted names of the top-most regular packages and modules these files belong to, and the namespace packages
    above them. ``google/protobuf/any_pb2.py`` gives the root google.protobuf (a regular package) under the namespace
    google; ``google/api/http_pb2.py`` gives the root google.api.http_pb2 (google/api has no __init__.py)."""
    roots, namespaces = set(), set()
    for path in paths:
        parts = path.split("/")
        compiled = ".so" in parts[-1] or parts[-1].endswith(".pyd")
        if parts[0] == "__pycache__" or not (parts[-1].endswith(".py") or compiled):
            continue
        for depth in range(1, len(parts)):
            if os.path.isfile(os.path.join(payload, *parts[:depth], "__init__.py")):
                roots.add(".".join(parts[:depth]))
                break
            namespaces.add(".".join(parts[:depth]))
        else:
            roots.add(".".join(parts[:-1] + [parts[-1].split(".", 1)[0]]))
    return roots, namespaces


def _under(name, roots):
    return any(name == root or name.startswith(root + ".") for root in roots)


class Libraries:
    """The module names the private copies provide, and where an instrumentation must keep the public ones."""

    def __init__(self, roots, namespaces, keep_public):
        self.roots, self.namespaces, self.keep_public = roots, namespaces, keep_public

    def kept(self, path):
        """Modules that stay public in ``path``: those the instrumentation it belongs to instruments."""
        for directory, modules in self.keep_public.items():
            if path.startswith(directory + os.sep):
                return modules
        return set()

    def private(self, name, kept=()):
        return _under(name, self.roots) and not _under(name, kept)


def instrumented(payload, roots_by_distribution):
    """{instrumentation directory: root module names of the libraries it instruments}, from the requirements in each
    instrumentation's package.py (_instruments, _instruments_any)."""
    result = {}
    root = os.path.join(payload, "opentelemetry", "instrumentation")
    if not os.path.isdir(root):
        return result
    for entry in os.listdir(root):
        package = os.path.join(root, entry, "package.py")
        if not os.path.isfile(package):
            continue
        names = set()
        for node in ast.walk(ast.parse(read(package))):
            if isinstance(node, ast.Constant) and isinstance(node.value, str):
                match = re.match(r"\s*([A-Za-z0-9][A-Za-z0-9_.\-]*)", node.value)
                if match:
                    names.add(normalized(match.group(1)))
        modules = set()
        for name in names & set(roots_by_distribution):
            modules |= roots_by_distribution[name]
        if modules:
            result[os.path.join(root, entry)] = modules
    return result


def _offset(lines, line_number, byte_column):
    """Character offset in the joined source of an ast (line, UTF-8 byte column) position."""
    line = lines[line_number - 1]
    return sum(len(text) for text in lines[: line_number - 1]) + len(line.encode("utf-8")[:byte_column].decode("utf-8"))


def _aliases(names):
    return ", ".join(a.name + (f" as {a.asname}" if a.asname else "") for a in names)


def _rewritten(node, libraries, kept):
    """The replacement for an import statement, or None if it imports nothing the private copies provide."""
    if isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
        if libraries.private(node.module, kept):
            return f"from {NAMESPACE}.{node.module} import {_aliases(node.names)}"
        moved = [a for a in node.names if libraries.private(f"{node.module}.{a.name}", kept)]
        if node.module not in libraries.namespaces or not moved:
            return None
        # from google.api import http_pb2: the namespace is shared, the module is ours.
        parts = [f"from {NAMESPACE}.{node.module} import {_aliases(moved)}"]
        rest = [a for a in node.names if a not in moved]
        if rest:
            parts.append(f"from {node.module} import {_aliases(rest)}")
        return "; ".join(parts)
    if not isinstance(node, ast.Import) or not any(libraries.private(a.name, kept) for a in node.names):
        return None
    parts = []
    for alias in node.names:
        if not libraries.private(alias.name, kept):
            parts.append(f"import {_aliases([alias])}")
        elif alias.asname:
            parts.append(f"import {NAMESPACE}.{alias.name} as {alias.asname}")
        elif "." not in alias.name:
            parts.append(f"from {NAMESPACE} import {alias.name}")
        else:
            # import a.b loads a.b and binds a.
            parts.append(f"import {NAMESPACE}.{alias.name}")
            parts.append(f"from {NAMESPACE} import {alias.name.split('.')[0]}")
    return "; ".join(parts)


def rewrite_imports(source, libraries, kept):
    """Absolute imports of modules the private copies provide, rewritten to NAMESPACE; returns (source, count)."""
    lines = source.splitlines(keepends=True)
    edits = []
    for node in ast.walk(ast.parse(source)):
        replacement = _rewritten(node, libraries, kept)
        if replacement is not None:
            edits.append((node, replacement))
    for node, replacement in sorted(edits, key=lambda edit: (edit[0].lineno, edit[0].col_offset), reverse=True):
        start = _offset(lines, node.lineno, node.col_offset)
        end = _offset(lines, node.end_lineno, node.end_col_offset)
        source = source[:start] + replacement + source[end:]
    return source, len(edits)


def remaining_references(source, libraries, kept):
    """(line, module) of each import and string module reference (_STRING_LOADER) still naming a module the private
    copies provide."""
    found = []
    for node in ast.walk(ast.parse(source)):
        names = []
        if isinstance(node, ast.Import):
            names = [a.name for a in node.names]
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            names = [node.module] + [f"{node.module}.{a.name}" for a in node.names]
        found.extend((node.lineno, name) for name in names if libraries.private(name, kept))
    for match in _STRING_LOADER.finditer(source):
        if libraries.private(match.group(1)):
            found.append((source.count("\n", 0, match.start()) + 1, match.group(1)))
    return found


def python_files(payload):
    """Every Python file the rewrite covers: the payload root except deps/, bin/ and the per-minor directories."""
    for directory, subdirectories, files in os.walk(payload):
        if directory == payload:
            subdirectories[:] = [d for d in subdirectories if d not in ("deps", "bin") and not re.match(r"cp3\d+$", d)]
        subdirectories[:] = [d for d in subdirectories if d != "__pycache__"]
        for name in files:
            if name.endswith(".py"):
                yield os.path.join(directory, name)


def apply_hand_fixes(payload):
    for relative, old, new, expected in HAND_FIXES:
        path = os.path.join(payload, relative)
        if not os.path.isdir(os.path.dirname(path)):
            continue
        if not os.path.isfile(path):
            fail(f"hand fix for {relative}: the file is missing")
        text = read(path)
        if text.count(old) != expected:
            fail(f"hand fix for {relative} no longer applies: expected {expected} of {old!r}, found {text.count(old)}")
        write(path, text.replace(old, new))


def handle_compiled(private_root):
    """Drops DROPPED_COMPILED; returns whether protobuf's upb module was there (and removed, to be rebuilt)."""
    upb = False
    for directory, _, files in os.walk(private_root):
        for name in files:
            if not (".so" in name or name.endswith(".pyd")):
                continue
            relative = os.path.relpath(os.path.join(directory, name), private_root).replace(os.sep, "/")
            if relative.startswith(UPB_MODULE + "."):
                upb = True
            elif not any(fnmatch.fnmatch(relative, pattern) for pattern in DROPPED_COMPILED):
                fail(
                    f"{NAMESPACE}/{relative} is a compiled module, which names its package in C and cannot be copied "
                    "under another name; drop it (DROPPED_COMPILED) if a pure-Python version is next to it, or share "
                    "the library with the application (SHARED_WITH_APPLICATION)"
                )
            os.remove(os.path.join(directory, name))
    return upb


def _patch_exactly(path, replacements, what):
    text = read(path)
    for old, new in replacements:
        if text.count(old) != 1:
            fail(f"{what}: {os.path.basename(path)} no longer contains {old!r}")
        text = text.replace(old, new)
    write(path, text)


def build_upb(private_root, version, work):
    """Builds protobuf's upb backend from the sdist of the payload's protobuf version as NAMESPACE.google._upb._message
    and installs it into the private copy."""
    sdist = os.environ.get("ADOT_PROTOBUF_SDIST")
    if not sdist:
        download = os.path.join(work, "download")
        subprocess.run([sys.executable, "-m", "pip", "download", "--quiet", "--no-deps", "--no-binary", ":all:",
                        "--dest", download, f"protobuf=={version}"], check=True)  # fmt: skip
        sdist = os.path.join(download, os.listdir(download)[0])
    with tarfile.open(sdist) as archive:
        if hasattr(tarfile, "data_filter"):
            archive.extractall(work, filter="data")
        else:  # Python 3.10 and 3.11 before their tarfile filter backports
            archive.extractall(work)  # nosec B202: protobuf's own sdist, from PyPI or ADOT_PROTOBUF_SDIST
    source = os.path.join(work, f"protobuf-{version}")
    if not os.path.isdir(source):
        fail(f"{sdist}: expected protobuf-{version}/ in the source distribution")
    _patch_exactly(
        os.path.join(source, "python", "protobuf.h"),
        [(f'#define {macro} "{module}"', f'#define {macro} "{NAMESPACE}.{module}"') for macro, module in _UPB_DEFINES],
        f"protobuf {version}",
    )
    for name, replacements in _UPB_STABLE_ABI_GUARDS.items():
        _patch_exactly(os.path.join(source, "python", name), replacements, f"protobuf {version}")
    _patch_exactly(os.path.join(source, "setup.py"), _UPB_SETUP, f"protobuf {version}")

    wheels = os.path.join(work, "wheels")
    subprocess.run([sys.executable, "-m", "pip", "wheel", "--quiet", "--no-deps", "--wheel-dir", wheels, source],
                   check=True)  # fmt: skip
    (wheel,) = os.listdir(wheels)
    with zipfile.ZipFile(os.path.join(wheels, wheel)) as archive:
        members = [m for m in archive.namelist() if m.startswith(f"{NAMESPACE}/{UPB_MODULE}.")]
        if len(members) != 1:
            fail(f"{wheel}: expected one {UPB_MODULE} module, found {members}")
        target = os.path.join(private_root, *UPB_MODULE.split("/")[:-1], os.path.basename(members[0]))
        with archive.open(members[0]) as source_file, open(target, "wb") as target_file:
            shutil.copyfileobj(source_file, target_file)


def classify(payload, distributions):
    """The general distributions, and the Libraries of the private ones; fails on an entry both groups install."""
    owners = {}
    for name, _, entry, paths in distributions:
        side = "otel" if _group(name) == "otel" else "general"
        for top in {entry} | {p.split("/")[0] for p in paths if not p.startswith("__pycache__/")}:
            owners.setdefault(top, set()).add(side)
    both = sorted(top for top, sides in owners.items() if len(sides) > 1)
    if both:
        fail(f"cannot separate the payload: {', '.join(both)} belong to both OpenTelemetry and general distributions")
    general = [d for d in distributions if _group(d[0]) != "otel"]
    roots, namespaces, roots_by_distribution = set(), set(), {}
    for name, _, _, paths in general:
        if _group(name) == "private":
            found, spaces = module_roots(payload, paths)
            roots_by_distribution[name] = found
            roots |= found
            namespaces |= spaces
    return general, Libraries(roots, namespaces, instrumented(payload, roots_by_distribution))


def separate(payload, general, private_root):
    """Copies the private distributions into private_root and moves every general distribution to deps/."""
    deps = os.path.join(payload, "deps")
    for path in (deps, private_root):
        if os.path.lexists(path):
            fail(f"{path} already exists")
    os.makedirs(deps)
    if any(_group(name) == "private" for name, _, _, _ in general):
        os.makedirs(private_root)
        write(
            os.path.join(private_root, "__init__.py"),
            '"""Private copies of the general libraries of the ADOT SDK (tools/otel-packaging-python)."""\n',
        )
    for name, _, entry, paths in general:
        for top in sorted({p.split("/")[0] for p in paths if not p.startswith("__pycache__/")}):
            source = os.path.join(payload, top)
            if not os.path.lexists(source):
                continue
            if _group(name) == "private" and not top.endswith(".dist-info"):
                if os.path.isdir(source):
                    shutil.copytree(
                        source, os.path.join(private_root, top), ignore=shutil.ignore_patterns("__pycache__")
                    )
                else:
                    shutil.copy2(source, os.path.join(private_root, top))
            shutil.move(source, os.path.join(deps, top))
        shutil.move(os.path.join(payload, entry), os.path.join(deps, entry))
        # Compiled caches of single-file modules (typing_extensions.py) are in the shared __pycache__.
        for path in paths:
            if path.startswith("__pycache__/") and os.path.isfile(os.path.join(payload, path)):
                os.makedirs(os.path.join(deps, "__pycache__"), exist_ok=True)
                shutil.move(os.path.join(payload, path), os.path.join(deps, path))


def rewrite_payload(payload, libraries):
    """Rewrites the imports of every covered file; returns the files it changed."""
    changed = []
    for path in python_files(payload):
        source = read(path)
        try:
            text, count = rewrite_imports(source, libraries, libraries.kept(path))
        except SyntaxError as error:
            fail(f"{os.path.relpath(path, payload)}: cannot parse: {error}")
        if count:
            write(path, text)
            changed.append(path)
    return changed


def check_payload(payload, libraries, upb):
    problems = []
    for path in python_files(payload):
        relative = os.path.relpath(path, payload).replace(os.sep, "/")
        for line, name in remaining_references(read(path), libraries, libraries.kept(path)):
            if (relative, name) not in REVIEWED_STRING_REFERENCES:
                problems.append(f"{relative}:{line}: {name}")
    if problems:
        fail(
            "still naming a general library our SDK has a private copy of (rewrite it, add a HAND_FIXES entry, or "
            "REVIEWED_STRING_REFERENCES if the application's copy is meant):\n  " + "\n  ".join(problems)
        )
    if upb:
        script = f"from {NAMESPACE}.google.protobuf.internal import api_implementation as a; print(a.Type())"
        check = subprocess.run(
            [sys.executable, "-c", script], env={**os.environ, "PYTHONPATH": payload},
            capture_output=True, text=True, check=False,
        )  # fmt: skip
        if check.stdout.strip() != "upb":
            fail(f"the rebuilt protobuf backend does not load: {check.stdout}{check.stderr}")


def main(payload):
    payload = os.path.abspath(payload)
    distributions = read_distributions(payload)
    general, libraries = classify(payload, distributions)
    if not general:
        return
    private_root = os.path.join(payload, NAMESPACE)
    separate(payload, general, private_root)
    if not os.path.isdir(private_root):
        return
    changed = rewrite_payload(payload, libraries)
    apply_hand_fixes(payload)
    upb = handle_compiled(private_root)
    if upb:
        (version,) = [version for name, version, _, _ in general if name == "protobuf"]
        with tempfile.TemporaryDirectory() as work:
            build_upb(private_root, version, work)
    check_payload(payload, libraries, upb)
    # Compiled caches for what the rewrite changed, so that startup does not compile them on every run (pip compiled
    # the originals the same way).
    for path in changed:
        compileall.compile_file(path, quiet=2)
    compileall.compile_dir(private_root, quiet=2)


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit(f"usage: {sys.argv[0]} <payload dir>")
    main(sys.argv[1])
