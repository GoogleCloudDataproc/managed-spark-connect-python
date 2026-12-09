# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

from dataclasses import dataclass, field
import importlib.util
import logging
import os
import sys
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

from traitlets import Bool, default, observe
from traitlets.config import Config, Configurable

logger = logging.getLogger(__name__)

ENV_ENABLE_EXTRAS = "MANAGED_SPARK_CONNECT_ENABLE_EXTRAS"

_ENV_FALSE_VALUES = frozenset(("0", "false", "no", "off"))

# Module that must be installed for explore_dataframe() to be injected.
_COLABSQLVIZ_MODULE = "google.colabsqlviz"

_EXPLORE_DATAFRAME_TRAIT = "enable_explore_dataframe"


@dataclass(frozen=True)
class _ExtensionExtra:
    trait: str
    ext_name: str
    magic_pkg: str
    magics: Tuple[Tuple[str, str], ...]
    magics_only: bool
    parent_ext: Optional[str] = None


# Each extension is only loaded if its module is installed. Pure-magic
# extensions can be skipped once all their magics already exist; extensions
# that also attach shell hooks still need to load. %dpip and %%sparksql are
# loaded via their separate submodules so they can be toggled independently.
_EXTRAS_EXTENSIONS = (
    _ExtensionExtra(
        trait="enable_dpip",
        ext_name="google.cloud.managed_spark_magics.magics",
        magic_pkg="google.cloud.managed_spark_magics.magics",
        magics=(("line", "dpip"),),
        magics_only=True,
        parent_ext="google.cloud.managed_spark_magics",
    ),
    _ExtensionExtra(
        trait="enable_sparksql",
        ext_name="google.cloud.managed_spark_magics.sparksql",
        magic_pkg="google.cloud.managed_spark_magics.sparksql",
        magics=(("line", "sparksql"), ("cell", "sparksql")),
        magics_only=True,
        parent_ext="google.cloud.managed_spark_magics",
    ),
    _ExtensionExtra(
        trait="enable_cellmonitor",
        ext_name="managed_spark_cell_monitoring.spark_connect",
        magic_pkg="managed_spark_cell_monitoring",
        magics=(("line", "cellmonitor"),),
        magics_only=False,
    ),
)
_EXTENSION_BY_NAME = {ext.ext_name: ext for ext in _EXTRAS_EXTENSIONS}
_EXTRA_TRAITS = (_EXPLORE_DATAFRAME_TRAIT,) + tuple(
    ext.trait for ext in _EXTRAS_EXTENSIONS
)


def _is_module_available(name: str) -> bool:
    """Whether `name` is installed, without importing it.

    All of the extras' dependencies are optional (they come from the
    [interactive] extra), so a module that isn't installed means that extra is
    deliberately absent, not broken. Anything other than a clean "not found" is
    reported as available so that the subsequent import surfaces the real error.
    """
    try:
        return importlib.util.find_spec(name) is not None
    except ModuleNotFoundError:
        # A parent package is missing.
        return False
    except Exception:
        return True


def _is_env_extras_enabled() -> bool:
    val = os.getenv(ENV_ENABLE_EXTRAS)
    if val is None or not val.strip():
        # Treat an empty/whitespace-only value the same as an unset variable,
        # so that `MANAGED_SPARK_CONNECT_ENABLE_EXTRAS=` is not silently
        # interpreted as "enabled".
        return True
    return val.strip().lower() not in _ENV_FALSE_VALUES


class ManagedSparkConnect(Configurable):
    """IPython configuration for google.cloud.managed_spark_connect extras."""

    # No static default_value: the dynamic `_default_enable_extras` below
    # always wins.
    enable_extras = Bool(
        help=(
            "Whether to automatically load the installed interactive extras "
            "(explore_dataframe, %dpip, %%sparksql, %cellmonitor). Used as "
            "the default for any per-extra enable_* option left as None."
        ),
    ).tag(config=True)
    enable_explore_dataframe = Bool(
        None,
        allow_none=True,
        help=(
            "Whether to inject explore_dataframe() into the notebook "
            "namespace. None inherits enable_extras."
        ),
    ).tag(config=True)
    enable_dpip = Bool(
        None,
        allow_none=True,
        help=(
            "Whether to auto-load the %dpip magic. None inherits enable_extras."
        ),
    ).tag(config=True)
    enable_sparksql = Bool(
        None,
        allow_none=True,
        help=(
            "Whether to auto-load the %sparksql / %%sparksql magics. None "
            "inherits enable_extras."
        ),
    ).tag(config=True)
    enable_cellmonitor = Bool(
        None,
        allow_none=True,
        help=(
            "Whether to auto-load the %cellmonitor extension. None inherits "
            "enable_extras."
        ),
    ).tag(config=True)

    def __init__(self, shell: Any = None, **kwargs: Any) -> None:
        self._initialized = False
        self._shell = shell
        super().__init__(**kwargs)
        self._initialized = True

    def is_enabled(self, trait_name: str) -> bool:
        """Returns the effective enabled state for a per-extra trait."""
        override = getattr(self, trait_name)
        return self.enable_extras if override is None else override

    @default("enable_extras")
    def _default_enable_extras(self) -> bool:
        return _is_env_extras_enabled()

    @observe("enable_extras", *_EXTRA_TRAITS)
    def _observe_extras(self, change: Dict[str, Any]) -> None:
        # Traitlets applies file-based config inside `super().__init__()`, and
        # the resulting notification fires before the shell has been wired up.
        # Skip it: `_init_extras` reconciles the extras once construction is
        # done.
        if not getattr(self, "_initialized", False):
            return
        shell = self._shell or self.parent
        if shell is not None:
            _sync_extras_for_shell(shell, self)


@dataclass
class _ShellExtrasState:
    shell: Any
    injected_explore_dataframe: Any = None
    loaded_extensions: Set[str] = field(default_factory=set)
    # Per extension we loaded, the (kind, name) magics it added. Magics that
    # already existed under the same name were put back and are not listed.
    added_magics: Dict[str, List[Tuple[str, str]]] = field(default_factory=dict)
    # Last effective enabled state reconciled for each per-extra trait, so
    # batched updates under hold_trait_notifications() don't miss transitions
    # and unchanged extras aren't re-checked.
    applied: Dict[str, bool] = field(default_factory=dict)
    config_instance: Optional[ManagedSparkConnect] = None


# Keyed by id() rather than being a WeakKeyDictionary. A weak key would not
# release anything here: the value reaches the key via
# `config_instance._shell` and traitlets' own `Configurable.parent`, and
# `InteractiveShell.__init__` hands a bound method to `atexit`, so a shell is
# retained for the life of the process regardless. `state.shell` is what makes
# id() keying safe, since CPython reuses addresses; see `_get_shell_state`.
_SHELL_STATES: Dict[int, _ShellExtrasState] = {}


def _get_shell_state(ip: Any) -> _ShellExtrasState:
    shell_id = id(ip)
    state = _SHELL_STATES.get(shell_id)
    if state is None or state.shell is not ip:
        state = _ShellExtrasState(shell=ip)
        _SHELL_STATES[shell_id] = state
    return state


def _is_same_class(obj: Any, cls: type) -> bool:
    """Compares by module+qualname so that reloaded classes still match."""
    obj_cls = type(obj)
    return (
        obj_cls.__module__ == cls.__module__
        and obj_cls.__qualname__ == cls.__qualname__
    )


def _get_or_create_config(ip: Any) -> ManagedSparkConnect:
    state = _get_shell_state(ip)
    ip_config = getattr(ip, "config", None)

    if state.config_instance is None:
        parent = ip if isinstance(ip, Configurable) else None
        config = (
            ip_config
            if (parent is None and isinstance(ip_config, Config))
            else None
        )
        # Precedence is left entirely to traitlets: an explicit
        # `c.ManagedSparkConnect.enable_extras` from the shell's config wins,
        # otherwise `_default_enable_extras` consults the environment.
        cfg = ManagedSparkConnect(shell=ip, parent=parent, config=config)
        state.config_instance = cfg
    else:
        cfg = state.config_instance
        cfg._shell = ip

    configurables = getattr(ip, "configurables", None)
    if isinstance(configurables, list):
        # Remove any stale ManagedSparkConnect instances (e.g. across module
        # reloads)
        configurables[:] = [
            c
            for c in configurables
            if c is cfg or not _is_same_class(c, ManagedSparkConnect)
        ]
        if cfg not in configurables:
            configurables.append(cfg)

    return cfg


def _import_explore_dataframe() -> Any:
    """Returns colabsqlviz's explore_dataframe(), or None if unavailable."""
    try:
        from google.colabsqlviz.explore_dataframe import explore_dataframe

        return explore_dataframe
    except Exception:
        logger.debug("Failed to import explore_dataframe", exc_info=True)
        return None


def _safe_repr(value: Any, max_len: int = 60) -> str:
    """repr() that tolerates objects whose __repr__ raises."""
    try:
        val_repr = repr(value)
    except Exception:
        return f"<{type(value).__name__} with a failing __repr__>"
    if len(val_repr) > max_len:
        return f"{val_repr[:max_len]}..."
    return val_repr


def _print_extras_failure() -> None:
    """Tells the user something went wrong, without diagnosing what.

    Every individual failure below is logged at debug level and otherwise
    swallowed, which leaves a broken install looking exactly like extras being
    switched off. One line, the same regardless of cause, is enough to point
    somebody at the logs.
    """
    print(
        "\033[94m⚠️  [google.cloud.managed_spark_connect]\033[0m"
        " Failed to load interactive extras."
        " For details, enable debug logging and restart the kernel."
    )


def _shell_magics(ip: Any) -> Dict[str, Dict[str, Any]]:
    magics_mgr = getattr(ip, "magics_manager", None)
    magics = getattr(magics_mgr, "magics", None)
    return magics if isinstance(magics, dict) else {}


def _present_magics(
    ip: Any, magics: Sequence[Tuple[str, str]]
) -> Dict[Tuple[str, str], Any]:
    """The subset of `magics` the shell already has, with their callables."""
    shell_magics = _shell_magics(ip)
    present = {}
    for kind, name in magics:
        kind_dict = shell_magics.get(kind)
        if isinstance(kind_dict, dict) and name in kind_dict:
            present[(kind, name)] = kind_dict[name]
    return present


def _is_from_module(fn: Any, module: str) -> bool:
    """Whether a registered magic was defined in `module` or a submodule."""
    mod = getattr(fn, "__module__", None)
    return isinstance(mod, str) and (
        mod == module or mod.startswith(module + ".")
    )


def _is_extension_loaded(
    ip: Any,
    ext_name: str,
    magics: Sequence[Tuple[str, str]],
    *,
    magics_only: bool = True,
) -> bool:
    mod = sys.modules.get(ext_name)
    if mod is not None and getattr(
        getattr(mod, "__spec__", None), "_initializing", False
    ):
        return True

    ext_mgr = getattr(ip, "extension_manager", None)
    loaded = getattr(ext_mgr, "loaded", None)
    if isinstance(loaded, (set, dict, list, tuple)) and ext_name in loaded:
        return True

    # A pure-magic extension has nothing left to offer once every magic it
    # would add is already present; hook-attaching extensions still need to load.
    return magics_only and len(_present_magics(ip, magics)) == len(magics)


def _print_extras_loaded(loaded: List[str]) -> None:
    """Lists the extras that were just loaded, in a single line.

    Which extras get loaded depends on what happens to be installed, which the
    user may not know (or may have forgotten), so name them explicitly rather
    than leaving them to be discovered.
    """
    names = ", ".join(f"\033[1m{name}\033[0m" for name in loaded)
    print(
        "\033[94m👉 [google.cloud.managed_spark_connect]\033[0m"
        f" Loaded interactive extras: {names}."
        " To disable: %config ManagedSparkConnect.enable_extras = False"
    )


def _magic_display_name(magic_kind: str, magic_name: str) -> str:
    prefix = "%%" if magic_kind == "cell" else "%"
    return f"{prefix}{magic_name}"


def _magics_display_names(magics: Sequence[Tuple[str, str]]) -> List[str]:
    """Display names, listing a magic that is both line and cell once."""
    return [
        _magic_display_name(kind, name)
        for kind, name in magics
        if not (kind == "line" and ("cell", name) in magics)
    ]


def _try_load_explore_dataframe(
    ip: Any, state: _ShellExtrasState, loaded: List[str]
) -> bool:
    """Attempts to inject explore_dataframe(); returns False on error."""
    target_name = "explore_dataframe"
    try:
        user_ns = getattr(ip, "user_ns", None)
        if not _is_module_available(_COLABSQLVIZ_MODULE):
            logger.debug(
                "Not injecting %s: %s is not installed",
                target_name,
                _COLABSQLVIZ_MODULE,
            )
        elif isinstance(user_ns, dict):
            if (
                state.injected_explore_dataframe is not None
                and user_ns.get(target_name) is state.injected_explore_dataframe
            ):
                pass
            elif target_name not in user_ns:
                from google.colabsqlviz.explore_dataframe import (
                    explore_dataframe,
                )

                ip.push({target_name: explore_dataframe})
                state.injected_explore_dataframe = explore_dataframe
                loaded.append(f"{target_name}()")
            else:
                current_val = user_ns[target_name]
                ours = _import_explore_dataframe()
                if ours is not None and current_val is ours:
                    # Already bound to the exact function we would have
                    # injected, e.g. because the user imported it themselves.
                    # Warning about that would be pure noise.
                    pass
                else:
                    val_repr = _safe_repr(current_val)
                    print(
                        "\033[94m⚠️  [google.cloud.managed_spark_connect]\033[0m"
                        f" Did not inject \033[1m{target_name}()\033[0m"
                        f" because it is already defined as: {val_repr}"
                    )
        return True
    except Exception:
        logger.debug(
            "Failed to inject %s into IPython user_ns",
            target_name,
            exc_info=True,
        )
        return False


def _unload_explore_dataframe(ip: Any, state: _ShellExtrasState) -> None:
    target_name = "explore_dataframe"
    # Remove explore_dataframe only if we injected it and it wasn't overwritten.
    try:
        if state.injected_explore_dataframe is not None:
            user_ns = getattr(ip, "user_ns", None)
            if (
                isinstance(user_ns, dict)
                and user_ns.get(target_name) is state.injected_explore_dataframe
            ):
                del user_ns[target_name]
            state.injected_explore_dataframe = None
    except Exception:
        logger.debug(
            "Failed to remove %s from IPython user_ns",
            target_name,
            exc_info=True,
        )


def _try_load_extension_extra(
    ip: Any,
    state: _ShellExtrasState,
    ext: _ExtensionExtra,
    loaded: List[str],
) -> bool:
    """Attempts to load `ext`; returns False on error."""
    ext_mgr = getattr(ip, "extension_manager", None)
    if ext_mgr is None or not hasattr(ext_mgr, "load_extension"):
        return True
    try:
        if ext.ext_name in state.loaded_extensions or _is_extension_loaded(
            ip, ext.ext_name, ext.magics, magics_only=ext.magics_only
        ):
            return True
        if not _is_module_available(ext.ext_name):
            logger.debug(
                "Not loading IPython extension %s: not installed",
                ext.ext_name,
            )
            return True
        # A magic of the same name from somewhere else (e.g. the
        # sparksql-magic package) must survive our extension loading.
        existing = _present_magics(ip, ext.magics)
        res = ext_mgr.load_extension(ext.ext_name)
        if res is None:
            shell_magics = _shell_magics(ip)
            for (kind, name), fn in existing.items():
                shell_magics.setdefault(kind, {})[name] = fn
            added = [m for m in ext.magics if m not in existing]
            state.loaded_extensions.add(ext.ext_name)
            state.added_magics[ext.ext_name] = added
            loaded.extend(_magics_display_names(added))
        return True
    except Exception:
        logger.debug(
            "Failed to load IPython extension %s",
            ext.ext_name,
            exc_info=True,
        )
        return False


def _unload_extension_extra(
    ip: Any, state: _ShellExtrasState, ext: _ExtensionExtra
) -> None:
    if ext.ext_name not in state.loaded_extensions:
        return
    ext_mgr = getattr(ip, "extension_manager", None)
    loaded = getattr(ext_mgr, "loaded", None)
    added = state.added_magics.pop(ext.ext_name, ())
    # If the user explicitly loaded the umbrella extension after auto-load,
    # hand ownership of its magics over instead of removing them underneath it;
    # discarding the sub-extension name lets a later `%unload_ext` of the
    # umbrella package clean them up.
    if (
        ext.parent_ext is not None
        and isinstance(loaded, (set, dict, list, tuple))
        and ext.parent_ext in loaded
    ):
        if isinstance(loaded, set):
            loaded.discard(ext.ext_name)
        state.loaded_extensions.discard(ext.ext_name)
        return
    # Magics from this extension that were already present before we loaded
    # must survive unload.
    preserved = _present_magics(ip, [m for m in ext.magics if m not in added])
    try:
        if ext_mgr is not None and hasattr(ext_mgr, "unload_extension"):
            ext_mgr.unload_extension(ext.ext_name)
    except Exception:
        logger.debug(
            "Failed to unload IPython extension %s",
            ext.ext_name,
            exc_info=True,
        )
    try:
        shell_magics = _shell_magics(ip)
        for (kind, name), fn in preserved.items():
            shell_magics.setdefault(kind, {})[name] = fn
        for kind, name in added:
            kind_dict = shell_magics.get(kind)
            if isinstance(kind_dict, dict) and _is_from_module(
                kind_dict.get(name), ext.magic_pkg
            ):
                del kind_dict[name]
        if isinstance(loaded, set):
            loaded.discard(ext.ext_name)
    except Exception:
        logger.debug(
            "Failed to clean up magics for extension %s",
            ext.ext_name,
            exc_info=True,
        )
    state.loaded_extensions.discard(ext.ext_name)


def _sync_extras_for_shell(ip: Any, cfg: ManagedSparkConnect) -> None:
    """Loads enabled extras and unloads disabled ones we previously loaded."""
    state = _get_shell_state(ip)
    desired = {trait: cfg.is_enabled(trait) for trait in _EXTRA_TRAITS}
    selected = {
        trait for trait, on in desired.items() if state.applied.get(trait) != on
    }
    if not selected:
        return
    state.applied.update(desired)
    failed = False
    # Only what this call loaded; anything that was already present, whether
    # from us or the user, is not news.
    loaded: List[str] = []

    if _EXPLORE_DATAFRAME_TRAIT in selected:
        if desired[_EXPLORE_DATAFRAME_TRAIT]:
            if not _try_load_explore_dataframe(ip, state, loaded):
                failed = True
        else:
            _unload_explore_dataframe(ip, state)

    for ext in _EXTRAS_EXTENSIONS:
        if ext.trait not in selected:
            continue
        if desired[ext.trait]:
            if not _try_load_extension_extra(ip, state, ext, loaded):
                failed = True
        else:
            _unload_extension_extra(ip, state, ext)

    if loaded:
        _print_extras_loaded(loaded)
    if failed:
        _print_extras_failure()


def _is_extension_disabled_for_current_shell(ext_name: str) -> bool:
    """Whether an interactive extra extension is turned off for this shell."""
    ip_mod = sys.modules.get("IPython")
    get_ipython = getattr(ip_mod, "get_ipython", None)
    if not callable(get_ipython):
        return False
    ip = get_ipython()
    if ip is None:
        return False
    state = _SHELL_STATES.get(id(ip))
    if state is None or state.shell is not ip:
        return False
    cfg = state.config_instance
    if cfg is None:
        return False
    ext = _EXTENSION_BY_NAME.get(ext_name)
    enabled = cfg.enable_extras if ext is None else cfg.is_enabled(ext.trait)
    if enabled:
        return False
    ext_mgr = getattr(ip, "extension_manager", None)
    loaded = getattr(ext_mgr, "loaded", None)
    if isinstance(loaded, (set, dict, list, tuple)) and ext_name in loaded:
        return False
    return True


def _init_extras() -> None:
    """Initialize interactive extras on package import unless opted out."""
    ip = None
    try:
        ip_mod = sys.modules.get("IPython")
        get_ipython = getattr(ip_mod, "get_ipython", None)
        if not callable(get_ipython):
            return

        ip = get_ipython()
        if ip is None:
            return

        # Each trait's effective value already folds in both the environment
        # variable (via `enable_extras`'s dynamic default) and any explicit
        # configuration, matching what `%config` toggles later.
        cfg = _get_or_create_config(ip)
        _sync_extras_for_shell(ip, cfg)
    except Exception:
        logger.debug(
            "Failed to initialize IPython extras on import", exc_info=True
        )
        if ip is not None:
            # Only worth saying inside a shell: outside one there are no extras
            # to miss, and printing would be noise in ordinary scripts.
            _print_extras_failure()
