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
"""Thin lifecycle bridge to `managed_spark_cell_monitoring.spark_connect`."""

from collections.abc import Sequence
import logging
import re
import sys
import textwrap
import threading
from typing import Any, Callable, List, Optional

logger = logging.getLogger(__name__)

_CELL_MONITOR_EXTENSION = "managed_spark_cell_monitoring.spark_connect"
# Match structured cancellation tokens (brackets, parens, or error prefixes),
# avoiding false positives on user SQL echoed inside quotes (e.g. "'OPERATION_CANCELED'").
_CANCELLED_MSG_RE = re.compile(
    r"(?:\[|\(|:\s+|^)(?:OPERATION_CANCELED|SPARK_JOB_CANCELLED|JOB_CANCELLED)\b",
    re.IGNORECASE,
)
_MAX_QUERY_CHARS = 2000
_MAX_PLAN_DEPTH = 64
_SQL_UNWRAP_RELATIONS = frozenset(
    {
        "show_string",
        "html_string",
        "limit",
        "tail",
        "offset",
        "subquery_alias",
        "to_df",
        "hint",
        "collect_metrics",
    }
)
_SPARKSQL_POS_COL_RE = re.compile(r"^_c\d+$")
_UNARY_RELATION_OPS = {
    "filter": "filter",
    "project": "select",
    "aggregate": "groupBy",
    "sort": "orderBy",
    "limit": "limit",
    "offset": "offset",
    "tail": "tail",
    "show_string": "show",
    "html_string": "show",
    "with_columns": "withColumn",
    "with_columns_renamed": "withColumnRenamed",
    "drop": "drop",
    "deduplicate": "dropDuplicates",
    "sample": "sample",
    "sample_by": "sampleBy",
    "repartition": "repartition",
    "repartition_by_expression": "repartition",
    "subquery_alias": "alias",
    "to_df": "toDF",
    "hint": "hint",
    "unpivot": "unpivot",
    "to_schema": "to",
    "map_partitions": "mapInPandas",
    "group_map": "applyInPandas",
    "apply_in_pandas_with_state": "applyInPandasWithState",
    "with_watermark": "withWatermark",
    "collect_metrics": "observe",
    "parse": "parse",
    "transpose": "transpose",
    "fill_na": "fillna",
    "drop_na": "dropna",
    "replace": "replace",
    "summary": "summary",
    "describe": "describe",
    "crosstab": "crosstab",
    "cov": "cov",
    "corr": "corr",
    "approx_quantile": "approxQuantile",
    "freq_items": "freqItems",
}
_SET_OP_NAMES = {
    1: "intersect",
    2: "union",
    3: "except",
}


def _which_oneof(msg: Any, oneof_name: str) -> Optional[str]:
    if msg is None:
        return None
    fn = getattr(msg, "WhichOneof", None)
    if not callable(fn):
        return None
    try:
        val = fn(oneof_name)
    except ValueError:
        return None
    return val if isinstance(val, str) and val else None


def _non_empty_str(val: Any) -> Optional[str]:
    if isinstance(val, str):
        stripped = val.strip()
        if stripped:
            return stripped
    return None


def _finalize_query(raw: Optional[str]) -> Optional[str]:
    if not isinstance(raw, str):
        return None
    cleaned = textwrap.dedent(raw).strip()
    if not cleaned:
        return None
    if len(cleaned) > _MAX_QUERY_CHARS:
        return cleaned[: _MAX_QUERY_CHARS - 3].rstrip() + "..."
    return cleaned


def _is_sparksql_display_project(project_msg: Any) -> bool:
    """Matches %%sparksql's internal `df.toDF('_c0', ...).selectExpr(...)` wrapper."""
    child = getattr(project_msg, "input", None)
    if _which_oneof(child, "rel_type") != "to_df":
        return False
    col_names = getattr(getattr(child, "to_df", None), "column_names", None)
    if not isinstance(col_names, Sequence) or isinstance(
        col_names, (str, bytes)
    ):
        return False
    if not col_names:
        return False
    return all(
        isinstance(c, str) and bool(_SPARKSQL_POS_COL_RE.match(c))
        for c in col_names
    )


def _format_aggregate_op(agg_msg: Any) -> str:
    """Distinguishes `.count()`, `.agg()`, and `.groupBy()` on an Aggregate proto."""
    if agg_msg is None:
        return "groupBy"
    group_type = getattr(agg_msg, "group_type", 0)
    # ROLLUP=2, CUBE=3, PIVOT=4, GROUPING_SETS=5 always represent grouped ops.
    if isinstance(group_type, int) and group_type in (2, 3, 4, 5):
        return "groupBy"
    grouping = getattr(agg_msg, "grouping_expressions", None)
    has_grouping = (
        isinstance(grouping, Sequence)
        and not isinstance(grouping, (str, bytes))
        and len(grouping) > 0
    )
    if has_grouping:
        return "groupBy"
    aggs = getattr(agg_msg, "aggregate_expressions", None)
    if (
        isinstance(aggs, Sequence)
        and not isinstance(aggs, (str, bytes))
        and len(aggs) > 0
    ):
        if len(aggs) == 1:
            expr = aggs[0]
            if _which_oneof(expr, "expr_type") == "unresolved_function":
                fn_name = _non_empty_str(
                    getattr(
                        getattr(expr, "unresolved_function", None),
                        "function_name",
                        None,
                    )
                )
                if fn_name and fn_name.lower() == "count":
                    return "count"
        return "agg"
    return "groupBy"


def _extract_sql_from_relation(rel: Any, depth: int = 0) -> Optional[str]:
    if rel is None or depth >= _MAX_PLAN_DEPTH:
        return None
    rel_type = _which_oneof(rel, "rel_type")
    if rel_type is None:
        return None
    if rel_type == "sql":
        raw = getattr(getattr(rel, "sql", None), "query", None)
        if isinstance(raw, str) and raw.strip():
            return raw
        return None
    if rel_type == "with_relations":
        root = getattr(getattr(rel, "with_relations", None), "root", None)
        return _extract_sql_from_relation(root, depth + 1)
    if rel_type == "project":
        proj = getattr(rel, "project", None)
        if _is_sparksql_display_project(proj):
            return _extract_sql_from_relation(
                getattr(proj, "input", None), depth + 1
            )
        return None
    if rel_type in _SQL_UNWRAP_RELATIONS:
        child = getattr(getattr(rel, rel_type, None), "input", None)
        return _extract_sql_from_relation(child, depth + 1)
    return None


def _format_read_relation(read_msg: Any) -> str:
    read_type = _which_oneof(read_msg, "read_type")
    if read_type == "named_table":
        name = _non_empty_str(
            getattr(
                getattr(read_msg, "named_table", None),
                "unparsed_identifier",
                None,
            )
        )
        return f"table({name})" if name else "table()"
    if read_type == "data_source":
        ds = getattr(read_msg, "data_source", None)
        fmt = _non_empty_str(getattr(ds, "format", None))
        raw_paths = getattr(ds, "paths", None)
        paths: List[str] = []
        if isinstance(raw_paths, Sequence) and not isinstance(
            raw_paths, (str, bytes)
        ):
            for p in raw_paths:
                ps = _non_empty_str(p)
                if ps:
                    paths.append(ps)
        if paths:
            path_arg = paths[0] if len(paths) == 1 else f"{paths[0]}, ..."
            if fmt:
                return f"read.{fmt}({path_arg})"
            return f"read({path_arg})"
        if fmt:
            return f"read.{fmt}()"
    return "read()"


def _format_range_relation(range_msg: Any) -> str:
    start = getattr(range_msg, "start", 0)
    end = getattr(range_msg, "end", None)
    step = getattr(range_msg, "step", 1)
    if (
        isinstance(start, int)
        and not isinstance(start, bool)
        and isinstance(end, int)
        and not isinstance(end, bool)
    ):
        if (
            isinstance(step, int)
            and not isinstance(step, bool)
            and step not in (0, 1)
        ):
            return f"range({start}, {end}, {step})"
        return f"range({start}, {end})"
    return "range()"


def _format_relation_df(rel: Any, depth: int = 0) -> Optional[str]:
    if rel is None or depth >= _MAX_PLAN_DEPTH:
        return None
    steps: List[str] = []
    cur = rel
    cur_depth = depth
    base_str: Optional[str] = None

    while cur is not None and cur_depth < _MAX_PLAN_DEPTH:
        rel_type = _which_oneof(cur, "rel_type")
        if rel_type is None:
            break
        if rel_type == "with_relations":
            cur = getattr(getattr(cur, "with_relations", None), "root", None)
            cur_depth += 1
            continue
        op_name = _UNARY_RELATION_OPS.get(rel_type)
        if op_name is not None:
            if rel_type == "aggregate":
                op_name = _format_aggregate_op(getattr(cur, "aggregate", None))
            steps.append(op_name)
            cur = getattr(getattr(cur, rel_type, None), "input", None)
            cur_depth += 1
            continue
        if rel_type == "read":
            base_str = _format_read_relation(getattr(cur, "read", None))
        elif rel_type == "range":
            base_str = _format_range_relation(getattr(cur, "range", None))
        elif rel_type in ("local_relation", "cached_local_relation"):
            base_str = "createDataFrame()"
        elif rel_type == "cached_remote_relation":
            base_str = "cachedRelation()"
        elif rel_type == "catalog":
            cat_type = _which_oneof(getattr(cur, "catalog", None), "cat_type")
            base_str = f"catalog.{cat_type}()" if cat_type else "catalog()"
        elif rel_type == "sql":
            raw_sql = getattr(getattr(cur, "sql", None), "query", None)
            if isinstance(raw_sql, str) and raw_sql.strip():
                inline = " ".join(raw_sql.split())
                base_str = f"sql({inline})"
        elif rel_type in ("join", "as_of_join", "lateral_join"):
            sub = getattr(cur, rel_type, None)
            left_s = _format_relation_df(
                getattr(sub, "left", None), cur_depth + 1
            )
            right_s = _format_relation_df(
                getattr(sub, "right", None), cur_depth + 1
            )
            if left_s and right_s:
                base_str = f"{left_s}.join({right_s})"
            elif left_s:
                base_str = f"{left_s}.join()"
            elif right_s:
                base_str = f"join({right_s})"
            else:
                base_str = "join()"
        elif rel_type == "set_op":
            sub = getattr(cur, "set_op", None)
            left_s = _format_relation_df(
                getattr(sub, "left_input", None), cur_depth + 1
            )
            right_s = _format_relation_df(
                getattr(sub, "right_input", None), cur_depth + 1
            )
            set_op_name = _SET_OP_NAMES.get(
                getattr(sub, "set_op_type", 0), "setOp"
            )
            if left_s and right_s:
                base_str = f"{left_s}.{set_op_name}({right_s})"
            elif left_s:
                base_str = f"{left_s}.{set_op_name}()"
            else:
                base_str = f"{set_op_name}()"
        elif rel_type == "co_group_map":
            sub = getattr(cur, "co_group_map", None)
            left_s = _format_relation_df(
                getattr(sub, "input", None), cur_depth + 1
            )
            right_s = _format_relation_df(
                getattr(sub, "other", None), cur_depth + 1
            )
            if left_s and right_s:
                base_str = f"{left_s}.cogroup({right_s})"
            elif left_s:
                base_str = f"{left_s}.cogroup()"
            else:
                base_str = "cogroup()"
        elif rel_type == "common_inline_user_defined_data_source":
            sub = getattr(cur, rel_type, None)
            name = _non_empty_str(getattr(sub, "name", None))
            base_str = f"read.{name}()" if name else "read()"
        elif rel_type in (
            "common_inline_user_defined_table_function",
            "unresolved_table_valued_function",
        ):
            sub = getattr(cur, rel_type, None)
            name = _non_empty_str(getattr(sub, "function_name", None))
            base_str = f"{name}()" if name else "tvf()"
        elif rel_type == "ml_relation":
            base_str = "ml()"
        break

    collapsed: List[str] = []
    for step in reversed(steps):
        if not collapsed or collapsed[-1] != step:
            collapsed.append(step)

    if base_str and collapsed:
        return f"{base_str}." + ".".join(f"{s}()" for s in collapsed)
    if base_str:
        return base_str
    if collapsed:
        return ".".join(f"{s}()" for s in collapsed)
    return None


def _compose_write_with_input(target: str, input_rel: Any) -> str:
    sql_q = _extract_sql_from_relation(input_rel)
    if sql_q:
        return f"{target}: {textwrap.dedent(sql_q).strip()}"
    df_s = _format_relation_df(input_rel)
    if df_s:
        return f"{df_s}.{target}"
    return target


def _extract_command_query(cmd: Any) -> Optional[str]:
    cmd_type = _which_oneof(cmd, "command_type")
    if cmd_type is None:
        return None
    if cmd_type == "sql_command":
        sql_cmd = getattr(cmd, "sql_command", None)
        query = getattr(
            getattr(getattr(sql_cmd, "input", None), "sql", None),
            "query",
            None,
        )
        if isinstance(query, str) and query.strip():
            return query
        legacy_query = getattr(sql_cmd, "sql", None)
        if isinstance(legacy_query, str) and legacy_query.strip():
            return legacy_query
        return None
    if cmd_type == "write_operation":
        wo = getattr(cmd, "write_operation", None)
        save_type = _which_oneof(wo, "save_type")
        source = _non_empty_str(getattr(wo, "source", None))
        if save_type == "table":
            table_name = _non_empty_str(
                getattr(getattr(wo, "table", None), "table_name", None)
            )
            target = (
                f"saveAsTable({table_name})" if table_name else "saveAsTable()"
            )
        elif save_type == "path":
            path = _non_empty_str(getattr(wo, "path", None))
            if source and path:
                target = f"write.{source}({path})"
            elif path:
                target = f"write({path})"
            elif source:
                target = f"write.{source}"
            else:
                target = "write"
        else:
            target = f"write.{source}" if source else "write"
        return _compose_write_with_input(target, getattr(wo, "input", None))
    if cmd_type == "write_operation_v2":
        wo2 = getattr(cmd, "write_operation_v2", None)
        table_name = _non_empty_str(getattr(wo2, "table_name", None))
        target = f"writeTo({table_name})" if table_name else "writeTo()"
        return _compose_write_with_input(target, getattr(wo2, "input", None))
    if cmd_type == "create_dataframe_view":
        view = getattr(cmd, "create_dataframe_view", None)
        name = _non_empty_str(getattr(view, "name", None)) or ""
        is_global = bool(getattr(view, "is_global", False))
        fn = "createGlobalTempView" if is_global else "createTempView"
        return f"{fn}({name})"
    if cmd_type == "write_stream_operation_start":
        ws = getattr(cmd, "write_stream_operation_start", None)
        dest = (
            _non_empty_str(getattr(ws, "table_name", None))
            or _non_empty_str(getattr(ws, "path", None))
            or _non_empty_str(getattr(ws, "format", None))
        )
        return f"writeStream({dest})" if dest else "writeStream()"
    if cmd_type == "merge_into_table_command":
        merge = getattr(cmd, "merge_into_table_command", None)
        target_table = _non_empty_str(getattr(merge, "target_table_name", None))
        return f"MERGE INTO {target_table}" if target_table else "MERGE INTO"
    if cmd_type == "checkpoint_command":
        cp = getattr(cmd, "checkpoint_command", None)
        return (
            "localCheckpoint"
            if bool(getattr(cp, "local", False))
            else "checkpoint"
        )
    if cmd_type == "ml_command":
        ml = getattr(cmd, "ml_command", None)
        sub = _which_oneof(ml, "command")
        return f"ml.{sub}" if sub else "ml"
    return None


def extract_operation_query(req: Any) -> Optional[str]:
    """Extracts a concise query or operation description from an ExecutePlanRequest."""
    try:
        plan = getattr(req, "plan", None)
        op_type = _which_oneof(plan, "op_type")
        if op_type == "command":
            return _finalize_query(
                _extract_command_query(getattr(plan, "command", None))
            )
        if op_type == "root":
            root = getattr(plan, "root", None)
            sql_q = _extract_sql_from_relation(root)
            if sql_q is not None:
                return _finalize_query(sql_q)
            return _finalize_query(_format_relation_df(root))
        return None
    except Exception:
        return None


def classify_exception_outcome(exc: BaseException) -> str:
    """Classifies an `ExecutePlan` exception into `CANCELLED` or `FAILED`."""
    seen: set[int] = set()
    cur: Optional[BaseException] = exc
    while cur is not None and id(cur) not in seen:
        seen.add(id(cur))
        if isinstance(cur, (KeyboardInterrupt, GeneratorExit)):
            return "CANCELLED"
        try:
            code_fn = getattr(cur, "code", None)
            if callable(code_fn):
                code = code_fn()
                if getattr(code, "name", None) == "CANCELLED":
                    return "CANCELLED"
        except Exception:
            pass
        try:
            grpc_code = getattr(cur, "grpc_status_code", None)
            if getattr(grpc_code, "name", None) == "CANCELLED":
                return "CANCELLED"
        except Exception:
            pass
        try:
            cond_fn = getattr(cur, "getCondition", None) or getattr(
                cur, "getErrorClass", None
            )
            if callable(cond_fn):
                cond = cond_fn()
                if isinstance(cond, str):
                    cond_upper = cond.upper()
                    if "CANCELED" in cond_upper or "CANCELLED" in cond_upper:
                        return "CANCELLED"
        except Exception:
            pass
        try:
            if _CANCELLED_MSG_RE.search(str(cur)):
                return "CANCELLED"
        except Exception:
            pass
        try:
            cur = getattr(cur, "__cause__", None) or getattr(
                cur, "__context__", None
            )
        except Exception:
            break

    return "FAILED"


def _disabled_by_ipython_extras() -> bool:
    ipython_mod = sys.modules.get("google.cloud.managed_spark_connect._ipython")
    checker = getattr(
        ipython_mod, "_is_extension_disabled_for_current_shell", None
    )
    if callable(checker):
        try:
            return bool(checker(_CELL_MONITOR_EXTENSION))
        except Exception:
            return False
    return False


class SessionCellMonitorBridge:
    """Lazily delegates operation hooks to `managed-spark-cell-monitoring`.

    When `managed_spark_cell_monitoring.spark_connect` is not loaded in the
    current Python process, all methods are fast no-ops with zero imports or
    background threads.
    """

    def __init__(
        self,
        client: Any,
        spark_ui_url_getter: Optional[Callable[[], str]] = None,
        on_fallback: Optional[Callable[[List[str]], None]] = None,
    ) -> None:
        self._client = client
        self._spark_ui_url_getter = spark_ui_url_getter
        self._on_fallback = on_fallback
        self._lock = threading.Lock()
        self._poller: Any = None
        self._closed = False
        self._factory_failed = False

    def _resolve_poller(self) -> Any:
        poller = self._poller
        if poller is not None or self._closed or self._factory_failed:
            return poller
        if _disabled_by_ipython_extras():
            return None
        mod = sys.modules.get(_CELL_MONITOR_EXTENSION)
        if mod is None:
            return None
        factory = getattr(mod, "create_session_poller", None)
        if not callable(factory):
            return None
        with self._lock:
            if self._closed or self._factory_failed or self._client is None:
                return None
            if self._poller is None:
                try:
                    self._poller = factory(
                        self._client,
                        spark_ui_url_getter=self._spark_ui_url_getter,
                        on_fallback=self._on_fallback,
                    )
                except Exception:
                    self._factory_failed = True
                    logger.debug(
                        "Failed creating Spark Connect cell monitor poller",
                        exc_info=True,
                    )
                    return None
            return self._poller

    def begin_operation(
        self,
        operation_id: Optional[str],
        *,
        query: Optional[str] = None,
    ) -> bool:
        if not operation_id or self._closed or _disabled_by_ipython_extras():
            return False
        poller = self._resolve_poller()
        if poller is None:
            return False
        try:
            if query is not None:
                try:
                    return bool(
                        poller.begin_operation(operation_id, query=query)
                    )
                except TypeError as exc:
                    if "query" not in str(exc):
                        raise
            return bool(poller.begin_operation(operation_id))
        except Exception:
            logger.debug(
                "Error in cell monitor begin_operation(%s)",
                operation_id,
                exc_info=True,
            )
            return False

    def finish_operation(
        self,
        operation_id: Optional[str],
        outcome: str = "SUCCEEDED",
    ) -> None:
        if not operation_id:
            return
        poller = self._poller
        if poller is None:
            return
        try:
            poller.finish_operation(operation_id, outcome=outcome)
        except Exception:
            logger.debug(
                "Error in cell monitor finish_operation(%s)",
                operation_id,
                exc_info=True,
            )

    def note_spark_tasks_seen(self, operation_id: Optional[str]) -> None:
        poller = self._poller
        if poller is None or not operation_id:
            return
        try:
            poller.note_spark_tasks_seen(operation_id)
        except Exception:
            logger.debug(
                "Error recording Spark tasks for %s",
                operation_id,
                exc_info=True,
            )

    def should_suppress_progress_bar(self, operation_id: Optional[str]) -> bool:
        poller = self._poller
        if (
            poller is None
            or not operation_id
            or self._closed
            or _disabled_by_ipython_extras()
        ):
            return False
        try:
            return bool(poller.should_suppress_progress_bar(operation_id))
        except Exception:
            return False

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            poller = self._poller
            self._poller = None
            self._client = None
            self._spark_ui_url_getter = None
            self._on_fallback = None
        if poller is not None:
            try:
                poller.close()
            except Exception:
                logger.debug(
                    "Error closing Spark Connect cell monitor poller",
                    exc_info=True,
                )
