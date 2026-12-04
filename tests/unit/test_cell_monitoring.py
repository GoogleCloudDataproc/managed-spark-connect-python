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
"""Unit tests for thin Spark Connect cell-monitoring lifecycle integration."""

import gc
import io
import sys
import types
from typing import Any, List
import unittest
from unittest import mock
import warnings
import weakref

import grpc
from pyspark.errors.exceptions.connect import SparkConnectGrpcException
from pyspark.sql.connect.proto import (
    base_pb2,
    commands_pb2,
    expressions_pb2,
    relations_pb2,
)
from pyspark.sql.connect.shell.progress import StageInfo

from google.cloud.managed_spark_connect import _cell_monitoring
from google.cloud.managed_spark_connect.client import core
from google.cloud.managed_spark_connect.exceptions import SessionNotActiveError
from google.cloud.managed_spark_connect.session import ManagedSparkSession


class _FakeRpcError(grpc.RpcError):

    def __init__(self, status_code: grpc.StatusCode, details: str = ""):
        super().__init__(details)
        self._code = status_code
        self._details = details

    def code(self) -> grpc.StatusCode:
        return self._code

    def details(self) -> str:
        return self._details


class _FakeMultiCallable:

    def __init__(self):
        self.calls: List[Any] = []

    def __call__(self, request, **_kwargs):
        self.calls.append(request)
        return f"response:{request}"


class _FakeGrpcChannel(grpc.Channel):

    def __init__(self):
        self.multicallables: dict[str, _FakeMultiCallable] = {}

    def _get(self, method: str) -> _FakeMultiCallable:
        return self.multicallables.setdefault(method, _FakeMultiCallable())

    def unary_unary(self, method, *args, **kwargs):
        return self._get(method)

    def unary_stream(self, method, *args, **kwargs):
        return self._get(method)

    def stream_unary(self, method, *args, **kwargs):
        return self._get(method)

    def stream_stream(self, method, *args, **kwargs):
        return self._get(method)

    def subscribe(self, callback, try_to_connect=False):
        return None

    def unsubscribe(self, callback):
        return None

    def close(self):
        return None


class _FakePoller:

    def __init__(
        self,
        client: Any,
        spark_ui_url_getter=None,
        on_fallback=None,
        **_kwargs,
    ):
        self.client = client
        self.spark_ui_url_getter = spark_ui_url_getter
        self.on_fallback = on_fallback
        self.active_ops: set[str] = set()
        self.begun: List[str] = []
        self.finished: List[tuple[str, str]] = []
        self.spark_tasks_seen: List[str] = []
        self.closed = False
        self.is_supported = True

    def begin_operation(self, operation_id: str) -> bool:
        if not self.is_supported or self.closed:
            return False
        self.begun.append(operation_id)
        self.active_ops.add(operation_id)
        return True

    def finish_operation(
        self, operation_id: str, outcome: str = "SUCCEEDED"
    ) -> None:
        self.active_ops.discard(operation_id)
        self.finished.append((operation_id, outcome))

    def note_spark_tasks_seen(self, operation_id: str) -> None:
        self.spark_tasks_seen.append(operation_id)

    def should_suppress_progress_bar(self, operation_id: str) -> bool:
        return operation_id in self.active_ops and self.is_supported

    def close(self) -> None:
        self.closed = True
        self.active_ops.clear()
        self.spark_ui_url_getter = None
        self.on_fallback = None


class TestCellMonitoringBridgeUnit(unittest.TestCase):

    def test_proxied_channel_get_status_bypasses_liveness_guard(self):
        fake_inner = _FakeGrpcChannel()
        guard = mock.Mock(return_value=False)
        with (
            mock.patch.object(
                core.proxy, "ManagedSparkSessionProxy"
            ) as proxy_cls,
            mock.patch.object(core.proxy, "get_refreshed_credentials"),
            mock.patch.object(core, "DefaultChannelBuilder") as builder_cls,
        ):
            proxy_cls.return_value.port = 12345
            builder_cls.return_value.toChannel.return_value = fake_inner
            channel = core.ProxiedChannel("example.com", guard)

        get_status = channel.unary_unary(
            "/spark.connect.SparkConnectService/GetStatus"
        )
        self.assertIs(
            get_status,
            fake_inner.multicallables[
                "/spark.connect.SparkConnectService/GetStatus"
            ],
        )
        self.assertEqual(get_status("status-req"), "response:status-req")
        guard.assert_not_called()

        analyze_plan = channel.unary_unary(
            "/spark.connect.SparkConnectService/AnalyzePlan"
        )
        with self.assertRaises(SessionNotActiveError):
            analyze_plan("analyze-req")
        guard.assert_called_once()

    def test_classify_exception_outcome(self):
        self.assertEqual(
            _cell_monitoring.classify_exception_outcome(KeyboardInterrupt()),
            "CANCELLED",
        )
        self.assertEqual(
            _cell_monitoring.classify_exception_outcome(GeneratorExit()),
            "CANCELLED",
        )
        self.assertEqual(
            _cell_monitoring.classify_exception_outcome(
                _FakeRpcError(grpc.StatusCode.CANCELLED, "aborted")
            ),
            "CANCELLED",
        )

        class _GrpcStatusExc(Exception):
            grpc_status_code = grpc.StatusCode.CANCELLED

        self.assertEqual(
            _cell_monitoring.classify_exception_outcome(_GrpcStatusExc()),
            "CANCELLED",
        )

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            pyspark_cancel = SparkConnectGrpcException(
                "Operation aborted", errorClass="OPERATION_CANCELED"
            )
            self.assertEqual(
                _cell_monitoring.classify_exception_outcome(pyspark_cancel),
                "CANCELLED",
            )
        self.assertEqual(
            [w for w in caught if issubclass(w.category, FutureWarning)],
            [],
        )

        class _LowerCondExc(Exception):

            def getCondition(self):
                return "operation_canceled"

        class _LowerErrorClassExc(Exception):

            def getErrorClass(self):
                return "spark_job_cancelled"

        self.assertEqual(
            _cell_monitoring.classify_exception_outcome(_LowerCondExc()),
            "CANCELLED",
        )
        self.assertEqual(
            _cell_monitoring.classify_exception_outcome(_LowerErrorClassExc()),
            "CANCELLED",
        )

        self.assertEqual(
            _cell_monitoring.classify_exception_outcome(
                RuntimeError("SparkConnectGrpcException(OPERATION_CANCELED)")
            ),
            "CANCELLED",
        )
        self.assertEqual(
            _cell_monitoring.classify_exception_outcome(
                RuntimeError("UnknownException(operation_canceled)")
            ),
            "CANCELLED",
        )
        self.assertEqual(
            _cell_monitoring.classify_exception_outcome(
                RuntimeError("[JOB_CANCELLED] stopped")
            ),
            "CANCELLED",
        )
        self.assertEqual(
            _cell_monitoring.classify_exception_outcome(
                RuntimeError("[spark_job_cancelled] Job 0 cancelled")
            ),
            "CANCELLED",
        )
        self.assertEqual(
            _cell_monitoring.classify_exception_outcome(
                RuntimeError("ABORTED: job_cancelled")
            ),
            "CANCELLED",
        )
        # Echoed user SQL literals must not false-positive as cancellation.
        for literal in (
            "OPERATION_CANCELED",
            "operation_canceled",
            "JOB_CANCELLED",
            "job_cancelled",
            "spark_job_cancelled",
        ):
            self.assertEqual(
                _cell_monitoring.classify_exception_outcome(
                    ValueError(f"ParseException: SELECT '{literal}'")
                ),
                "FAILED",
            )
        self.assertEqual(
            _cell_monitoring.classify_exception_outcome(
                ValueError("Division by zero")
            ),
            "FAILED",
        )

        class _BrokenGrpcStatusExc(Exception):

            @property
            def grpc_status_code(self):
                raise RuntimeError("broken grpc_status_code")

        class _BrokenStrExc(Exception):

            def __str__(self) -> str:
                raise RuntimeError("broken str")

        class _BrokenCauseExc(Exception):

            @property
            def __cause__(self):
                raise RuntimeError("broken cause")

        self.assertEqual(
            _cell_monitoring.classify_exception_outcome(
                _BrokenGrpcStatusExc("boom")
            ),
            "FAILED",
        )
        self.assertEqual(
            _cell_monitoring.classify_exception_outcome(_BrokenStrExc()),
            "FAILED",
        )
        self.assertEqual(
            _cell_monitoring.classify_exception_outcome(_BrokenCauseExc()),
            "FAILED",
        )

        # Broken outer wrapper still inspects cause/context chain.
        try:
            try:
                raise _FakeRpcError(grpc.StatusCode.CANCELLED, "root cancel")
            except BaseException as root:
                raise _BrokenGrpcStatusExc("outer wrapper") from root
        except BaseException as wrapped:
            self.assertEqual(
                _cell_monitoring.classify_exception_outcome(wrapped),
                "CANCELLED",
            )

        class _NonExceptionGetCondition(Exception):

            def getCondition(self):
                raise KeyboardInterrupt("interrupt")

        with self.assertRaises(KeyboardInterrupt):
            _cell_monitoring.classify_exception_outcome(
                _NonExceptionGetCondition()
            )

    def test_noop_when_cell_monitoring_extension_not_loaded(self):
        with mock.patch.dict(
            sys.modules, {_cell_monitoring._CELL_MONITOR_EXTENSION: None}
        ):
            bridge = _cell_monitoring.SessionCellMonitorBridge(mock.MagicMock())
            self.assertFalse(bridge.begin_operation("op-1"))
            self.assertFalse(bridge.should_suppress_progress_bar("op-1"))
            bridge.note_spark_tasks_seen("op-1")
            bridge.finish_operation("op-1", outcome="SUCCEEDED")
            bridge.close()

    def test_bridge_error_handling_factory_latch_and_close_hygiene(self):
        calls = 0

        def _raising_factory(*_args, **_kwargs):
            nonlocal calls
            calls += 1
            raise RuntimeError("boom")

        fake_mod = types.ModuleType(_cell_monitoring._CELL_MONITOR_EXTENSION)
        fake_mod.create_session_poller = _raising_factory  # type: ignore[attr-defined]
        with mock.patch.dict(
            sys.modules, {_cell_monitoring._CELL_MONITOR_EXTENSION: fake_mod}
        ):
            b1 = _cell_monitoring.SessionCellMonitorBridge(mock.MagicMock())
            self.assertFalse(b1.begin_operation("op-1"))
            self.assertFalse(b1.begin_operation("op-2"))
            self.assertEqual(calls, 1)

        finish_calls = 0

        class _BrokenFinishPoller(_FakePoller):

            def finish_operation(
                self, operation_id: str, outcome: str = "SUCCEEDED"
            ) -> None:
                nonlocal finish_calls
                finish_calls += 1
                raise TypeError("internal type mismatch")

        created: List[_BrokenFinishPoller] = []
        fake_mod2 = types.ModuleType(_cell_monitoring._CELL_MONITOR_EXTENSION)
        fake_mod2.create_session_poller = lambda client, **kw: (  # type: ignore[attr-defined]
            created.append(_BrokenFinishPoller(client, **kw)) or created[-1]
        )
        client = mock.MagicMock()
        with mock.patch.dict(
            sys.modules, {_cell_monitoring._CELL_MONITOR_EXTENSION: fake_mod2}
        ):
            b2 = _cell_monitoring.SessionCellMonitorBridge(client)
            self.assertTrue(b2.begin_operation("op-3"))
            b2.finish_operation("op-3", outcome="SUCCEEDED")
            self.assertEqual(finish_calls, 1)
            b2.close()
            self.assertIsNone(b2._client)
            self.assertTrue(created[0].closed)
            self.assertFalse(b2.begin_operation("op-4"))


class TestSessionAndExtrasIntegration(unittest.TestCase):

    def _create_local_session(self) -> ManagedSparkSession:
        with mock.patch(
            "pyspark.sql.connect.session.SparkSession._start_connect_server"
        ):
            session = ManagedSparkSession("sc://localhost:15002")
        session._register_progress_execution_handler()
        return session

    def _patch_session_metadata(self):
        p_proj = mock.patch.object(ManagedSparkSession, "_project_id", "proj-1")
        p_reg = mock.patch.object(ManagedSparkSession, "_region", "us-central1")
        p_sid = mock.patch.object(
            ManagedSparkSession, "_active_s8s_session_id", "sc-sess-1"
        )
        p_file = mock.patch.object(
            ManagedSparkSession,
            "_get_active_session_file_path",
            return_value=None,
        )
        for p in (p_proj, p_reg, p_sid, p_file):
            p.start()
            self.addCleanup(p.stop)

    def test_session_hooks_outcomes_progress_suppression_fallback_and_gc(self):
        self._patch_session_metadata()
        created_pollers: List[_FakePoller] = []
        fake_mod = types.ModuleType(_cell_monitoring._CELL_MONITOR_EXTENSION)

        def _factory(client, **kwargs):
            p = _FakePoller(client, **kwargs)
            created_pollers.append(p)
            return p

        fake_mod.create_session_poller = _factory  # type: ignore[attr-defined]

        with mock.patch.dict(
            sys.modules,
            {_cell_monitoring._CELL_MONITOR_EXTENSION: fake_mod},
        ):
            bars_opened: List[Any] = []
            ManagedSparkSession._set_tqdm_factory(
                lambda **kw: bars_opened.append(kw)
                or mock.MagicMock(n=0, total=4)
            )
            self.addCleanup(ManagedSparkSession._set_tqdm_factory, None)

            active_sess: List[ManagedSparkSession] = []
            yielded_during_active: List[bool] = []
            stream_mode = "ok"

            def _fake_stream(r, *a, **kw):
                s = active_sess[0]
                for h in s.client._progress_handlers:
                    h([StageInfo(1, 4, 2, 0, False)], 2, r.operation_id, False)
                yielded_during_active.append(
                    s._cell_monitor_bridge.should_suppress_progress_bar(
                        r.operation_id
                    )
                )
                yield "batch-1"
                if stream_mode == "fail":
                    raise RuntimeError("task failed")
                if stream_mode == "cancel":
                    raise KeyboardInterrupt()
                yield "batch-2"

            with (
                mock.patch.dict(
                    "os.environ",
                    {"MANAGED_SPARK_CONNECT_FORCE_PROGRESS_BAR": "1"},
                ),
                mock.patch(
                    "pyspark.sql.connect.client.core.SparkConnectClient._execute_and_fetch_as_iterator",
                    side_effect=_fake_stream,
                ),
            ):
                s2 = self._create_local_session()
                active_sess.append(s2)
                req1 = s2.client._execute_plan_request_with_metadata()

                with mock.patch.object(
                    s2, "_display_operation_link"
                ) as mock_link:
                    # 1. Normal exhaustion -> outcome="SUCCEEDED"
                    it = s2.client._execute_and_fetch_as_iterator(req1, {})
                    self.assertEqual(next(it), "batch-1")
                    self.assertEqual(yielded_during_active, [True])
                    self.assertEqual(len(created_pollers), 1)
                    poller = created_pollers[0]
                    self.assertEqual(poller.finished, [])
                    expected_url = (
                        "https://console.cloud.google.com/dataproc/interactive/"
                        "us-central1/sc-sess-1/sparkApplications/applications"
                        "?project=proj-1"
                    )
                    self.assertEqual(poller.spark_ui_url_getter(), expected_url)
                    self.assertIn(expected_url, s2._repr_html_())
                    self.assertEqual(next(it), "batch-2")
                    with self.assertRaises(StopIteration):
                        next(it)
                    mock_link.assert_not_called()
                    self.assertEqual(
                        poller.finished, [(req1.operation_id, "SUCCEEDED")]
                    )
                    self.assertEqual(
                        poller.spark_tasks_seen, [req1.operation_id]
                    )

                    # 2. Mid-stream exception -> outcome="FAILED"
                    stream_mode = "fail"
                    req2 = s2.client._execute_plan_request_with_metadata()
                    it2 = s2.client._execute_and_fetch_as_iterator(req2, {})
                    self.assertEqual(next(it2), "batch-1")
                    with self.assertRaises(RuntimeError):
                        next(it2)
                    self.assertEqual(
                        poller.finished[-1], (req2.operation_id, "FAILED")
                    )

                    # 3. KeyboardInterrupt -> outcome="CANCELLED"
                    stream_mode = "cancel"
                    req3 = s2.client._execute_plan_request_with_metadata()
                    it3 = s2.client._execute_and_fetch_as_iterator(req3, {})
                    self.assertEqual(next(it3), "batch-1")
                    with self.assertRaises(KeyboardInterrupt):
                        next(it3)
                    self.assertEqual(
                        poller.finished[-1],
                        (req3.operation_id, "CANCELLED"),
                    )

                    # 4. Fallback callback displays suppressed operation link
                    poller.on_fallback(["op-fallback"])
                    mock_link.assert_called_once_with("op-fallback")

            self.assertEqual(bars_opened, [])

            # Verify _close_client stops poller and leaves zero refcycles pinning session
            active_sess.clear()
            del it, it2, it3
            ManagedSparkSession._forget_server_session(s2)
            weak_s2 = weakref.ref(s2)
            s2._close_client()
            self.assertTrue(poller.closed)
            del s2
            gc.collect()
            self.assertIsNone(weak_s2())

    def test_monitored_and_unmonitored_execute_and_lazy_sql_skip(self):
        self._patch_session_metadata()
        created_pollers: List[_FakePoller] = []
        fake_mod = types.ModuleType(_cell_monitoring._CELL_MONITOR_EXTENSION)
        fake_mod.create_session_poller = lambda client, **kw: (  # type: ignore[attr-defined]
            created_pollers.append(_FakePoller(client, **kw))
            or created_pollers[-1]
        )

        modes_by_op: dict[str, str] = {}

        def _exec_behavior(req, *a, **kw):
            mode = modes_by_op.get(req.operation_id, "ok")
            if mode == "fail":
                raise RuntimeError("execute failed")
            if mode == "cancel":
                raise _FakeRpcError(grpc.StatusCode.CANCELLED, "user aborted")
            if mode == "mutate":
                req.operation_id = "mutated-in-inner"
            return "exec-ok"

        with (
            mock.patch.dict(
                sys.modules,
                {_cell_monitoring._CELL_MONITOR_EXTENSION: fake_mod},
            ),
            mock.patch(
                "pyspark.sql.connect.client.core.SparkConnectClient._execute",
                side_effect=_exec_behavior,
            ),
            mock.patch.object(
                _cell_monitoring,
                "classify_exception_outcome",
                wraps=_cell_monitoring.classify_exception_outcome,
            ) as mock_classify,
        ):
            s = self._create_local_session()
            self.addCleanup(s._close_client)

            with mock.patch.object(s, "_display_operation_link") as mock_link:
                # 1. Monitored _execute(): SUCCEEDED, FAILED, CANCELLED
                req_ok = s.client._execute_plan_request_with_metadata()
                modes_by_op[req_ok.operation_id] = "ok"
                self.assertEqual(s.client._execute(req_ok, {}), "exec-ok")

                req_fail = s.client._execute_plan_request_with_metadata()
                modes_by_op[req_fail.operation_id] = "fail"
                with self.assertRaises(RuntimeError):
                    s.client._execute(req_fail, {})

                req_cancel = s.client._execute_plan_request_with_metadata()
                modes_by_op[req_cancel.operation_id] = "cancel"
                with self.assertRaises(grpc.RpcError):
                    s.client._execute(req_cancel, {})

                poller = created_pollers[0]
                self.assertEqual(
                    poller.finished,
                    [
                        (req_ok.operation_id, "SUCCEEDED"),
                        (req_fail.operation_id, "FAILED"),
                        (req_cancel.operation_id, "CANCELLED"),
                    ],
                )
                mock_link.assert_not_called()

                # 2. Lazy SQL SELECT skips monitoring; eager DML + mutated op_id pair cleanly
                lazy_req = s.client._execute_plan_request_with_metadata()
                lazy_req.plan.command.sql_command.input.sql.query = (
                    "SELECT * FROM tbl"
                )
                self.assertEqual(s.client._execute(lazy_req, {}), "exec-ok")
                self.assertNotIn(lazy_req.operation_id, poller.begun)

                for eager_sql in (
                    "INSERT INTO test_table_2 VALUES (1)",
                    "INSERT INTO dst SELECT * FROM src",
                    "CREATE TABLE dst AS SELECT * FROM src",
                    "FROM src INSERT INTO dst SELECT *",
                ):
                    dml_req = s.client._execute_plan_request_with_metadata()
                    dml_req.plan.command.sql_command.input.sql.query = eager_sql
                    self.assertEqual(s.client._execute(dml_req, {}), "exec-ok")
                    self.assertIn(dml_req.operation_id, poller.begun)
                    self.assertEqual(
                        poller.finished[-1],
                        (dml_req.operation_id, "SUCCEEDED"),
                    )

                req_mutate = s.client._execute_plan_request_with_metadata()
                orig_mutate_id = req_mutate.operation_id
                modes_by_op[orig_mutate_id] = "mutate"
                self.assertEqual(s.client._execute(req_mutate, {}), "exec-ok")
                self.assertIn(orig_mutate_id, poller.begun)
                self.assertEqual(
                    poller.finished[-1], (orig_mutate_id, "SUCCEEDED")
                )
                self.assertEqual(poller.active_ops, set())
                mock_link.assert_not_called()

                # 3. Unmonitored _execute(): skips classification; gates link
                mock_classify.reset_mock()
                poller.is_supported = False
                req_unmon = s.client._execute_plan_request_with_metadata()
                modes_by_op[req_unmon.operation_id] = "fail"
                with self.assertRaises(RuntimeError):
                    s.client._execute(req_unmon, {})
                mock_classify.assert_not_called()
                mock_link.assert_called_once_with(req_unmon.operation_id)

                for eager_sql in (
                    "INSERT INTO test_table_2 VALUES (1)",
                    "INSERT INTO dst SELECT * FROM src",
                    "CREATE TABLE dst AS SELECT * FROM src",
                    "WITH cte AS (SELECT 1) INSERT INTO dst SELECT * FROM cte",
                ):
                    mock_link.reset_mock()
                    eager_unmon = s.client._execute_plan_request_with_metadata()
                    eager_unmon.plan.command.sql_command.input.sql.query = (
                        eager_sql
                    )
                    self.assertEqual(
                        s.client._execute(eager_unmon, {}), "exec-ok"
                    )
                    mock_link.assert_called_once_with(eager_unmon.operation_id)

                mock_link.reset_mock()
                lazy_unmon = s.client._execute_plan_request_with_metadata()
                lazy_unmon.plan.command.sql_command.input.sql.query = (
                    "-- comment\nSELECT * FROM tbl"
                )
                self.assertEqual(s.client._execute(lazy_unmon, {}), "exec-ok")
                mock_link.assert_not_called()

    def test_iterator_closed_before_next_and_closed_mid_stream(self):
        self._patch_session_metadata()
        created_pollers: List[_FakePoller] = []
        fake_mod = types.ModuleType(_cell_monitoring._CELL_MONITOR_EXTENSION)
        fake_mod.create_session_poller = lambda client, **kw: (  # type: ignore[attr-defined]
            created_pollers.append(_FakePoller(client, **kw))
            or created_pollers[-1]
        )
        inner_closed: List[str] = []

        mutate_ops: set[str] = set()

        def _fake_stream(req, *a, **kw):
            op_id = req.operation_id
            if op_id in mutate_ops:
                req.operation_id = "mutated-stream-id"
            try:
                yield "row-1"
                yield "row-2"
            finally:
                inner_closed.append(op_id)

        with (
            mock.patch.dict(
                sys.modules,
                {_cell_monitoring._CELL_MONITOR_EXTENSION: fake_mod},
            ),
            mock.patch(
                "pyspark.sql.connect.client.core.SparkConnectClient._execute_and_fetch_as_iterator",
                side_effect=_fake_stream,
            ),
        ):
            s = self._create_local_session()
            self.addCleanup(s._close_client)

            # 1. Closed / dropped before first next() -> never began or leaked
            req_drop = s.client._execute_plan_request_with_metadata()
            it_drop = s.client._execute_and_fetch_as_iterator(req_drop, {})
            it_drop.close()
            self.assertEqual(created_pollers, [])
            self.assertEqual(inner_closed, [])

            # 2. Lazy SQL iterator skips monitoring; eager DML monitors and unmonitored gates link
            req_lazy = s.client._execute_plan_request_with_metadata()
            req_lazy.plan.command.sql_command.input.sql.query = "SELECT 1"
            with mock.patch.object(s, "_display_operation_link") as mock_link:
                self.assertEqual(
                    list(s.client._execute_and_fetch_as_iterator(req_lazy, {})),
                    ["row-1", "row-2"],
                )
                mock_link.assert_not_called()
            self.assertEqual(created_pollers, [])

            req_dml = s.client._execute_plan_request_with_metadata()
            req_dml.plan.command.sql_command.input.sql.query = (
                "INSERT INTO test_table_2 VALUES (1)"
            )
            orig_dml_id = req_dml.operation_id
            mutate_ops.add(orig_dml_id)
            self.assertEqual(
                list(s.client._execute_and_fetch_as_iterator(req_dml, {})),
                ["row-1", "row-2"],
            )
            poller = created_pollers[0]
            self.assertEqual(poller.begun, [orig_dml_id])
            self.assertEqual(poller.finished, [(orig_dml_id, "SUCCEEDED")])
            self.assertEqual(poller.active_ops, set())

            with mock.patch.object(s, "_display_operation_link") as mock_link:
                poller.is_supported = False
                req_unmon_lazy = s.client._execute_plan_request_with_metadata()
                req_unmon_lazy.plan.command.sql_command.input.sql.query = (
                    "SELECT 1"
                )
                self.assertEqual(
                    list(
                        s.client._execute_and_fetch_as_iterator(
                            req_unmon_lazy, {}
                        )
                    ),
                    ["row-1", "row-2"],
                )
                mock_link.assert_not_called()

                req_unmon_dml = s.client._execute_plan_request_with_metadata()
                req_unmon_dml.plan.command.sql_command.input.sql.query = (
                    "INSERT INTO dst SELECT * FROM src"
                )
                self.assertEqual(
                    list(
                        s.client._execute_and_fetch_as_iterator(
                            req_unmon_dml, {}
                        )
                    ),
                    ["row-1", "row-2"],
                )
                mock_link.assert_called_once_with(req_unmon_dml.operation_id)

            poller.is_supported = True

            # 3. Closed mid-stream -> closes inner generator and reports CANCELLED
            req_mid = s.client._execute_plan_request_with_metadata()
            it_mid = s.client._execute_and_fetch_as_iterator(req_mid, {})
            self.assertEqual(next(it_mid), "row-1")
            self.assertIn(req_mid.operation_id, poller.active_ops)
            it_mid.close()
            self.assertIn(req_mid.operation_id, inner_closed)
            self.assertEqual(
                poller.finished[-1], (req_mid.operation_id, "CANCELLED")
            )
            self.assertEqual(poller.active_ops, set())

            # 4. Missing bridge still gates operation link on lazy SQL
            s._cell_monitor_bridge = None
            with mock.patch.object(s, "_display_operation_link") as mock_link:
                req_no_bridge_lazy = (
                    s.client._execute_plan_request_with_metadata()
                )
                req_no_bridge_lazy.plan.command.sql_command.input.sql.query = (
                    "SELECT 1"
                )
                self.assertEqual(
                    list(
                        s.client._execute_and_fetch_as_iterator(
                            req_no_bridge_lazy, {}
                        )
                    ),
                    ["row-1", "row-2"],
                )
                mock_link.assert_not_called()

                req_no_bridge_dml = (
                    s.client._execute_plan_request_with_metadata()
                )
                req_no_bridge_dml.plan.command.sql_command.input.sql.query = (
                    "INSERT INTO test_table_2 VALUES (1)"
                )
                self.assertEqual(
                    list(
                        s.client._execute_and_fetch_as_iterator(
                            req_no_bridge_dml, {}
                        )
                    ),
                    ["row-1", "row-2"],
                )
                mock_link.assert_called_once_with(
                    req_no_bridge_dml.operation_id
                )

    def test_progress_handler_suppression_done_guard_and_resumption(self):
        self._patch_session_metadata()
        created_pollers: List[_FakePoller] = []
        fake_mod = types.ModuleType(_cell_monitoring._CELL_MONITOR_EXTENSION)
        fake_mod.create_session_poller = lambda client, **kw: (  # type: ignore[attr-defined]
            created_pollers.append(_FakePoller(client, **kw))
            or created_pollers[-1]
        )

        bars: List[Any] = []

        def _make_bar(**kw):
            bar = mock.MagicMock(n=0, total=kw["total"])
            bars.append(bar)
            return bar

        ManagedSparkSession._set_tqdm_factory(_make_bar)
        self.addCleanup(ManagedSparkSession._set_tqdm_factory, None)

        with (
            mock.patch.dict(
                sys.modules,
                {_cell_monitoring._CELL_MONITOR_EXTENSION: fake_mod},
            ),
            mock.patch.dict(
                "os.environ", {"MANAGED_SPARK_CONNECT_FORCE_PROGRESS_BAR": "1"}
            ),
        ):
            s = self._create_local_session()
            self.addCleanup(s._close_client)
            self.addCleanup(s._close_progress_bar, "op-p")
            self.assertTrue(s._cell_monitor_bridge.begin_operation("op-p"))
            poller = created_pollers[0]
            handler = s.client._progress_handlers[-1]

            # 1. Start unmonitored/unsuppressed so tqdm bar opens
            poller.is_supported = False
            handler([StageInfo(1, 4, 1, 0, False)], 1, "op-p", False)
            self.assertEqual(len(bars), 1)
            self.assertFalse(bars[0].close.called)
            self.assertEqual(poller.spark_tasks_seen, ["op-p"])

            # 2. Suppression turns True -> open tqdm bar closes immediately
            poller.is_supported = True
            handler([StageInfo(1, 4, 2, 0, False)], 1, "op-p", False)
            bars[0].close.assert_called_once()
            self.assertEqual(len(poller.spark_tasks_seen), 2)

            # 3. done=True does NOT record note_spark_tasks_seen after finish
            handler([StageInfo(1, 4, 4, 0, True)], 0, "op-p", True)
            self.assertEqual(len(poller.spark_tasks_seen), 2)

            # 4. When fallback flips suppression to False, tqdm resumes cleanly
            poller.is_supported = False
            handler([StageInfo(1, 4, 3, 0, False)], 1, "op-p", False)
            self.assertEqual(len(bars), 2)
            handler([StageInfo(1, 4, 4, 0, True)], 0, "op-p", True)
            bars[1].close.assert_called_once()

    def _setup_fake_cellmonitor_shell(self):
        from IPython.core.interactiveshell import InteractiveShell
        from google.cloud.managed_spark_connect import _ipython

        fake_ext = types.ModuleType(_cell_monitoring._CELL_MONITOR_EXTENSION)
        loaded: List[Any] = []
        unloaded: List[Any] = []
        poller_created: List[Any] = []

        def _load_ext(ip):
            loaded.append(ip)

            def cellmonitor(line=""):
                return line

            # Match the real package where register_cellmonitor_magic lives on
            # managed_spark_cell_monitoring rather than .spark_connect.
            cellmonitor.__module__ = "managed_spark_cell_monitoring"
            ip.register_magic_function(
                cellmonitor, magic_kind="line", magic_name="cellmonitor"
            )

        def _unload_ext(ip):
            unloaded.append(ip)

        fake_ext.load_ipython_extension = _load_ext  # type: ignore[attr-defined]
        fake_ext.unload_ipython_extension = _unload_ext  # type: ignore[attr-defined]
        fake_ext.create_session_poller = lambda client, **kw: (  # type: ignore[attr-defined]
            poller_created.append(client) or _FakePoller(client, **kw)
        )
        fake_ext.__spec__ = types.SimpleNamespace(  # type: ignore[attr-defined]
            name=fake_ext.__name__, _initializing=False
        )

        ip = InteractiveShell.instance()
        self.addCleanup(InteractiveShell.clear_instance)
        self.addCleanup(_ipython._SHELL_STATES.clear)
        _ipython._SHELL_STATES.clear()
        ip.magics_manager.magics.get("line", {}).pop("cellmonitor", None)
        ip.extension_manager.loaded.discard(
            _cell_monitoring._CELL_MONITOR_EXTENSION
        )
        return ip, fake_ext, loaded, unloaded, poller_created

    @staticmethod
    def _patch_cellmonitor_env(ip, fake_ext, stdout_buf):
        return (
            mock.patch.dict(
                sys.modules,
                {
                    "managed_spark_cell_monitoring": types.ModuleType(
                        "managed_spark_cell_monitoring"
                    ),
                    _cell_monitoring._CELL_MONITOR_EXTENSION: fake_ext,
                    "google.colabsqlviz": None,
                    "google.cloud.managed_spark_magics": None,
                },
            ),
            mock.patch("IPython.get_ipython", return_value=ip),
            mock.patch("sys.stdout", stdout_buf),
        )

    def test_ipython_extras_loads_and_unloads_cellmonitor_extension(self):
        from google.cloud.managed_spark_connect import _ipython

        ip, fake_ext, loaded, unloaded, poller_created = (
            self._setup_fake_cellmonitor_shell()
        )
        stdout_buf = io.StringIO()
        p_mods, p_get_ip, p_stdout = self._patch_cellmonitor_env(
            ip, fake_ext, stdout_buf
        )
        with p_mods, p_get_ip, p_stdout:
            _ipython._init_extras()
            self.assertEqual(loaded, [ip])
            self.assertIn("%cellmonitor", stdout_buf.getvalue())
            self.assertIn("cellmonitor", ip.magics_manager.magics["line"])

            _ipython._get_or_create_config(ip).enable_extras = False
            self.assertEqual(unloaded, [ip])
            self.assertNotIn("cellmonitor", ip.magics_manager.magics["line"])

            # Even though the module stays in sys.modules, a new bridge stays idle.
            bridge = _cell_monitoring.SessionCellMonitorBridge(mock.MagicMock())
            self.assertFalse(bridge.begin_operation("op-after-disable"))
            self.assertEqual(poller_created, [])

            # Re-enabling extras reloads the extension and restores %cellmonitor.
            _ipython._get_or_create_config(ip).enable_extras = True
            self.assertEqual(loaded, [ip, ip])
            self.assertIn("cellmonitor", ip.magics_manager.magics["line"])

    def test_ipython_extras_loads_hooks_when_cellmonitor_magic_preexists(self):
        from google.cloud.managed_spark_connect import _ipython

        ip, fake_ext, loaded, unloaded, _ = self._setup_fake_cellmonitor_shell()

        def preexisting_cellmonitor(line=""):
            return f"classic:{line}"

        ip.register_magic_function(
            preexisting_cellmonitor, magic_kind="line", magic_name="cellmonitor"
        )
        registered_fn = ip.magics_manager.magics["line"]["cellmonitor"]

        stdout_buf = io.StringIO()
        p_mods, p_get_ip, p_stdout = self._patch_cellmonitor_env(
            ip, fake_ext, stdout_buf
        )
        with p_mods, p_get_ip, p_stdout:
            _ipython._init_extras()
            # Extension still loads to attach hooks, while preserving the magic.
            self.assertEqual(loaded, [ip])
            self.assertNotIn("%cellmonitor", stdout_buf.getvalue())
            self.assertIs(
                ip.magics_manager.magics["line"]["cellmonitor"], registered_fn
            )

            _ipython._get_or_create_config(ip).enable_extras = False
            self.assertEqual(unloaded, [ip])
            self.assertIs(
                ip.magics_manager.magics["line"]["cellmonitor"], registered_fn
            )

            _ipython._get_or_create_config(ip).enable_extras = True
            self.assertEqual(loaded, [ip, ip])
            self.assertIs(
                ip.magics_manager.magics["line"]["cellmonitor"], registered_fn
            )

    def test_ipython_extras_reloads_after_user_overwrites_cellmonitor_magic(
        self,
    ):
        from google.cloud.managed_spark_connect import _ipython

        ip, fake_ext, loaded, unloaded, _ = self._setup_fake_cellmonitor_shell()
        stdout_buf = io.StringIO()
        p_mods, p_get_ip, p_stdout = self._patch_cellmonitor_env(
            ip, fake_ext, stdout_buf
        )
        with p_mods, p_get_ip, p_stdout:
            _ipython._init_extras()
            self.assertEqual(loaded, [ip])

            def custom_cellmonitor(line=""):
                return f"custom:{line}"

            ip.register_magic_function(
                custom_cellmonitor, magic_kind="line", magic_name="cellmonitor"
            )
            custom_fn = ip.magics_manager.magics["line"]["cellmonitor"]

            _ipython._get_or_create_config(ip).enable_extras = False
            self.assertEqual(unloaded, [ip])
            self.assertIs(
                ip.magics_manager.magics["line"]["cellmonitor"], custom_fn
            )

            _ipython._get_or_create_config(ip).enable_extras = True
            self.assertEqual(loaded, [ip, ip])
            self.assertIs(
                ip.magics_manager.magics["line"]["cellmonitor"], custom_fn
            )

    def test_ipython_extras_preserves_preloaded_cellmonitor_extension(self):
        from google.cloud.managed_spark_connect import _ipython

        ip, fake_ext, loaded, unloaded, poller_created = (
            self._setup_fake_cellmonitor_shell()
        )
        stdout_buf = io.StringIO()
        p_mods, p_get_ip, p_stdout = self._patch_cellmonitor_env(
            ip, fake_ext, stdout_buf
        )
        with p_mods, p_get_ip, p_stdout:
            ip.extension_manager.load_extension(
                _cell_monitoring._CELL_MONITOR_EXTENSION
            )
            self.assertEqual(loaded, [ip])

            _ipython._init_extras()
            self.assertEqual(loaded, [ip])
            self.assertNotIn("%cellmonitor", stdout_buf.getvalue())

            _ipython._get_or_create_config(ip).enable_extras = False
            self.assertEqual(unloaded, [])
            self.assertIn(
                _cell_monitoring._CELL_MONITOR_EXTENSION,
                ip.extension_manager.loaded,
            )
            self.assertIn("cellmonitor", ip.magics_manager.magics["line"])

            client = mock.MagicMock()
            bridge = _cell_monitoring.SessionCellMonitorBridge(client)
            self.assertTrue(bridge.begin_operation("op-preloaded"))
            self.assertEqual(poller_created, [client])


class _QueryAwarePoller(_FakePoller):

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.begun_queries: List[tuple[str, Any]] = []

    def begin_operation(self, operation_id: str, *, query: Any = None) -> bool:
        if not super().begin_operation(operation_id):
            return False
        self.begun_queries.append((operation_id, query))
        return True


class TestExtractOperationQueryAndForwarding(unittest.TestCase):

    def _req_with_root(
        self, rel: relations_pb2.Relation
    ) -> base_pb2.ExecutePlanRequest:
        return base_pb2.ExecutePlanRequest(plan=base_pb2.Plan(root=rel))

    def _req_with_cmd(
        self, cmd: commands_pb2.Command
    ) -> base_pb2.ExecutePlanRequest:
        return base_pb2.ExecutePlanRequest(plan=base_pb2.Plan(command=cmd))

    def test_sql_command_pyspark4_and_legacy(self):
        req_v4 = self._req_with_cmd(
            commands_pb2.Command(
                sql_command=commands_pb2.SqlCommand(
                    input=relations_pb2.Relation(
                        sql=relations_pb2.SQL(query="INSERT INTO t VALUES (1)")
                    ),
                    sql="LEGACY IGNORED",
                )
            )
        )
        self.assertEqual(
            _cell_monitoring.extract_operation_query(req_v4),
            "INSERT INTO t VALUES (1)",
        )

        req_v35 = self._req_with_cmd(
            commands_pb2.Command(
                sql_command=commands_pb2.SqlCommand(
                    sql="CREATE TABLE t AS SELECT 1"
                )
            )
        )
        self.assertEqual(
            _cell_monitoring.extract_operation_query(req_v35),
            "CREATE TABLE t AS SELECT 1",
        )

    def test_relation_sql_direct_and_wrapped(self):
        sql_rel = relations_pb2.Relation(
            sql=relations_pb2.SQL(query="SELECT * FROM orders")
        )
        self.assertEqual(
            _cell_monitoring.extract_operation_query(
                self._req_with_root(sql_rel)
            ),
            "SELECT * FROM orders",
        )

        show_rel = relations_pb2.Relation(
            show_string=relations_pb2.ShowString(input=sql_rel)
        )
        self.assertEqual(
            _cell_monitoring.extract_operation_query(
                self._req_with_root(show_rel)
            ),
            "SELECT * FROM orders",
        )

        limit_rel = relations_pb2.Relation(
            limit=relations_pb2.Limit(input=sql_rel, limit=10)
        )
        self.assertEqual(
            _cell_monitoring.extract_operation_query(
                self._req_with_root(limit_rel)
            ),
            "SELECT * FROM orders",
        )

        # %%sparksql HTML display pattern (`df.toDF('_c0', '_c1').selectExpr(...).limit(21)`)
        # still unwraps cleanly to the underlying SQL query.
        sparksql_html_rel = relations_pb2.Relation(
            limit=relations_pb2.Limit(
                limit=21,
                input=relations_pb2.Relation(
                    project=relations_pb2.Project(
                        input=relations_pb2.Relation(
                            to_df=relations_pb2.ToDF(
                                input=sql_rel, column_names=["_c0", "_c1"]
                            )
                        )
                    )
                ),
            )
        )
        self.assertEqual(
            _cell_monitoring.extract_operation_query(
                self._req_with_root(sparksql_html_rel)
            ),
            "SELECT * FROM orders",
        )

        # Genuine PySpark transforms chained onto spark.sql(...) stay visibly
        # distinguished as `sql(...).<ops>()` rather than masquerading as raw SQL.
        count_expr = expressions_pb2.Expression(
            unresolved_function=expressions_pb2.Expression.UnresolvedFunction(
                function_name="count"
            )
        )
        sum_expr = expressions_pb2.Expression(
            unresolved_function=expressions_pb2.Expression.UnresolvedFunction(
                function_name="sum"
            )
        )
        sql_count_rel = relations_pb2.Relation(
            aggregate=relations_pb2.Aggregate(
                input=relations_pb2.Relation(
                    filter=relations_pb2.Filter(input=sql_rel)
                ),
                aggregate_expressions=[count_expr],
            )
        )
        self.assertEqual(
            _cell_monitoring.extract_operation_query(
                self._req_with_root(sql_count_rel)
            ),
            "sql(SELECT * FROM orders).filter().count()",
        )

        sql_select_rel = relations_pb2.Relation(
            show_string=relations_pb2.ShowString(
                input=relations_pb2.Relation(
                    project=relations_pb2.Project(input=sql_rel)
                )
            )
        )
        self.assertEqual(
            _cell_monitoring.extract_operation_query(
                self._req_with_root(sql_select_rel)
            ),
            "sql(SELECT * FROM orders).select().show()",
        )

        sql_agg_rel = relations_pb2.Relation(
            aggregate=relations_pb2.Aggregate(
                input=sql_rel,
                aggregate_expressions=[sum_expr],
            )
        )
        self.assertEqual(
            _cell_monitoring.extract_operation_query(
                self._req_with_root(sql_agg_rel)
            ),
            "sql(SELECT * FROM orders).agg()",
        )

    def test_multiline_dedent_strip_and_length_cap(self):
        raw = """
            SELECT id, name
            FROM users
            WHERE active = true
        """
        req = self._req_with_root(
            relations_pb2.Relation(sql=relations_pb2.SQL(query=raw))
        )
        self.assertEqual(
            _cell_monitoring.extract_operation_query(req),
            "SELECT id, name\nFROM users\nWHERE active = true",
        )

        long_sql = "SELECT " + "a" * 2500
        req_long = self._req_with_root(
            relations_pb2.Relation(sql=relations_pb2.SQL(query=long_sql))
        )
        extracted = _cell_monitoring.extract_operation_query(req_long)
        assert extracted is not None
        self.assertLessEqual(len(extracted), 2000)
        self.assertTrue(extracted.endswith("..."))
        self.assertTrue(extracted.startswith("SELECT aaa"))

    def test_pure_dataframe_plans_and_duplicate_collapsing(self):
        orders = relations_pb2.Relation(
            read=relations_pb2.Read(
                named_table=relations_pb2.Read.NamedTable(
                    unparsed_identifier="db.orders"
                )
            )
        )
        chain = relations_pb2.Relation(
            show_string=relations_pb2.ShowString(
                input=relations_pb2.Relation(
                    aggregate=relations_pb2.Aggregate(
                        input=relations_pb2.Relation(
                            filter=relations_pb2.Filter(input=orders)
                        )
                    )
                )
            )
        )
        self.assertEqual(
            _cell_monitoring.extract_operation_query(
                self._req_with_root(chain)
            ),
            "table(db.orders).filter().groupBy().show()",
        )

        ds = relations_pb2.Relation(
            read=relations_pb2.Read(
                data_source=relations_pb2.Read.DataSource(
                    format="parquet", paths=["gs://bucket/data"]
                )
            )
        )
        users = relations_pb2.Relation(
            read=relations_pb2.Read(
                named_table=relations_pb2.Read.NamedTable(
                    unparsed_identifier="users"
                )
            )
        )
        joined = relations_pb2.Relation(
            show_string=relations_pb2.ShowString(
                input=relations_pb2.Relation(
                    aggregate=relations_pb2.Aggregate(
                        input=relations_pb2.Relation(
                            join=relations_pb2.Join(left=ds, right=users)
                        )
                    )
                )
            )
        )
        self.assertEqual(
            _cell_monitoring.extract_operation_query(
                self._req_with_root(joined)
            ),
            "read.parquet(gs://bucket/data).join(table(users)).groupBy().show()",
        )

        rng = relations_pb2.Relation(
            show_string=relations_pb2.ShowString(
                input=relations_pb2.Relation(
                    aggregate=relations_pb2.Aggregate(
                        input=relations_pb2.Relation(
                            range=relations_pb2.Range(start=0, end=1000, step=1)
                        )
                    )
                )
            )
        )
        self.assertEqual(
            _cell_monitoring.extract_operation_query(self._req_with_root(rng)),
            "range(0, 1000).groupBy().show()",
        )

        local_df = relations_pb2.Relation(
            show_string=relations_pb2.ShowString(
                input=relations_pb2.Relation(
                    sort=relations_pb2.Sort(
                        input=relations_pb2.Relation(
                            project=relations_pb2.Project(
                                input=relations_pb2.Relation(
                                    filter=relations_pb2.Filter(
                                        input=relations_pb2.Relation(
                                            local_relation=relations_pb2.LocalRelation()
                                        )
                                    )
                                )
                            )
                        )
                    )
                )
            )
        )
        self.assertEqual(
            _cell_monitoring.extract_operation_query(
                self._req_with_root(local_df)
            ),
            "createDataFrame().filter().select().orderBy().show()",
        )

        # Consecutive duplicate transformations collapse into one.
        dup_cols = relations_pb2.Relation(
            show_string=relations_pb2.ShowString(
                input=relations_pb2.Relation(
                    with_columns=relations_pb2.WithColumns(
                        input=relations_pb2.Relation(
                            with_columns=relations_pb2.WithColumns(input=orders)
                        )
                    )
                )
            )
        )
        self.assertEqual(
            _cell_monitoring.extract_operation_query(
                self._req_with_root(dup_cols)
            ),
            "table(db.orders).withColumn().show()",
        )

        # SetOp (union / intersect / except) and Catalog and CoGroupMap.
        union_rel = relations_pb2.Relation(
            set_op=relations_pb2.SetOperation(
                left_input=orders,
                right_input=users,
                set_op_type=relations_pb2.SetOperation.SET_OP_TYPE_UNION,
            )
        )
        self.assertEqual(
            _cell_monitoring.extract_operation_query(
                self._req_with_root(union_rel)
            ),
            "table(db.orders).union(table(users))",
        )

        cogroup_rel = relations_pb2.Relation(
            co_group_map=relations_pb2.CoGroupMap(input=orders, other=users)
        )
        self.assertEqual(
            _cell_monitoring.extract_operation_query(
                self._req_with_root(cogroup_rel)
            ),
            "table(db.orders).cogroup(table(users))",
        )

        cat_req = base_pb2.ExecutePlanRequest()
        cat_req.plan.root.catalog.list_tables.SetInParent()
        self.assertEqual(
            _cell_monitoring.extract_operation_query(cat_req),
            "catalog.list_tables()",
        )

    def test_write_and_other_commands(self):
        sql_input = relations_pb2.Relation(
            sql=relations_pb2.SQL(query="SELECT * FROM src")
        )
        df_input = relations_pb2.Relation(
            filter=relations_pb2.Filter(
                input=relations_pb2.Relation(
                    read=relations_pb2.Read(
                        named_table=relations_pb2.Read.NamedTable(
                            unparsed_identifier="src"
                        )
                    )
                )
            )
        )

        # WriteOperation: table + SQL input
        wo_table_sql = self._req_with_cmd(
            commands_pb2.Command(
                write_operation=commands_pb2.WriteOperation(
                    input=sql_input,
                    table=commands_pb2.WriteOperation.SaveTable(
                        table_name="db.dst"
                    ),
                )
            )
        )
        self.assertEqual(
            _cell_monitoring.extract_operation_query(wo_table_sql),
            "saveAsTable(db.dst): SELECT * FROM src",
        )

        # WriteOperation: path + format + DataFrame input
        wo_path_df = self._req_with_cmd(
            commands_pb2.Command(
                write_operation=commands_pb2.WriteOperation(
                    input=df_input,
                    source="parquet",
                    path="gs://bucket/out",
                )
            )
        )
        self.assertEqual(
            _cell_monitoring.extract_operation_query(wo_path_df),
            "table(src).filter().write.parquet(gs://bucket/out)",
        )

        # WriteOperationV2: DataFrame input & SQL input
        wo2_df = self._req_with_cmd(
            commands_pb2.Command(
                write_operation_v2=commands_pb2.WriteOperationV2(
                    input=df_input, table_name="cat.db.tbl"
                )
            )
        )
        self.assertEqual(
            _cell_monitoring.extract_operation_query(wo2_df),
            "table(src).filter().writeTo(cat.db.tbl)",
        )

        wo2_sql = self._req_with_cmd(
            commands_pb2.Command(
                write_operation_v2=commands_pb2.WriteOperationV2(
                    input=sql_input, table_name="cat.db.tbl"
                )
            )
        )
        self.assertEqual(
            _cell_monitoring.extract_operation_query(wo2_sql),
            "writeTo(cat.db.tbl): SELECT * FROM src",
        )

        # CreateDataFrameView (temp and global)
        view_temp = self._req_with_cmd(
            commands_pb2.Command(
                create_dataframe_view=commands_pb2.CreateDataFrameViewCommand(
                    name="v_local", is_global=False
                )
            )
        )
        self.assertEqual(
            _cell_monitoring.extract_operation_query(view_temp),
            "createTempView(v_local)",
        )

        view_global = self._req_with_cmd(
            commands_pb2.Command(
                create_dataframe_view=commands_pb2.CreateDataFrameViewCommand(
                    name="v_global", is_global=True
                )
            )
        )
        self.assertEqual(
            _cell_monitoring.extract_operation_query(view_global),
            "createGlobalTempView(v_global)",
        )

        # WriteStreamOperationStart
        ws_req = self._req_with_cmd(
            commands_pb2.Command(
                write_stream_operation_start=commands_pb2.WriteStreamOperationStart(
                    table_name="events_sink"
                )
            )
        )
        self.assertEqual(
            _cell_monitoring.extract_operation_query(ws_req),
            "writeStream(events_sink)",
        )

        # MergeIntoTableCommand
        merge_req = self._req_with_cmd(
            commands_pb2.Command(
                merge_into_table_command=commands_pb2.MergeIntoTableCommand(
                    target_table_name="db.target"
                )
            )
        )
        self.assertEqual(
            _cell_monitoring.extract_operation_query(merge_req),
            "MERGE INTO db.target",
        )

        # CheckpointCommand (local & regular)
        cp_local = self._req_with_cmd(
            commands_pb2.Command(
                checkpoint_command=commands_pb2.CheckpointCommand(local=True)
            )
        )
        self.assertEqual(
            _cell_monitoring.extract_operation_query(cp_local),
            "localCheckpoint",
        )
        cp_reg = self._req_with_cmd(
            commands_pb2.Command(
                checkpoint_command=commands_pb2.CheckpointCommand(local=False)
            )
        )
        self.assertEqual(
            _cell_monitoring.extract_operation_query(cp_reg),
            "checkpoint",
        )

        # MlCommand
        ml_req = base_pb2.ExecutePlanRequest()
        ml_req.plan.command.ml_command.fit.SetInParent()
        self.assertEqual(
            _cell_monitoring.extract_operation_query(ml_req),
            "ml.fit",
        )

    def test_empty_none_mock_malformed_and_deep_plan(self):
        self.assertIsNone(_cell_monitoring.extract_operation_query(None))
        self.assertIsNone(
            _cell_monitoring.extract_operation_query(
                base_pb2.ExecutePlanRequest()
            )
        )
        self.assertIsNone(
            _cell_monitoring.extract_operation_query(mock.MagicMock())
        )
        self.assertIsNone(
            _cell_monitoring.extract_operation_query(
                types.SimpleNamespace(plan=types.SimpleNamespace())
            )
        )

        class _ExplodingReq:

            @property
            def plan(self):
                raise RuntimeError("boom")

        self.assertIsNone(
            _cell_monitoring.extract_operation_query(_ExplodingReq())
        )

        # Cyclic/deeply nested relation (>64) terminates cleanly without infinite loop.
        cyclic_rel = types.SimpleNamespace(
            WhichOneof=lambda name: "filter" if name == "rel_type" else None
        )
        cyclic_rel.filter = types.SimpleNamespace(input=cyclic_rel)
        cyclic_plan = types.SimpleNamespace(
            WhichOneof=lambda name: "root" if name == "op_type" else None,
            root=cyclic_rel,
        )
        res = _cell_monitoring.extract_operation_query(
            types.SimpleNamespace(plan=cyclic_plan)
        )
        self.assertEqual(res, "filter()")

    def test_bridge_begin_operation_query_and_legacy_fallback(self):
        # 1. Query-aware poller receives query kwarg.
        aware_pollers: List[_QueryAwarePoller] = []
        fake_mod = types.ModuleType(_cell_monitoring._CELL_MONITOR_EXTENSION)
        fake_mod.create_session_poller = lambda client, **kw: (  # type: ignore[attr-defined]
            aware_pollers.append(_QueryAwarePoller(client, **kw))
            or aware_pollers[-1]
        )
        with mock.patch.dict(
            sys.modules, {_cell_monitoring._CELL_MONITOR_EXTENSION: fake_mod}
        ):
            bridge = _cell_monitoring.SessionCellMonitorBridge(mock.MagicMock())
            self.assertTrue(bridge.begin_operation("op-1", query="SELECT 1"))
            self.assertEqual(
                aware_pollers[0].begun_queries, [("op-1", "SELECT 1")]
            )

        # 2. Legacy 1-arg poller (_FakePoller) falls back gracefully on TypeError.
        legacy_pollers: List[_FakePoller] = []
        fake_mod_legacy = types.ModuleType(
            _cell_monitoring._CELL_MONITOR_EXTENSION
        )
        fake_mod_legacy.create_session_poller = lambda client, **kw: (  # type: ignore[attr-defined]
            legacy_pollers.append(_FakePoller(client, **kw))
            or legacy_pollers[-1]
        )
        with mock.patch.dict(
            sys.modules,
            {_cell_monitoring._CELL_MONITOR_EXTENSION: fake_mod_legacy},
        ):
            bridge_legacy = _cell_monitoring.SessionCellMonitorBridge(
                mock.MagicMock()
            )
            self.assertTrue(
                bridge_legacy.begin_operation("op-2", query="SELECT 2")
            )
            self.assertEqual(legacy_pollers[0].begun, ["op-2"])

        # 3. Unrelated TypeError is NOT silently retried as 1-arg.
        class _BrokenTypeErrorPoller(_FakePoller):

            def begin_operation(self, operation_id: str, *, query=None) -> bool:
                raise TypeError("unrelated internal error")

        fake_mod_err = types.ModuleType(
            _cell_monitoring._CELL_MONITOR_EXTENSION
        )
        fake_mod_err.create_session_poller = (  # type: ignore[attr-defined]
            lambda client, **kw: _BrokenTypeErrorPoller(client, **kw)
        )
        with mock.patch.dict(
            sys.modules,
            {_cell_monitoring._CELL_MONITOR_EXTENSION: fake_mod_err},
        ):
            bridge_err = _cell_monitoring.SessionCellMonitorBridge(
                mock.MagicMock()
            )
            self.assertFalse(
                bridge_err.begin_operation("op-3", query="SELECT 3")
            )

    def test_execute_and_monitored_stream_forward_extracted_query(self):
        created_pollers: List[_QueryAwarePoller] = []
        fake_mod = types.ModuleType(_cell_monitoring._CELL_MONITOR_EXTENSION)
        fake_mod.create_session_poller = lambda client, **kw: (  # type: ignore[attr-defined]
            created_pollers.append(_QueryAwarePoller(client, **kw))
            or created_pollers[-1]
        )

        with (
            mock.patch.dict(
                sys.modules,
                {_cell_monitoring._CELL_MONITOR_EXTENSION: fake_mod},
            ),
            mock.patch(
                "pyspark.sql.connect.session.SparkSession._start_connect_server"
            ),
            mock.patch(
                "pyspark.sql.connect.client.core.SparkConnectClient._execute",
                return_value="ok",
            ),
            mock.patch(
                "pyspark.sql.connect.client.core.SparkConnectClient._execute_and_fetch_as_iterator",
                side_effect=lambda req, *a, **kw: iter(["row-1"]),
            ),
        ):
            session = ManagedSparkSession("sc://localhost:15002")
            session._register_progress_execution_handler()
            self.addCleanup(session._close_client)

            # _execute forwards extracted query
            req_exec = session.client._execute_plan_request_with_metadata()
            req_exec.plan.command.sql_command.input.sql.query = (
                "INSERT INTO dst VALUES (1)"
            )
            self.assertEqual(session.client._execute(req_exec, {}), "ok")

            # _execute_and_fetch_as_iterator forwards extracted query
            req_stream = session.client._execute_plan_request_with_metadata()
            req_stream.plan.root.show_string.input.sql.query = (
                "SELECT * FROM events"
            )
            self.assertEqual(
                list(
                    session.client._execute_and_fetch_as_iterator(
                        req_stream, {}
                    )
                ),
                ["row-1"],
            )

            self.assertEqual(len(created_pollers), 1)
            self.assertEqual(
                created_pollers[0].begun_queries,
                [
                    (req_exec.operation_id, "INSERT INTO dst VALUES (1)"),
                    (req_stream.operation_id, "SELECT * FROM events"),
                ],
            )

    def test_which_oneof_invalid_oneof_name_returns_none(self):
        # Real protobuf raises ValueError for unknown oneof group names.
        self.assertIsNone(
            _cell_monitoring._which_oneof(
                relations_pb2.Relation(), "nonexistent_oneof"
            )
        )
        # Fallback formatting still succeeds if a nested message lacks an expected oneof.
        bad_read = types.SimpleNamespace(
            WhichOneof=lambda _name: (_ for _ in ()).throw(
                ValueError("Protocol message has no oneof.")
            )
        )
        self.assertEqual(
            _cell_monitoring._format_read_relation(bad_read), "read()"
        )


if __name__ == "__main__":
    unittest.main()
