# Copyright 2024 Google LLC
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
import contextlib
import datetime
import os
import uuid
import warnings

from google.api_core.exceptions import (
    BadRequest,
    Forbidden,
    MethodNotImplemented,
    NotFound,
)
from google.cloud.dataproc_v1 import (
    CreateSessionTemplateRequest,
    DeleteSessionRequest,
    DeleteSessionTemplateRequest,
    GetSessionRequest,
    GetSessionTemplateRequest,
    Session,
    SessionTemplate,
    TerminateSessionRequest,
)
from google.cloud.managed_spark_connect import ManagedSparkSession
from google.cloud.managed_spark_connect.exceptions import (
    ManagedSparkConnectException,
)
from pyspark.errors.exceptions import connect as connect_exceptions
from pyspark.sql.types import StringType
import pytest


def test_create_spark_session_with_default_notebook_behavior(
    auth_type, connect_session, session_name, session_controller_client
):
    """Test creating a Spark session with default notebook behavior using auto-detected authentication."""
    get_session_request = GetSessionRequest()
    get_session_request.name = session_name
    session = session_controller_client.get_session(get_session_request)
    assert session.state == Session.State.ACTIVE

    df = connect_session.createDataFrame([(1, "Sarah"), (2, "Maria")]).toDF(
        "id", "name"
    )
    assert str(df) == "DataFrame[id: bigint, name: string]"
    # Qualified, since the default catalog differs between runtimes: runtime
    # 4.0 defaults to a lakehouse catalog with no current namespace.
    table = "spark_catalog.default.FOO"
    connect_session.sql(f"DROP TABLE IF EXISTS {table}")
    connect_session.sql(
        f"CREATE TABLE {table} (bar long, baz long) USING PARQUET"
    )
    try:
        with pytest.raises(connect_exceptions.AnalysisException) as ex:
            connect_session.sql(
                f"CREATE TABLE {table} (bar long, baz long) USING PARQUET"
            )
        assert "[TABLE_OR_VIEW_ALREADY_EXISTS]" in str(ex.value)
    finally:
        connect_session.sql(f"DROP TABLE IF EXISTS {table}")

    assert ManagedSparkSession._active_s8s_session_uuid is not None


def test_reuse_s8s_spark_session(connect_session):
    """Test that Spark sessions can be reused within the same process."""
    assert ManagedSparkSession._active_s8s_session_uuid is not None

    first_session_id = ManagedSparkSession._active_s8s_session_id
    first_session_uuid = ManagedSparkSession._active_s8s_session_uuid

    reused_session = ManagedSparkSession.builder.getOrCreate()
    second_session_id = ManagedSparkSession._active_s8s_session_id
    second_session_uuid = ManagedSparkSession._active_s8s_session_uuid

    assert reused_session is connect_session
    assert first_session_id == second_session_id
    assert first_session_uuid == second_session_uuid
    assert ManagedSparkSession._active_s8s_session_uuid is not None
    assert ManagedSparkSession._active_s8s_session_id is not None


def _find_live_proxy(spark):
    """Unwrap interceptor layers on ``spark`` to locate its local proxy."""
    client = getattr(spark, "client", None) or getattr(spark, "_client", None)
    ch = getattr(client, "_channel", None)
    for _ in range(8):
        if ch is None:
            return None
        if hasattr(ch, "_proxy"):
            return ch._proxy
        ch = getattr(ch, "_channel", None)
    return None


def _recv_http_headers(sock):
    buf = bytearray()
    while b"\r\n\r\n" not in buf:
        chunk = sock.recv(4096)
        if not chunk:
            break
        buf.extend(chunk)
    return bytes(buf)


def test_local_proxy_auth_rejects_unauthenticated_and_reconnects_live(
    connect_session, monkeypatch
):
    """Verify the live session's local proxy enforces HTTP CONNECT auth and
    transparently re-authenticates on reconnect even under hostile proxy env."""
    import socket
    import grpc
    from pyspark.sql.connect import proto
    from pyspark.sql.connect.proto import base_pb2_grpc
    from google.cloud.managed_spark_connect.client import proxy as proxy_mod

    live_proxy = _find_live_proxy(connect_session)
    assert live_proxy is not None, "Expected ProxiedChannel with local proxy"
    port = live_proxy.port

    # 1. Raw HTTP GET is rejected with 405 Method Not Allowed.
    with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
        sock.settimeout(5)
        sock.sendall(b"GET / HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
        assert b"405 Method Not Allowed" in _recv_http_headers(sock)

    # 2. HTTP CONNECT with missing or wrong Proxy-Authorization gets 407.
    for req in (
        (
            f"CONNECT {proxy_mod._HTTP_CONNECT_TARGET} HTTP/1.1\r\n"
            f"Host: {proxy_mod._HTTP_CONNECT_TARGET}\r\n\r\n"
        ).encode("ascii"),
        (
            f"CONNECT {proxy_mod._HTTP_CONNECT_TARGET} HTTP/1.1\r\n"
            "Proxy-Authorization: Basic d3Jvbmc6dG9rZW4=\r\n\r\n"
        ).encode("ascii"),
    ):
        with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
            sock.settimeout(5)
            sock.sendall(req)
            assert b"407 Proxy Authentication Required" in _recv_http_headers(
                sock
            )

    # 3. Direct unauthenticated gRPC channel and wrong-secret HTTP CONNECT gRPC
    # channel are both rejected.
    session_id = ManagedSparkSession._active_s8s_session_uuid
    for extra_opts in (
        [],
        [
            ("grpc.http_connect_server", proxy_mod._HTTP_CONNECT_TARGET),
            (
                "grpc.http_connect_headers",
                "Proxy-Authorization:Basic d3Jvbmc6dG9rZW4=",
            ),
        ],
    ):
        with grpc.insecure_channel(
            f"127.0.0.1:{port}",
            options=[
                ("grpc.enable_http_proxy", 0),
                ("grpc.address_http_proxy_enabled_addresses", ""),
                *extra_opts,
            ],
        ) as bad_ch:
            stub = base_pb2_grpc.SparkConnectServiceStub(bad_ch)
            with pytest.raises(grpc.RpcError) as exc_info:
                stub.Config(
                    proto.ConfigRequest(session_id=session_id), timeout=3
                )
            assert exc_info.value.code() in (
                grpc.StatusCode.UNAVAILABLE,
                grpc.StatusCode.DEADLINE_EXCEEDED,
            )

    # 4. Drop the proxy's active backend WebSocket(s) under hostile local gRPC
    # proxy env vars (routing 127.0.0.1 to a dead proxy while leaving GCP APIs
    # direct) and verify the live authenticated session transparently reconnects
    # and re-authenticates over HTTP CONNECT.
    with monkeypatch.context() as m:
        m.setenv("http_proxy", "http://127.0.0.1:1")
        m.setenv("grpc_proxy", "http://127.0.0.1:1")
        gcp_no_proxy = (
            "googleapis.com,.googleapis.com,"
            "googleusercontent.com,.googleusercontent.com"
        )
        m.setenv("no_proxy", gcp_no_proxy)
        m.setenv("no_grpc_proxy", gcp_no_proxy)
        m.setenv("GRPC_ADDRESS_HTTP_PROXY", "127.0.0.1:1")
        m.setenv("GRPC_ADDRESS_HTTP_PROXY_ENABLED_ADDRESSES", "127.0.0.1/32")
        m.setenv("SPARK_CONNECT_AUTHENTICATE_TOKEN", "unrelated-token")

        with live_proxy._conn_lock:
            backends = list(live_proxy._active_backend_sockets)
        for b in backends:
            b.close_abrupt()

        assert connect_session.range(5).count() == 5


def test_sql_functions(connect_session):
    """Test basic SQL functions like col(), sum(), count(), etc."""
    from pyspark.sql.connect.functions import col, count, sum

    df = connect_session.createDataFrame(
        [(1, "Alice", 100), (2, "Bob", 200), (3, "Charlie", 150)],
        ["id", "name", "amount"],
    )

    result_col = df.select(col("name")).collect()
    assert len(result_col) == 3
    assert result_col[0]["name"] == "Alice"

    sum_result = df.select(sum("amount")).collect()[0][0]
    assert sum_result == 450

    count_result = df.select(count("id")).collect()[0][0]
    assert count_result == 3

    filtered_df = df.where(col("amount") > 150)
    filtered_count = filtered_df.count()
    assert filtered_count == 1

    df_with_calc = df.select(
        col("id"),
        col("name"),
        col("amount"),
        (col("amount") * 0.1).alias("tax"),
    )
    tax_results = df_with_calc.collect()
    assert tax_results[0]["tax"] == 10.0
    assert tax_results[1]["tax"] == 20.0
    assert tax_results[2]["tax"] == 15.0


def test_sql_udf(connect_session):
    """Test SQL UDF registration and usage on remote executors."""
    from pyspark.sql.connect.functions import col, udf

    df = connect_session.createDataFrame(
        [(1, "hello"), (2, "world"), (3, "spark")], ["id", "text"]
    )

    def uppercase_func(text):
        return text.upper() if text else None

    uppercase_udf = udf(uppercase_func, StringType())
    df_with_udf = df.select(
        "id", "text", uppercase_udf(col("text")).alias("upper_text")
    )
    df_result = df_with_udf.collect()

    assert df_result[0]["upper_text"] == "HELLO"
    assert df_result[1]["upper_text"] == "WORLD"


def test_sparksql_magic_with_managed_spark_session(connect_session):
    """Test that %%sparksql works with the active ManagedSparkSession."""
    pytest.importorskip(
        "IPython", reason="IPython not available (install [interactive])"
    )
    pytest.importorskip(
        "sqlparse", reason="sqlparse not available (install [interactive])"
    )

    from IPython.terminal.interactiveshell import TerminalInteractiveShell

    shell = TerminalInteractiveShell.instance()
    try:
        shell.run_line_magic("load_ext", "google.cloud.managed_spark_magics")
        shell.user_ns["factor"] = 5

        shell.run_cell_magic(
            "sparksql",
            "-q result_df",
            """
            SELECT
                10 * :factor as multiplication,
                SQRT(16) as square_root,
                CONCAT('Dataproc', '-', 'Spark') as joined_string
            """,
        )

        assert "result_df" in shell.user_ns
        df = shell.user_ns["result_df"]
        assert df is not None

        data = df.collect()
        assert len(data) == 1
        row = data[0]

        assert row["multiplication"] == 50
        assert row["square_root"] == 4.0
        assert row["joined_string"] == "Dataproc-Spark"
    finally:
        TerminalInteractiveShell.clear_instance()


@pytest.fixture
def session_template_name(
    test_project,
    test_region,
    test_subnetwork_uri,
    session_template_controller_client,
):
    create_session_template_request = CreateSessionTemplateRequest()
    create_session_template_request.parent = (
        f"projects/{test_project}/locations/{test_region}"
    )
    session_template = SessionTemplate()
    session_template.environment_config.execution_config.subnetwork_uri = (
        test_subnetwork_uri
    )
    session_template_name = (
        f"projects/{test_project}/locations/{test_region}/sessionTemplates/"
        f"spark-connect-test-template-{uuid.uuid4().hex[0:12]}"
    )
    session_template.name = session_template_name
    create_session_template_request.session_template = session_template
    session_template_controller_client.create_session_template(
        create_session_template_request
    )
    try:
        get_session_template_request = GetSessionTemplateRequest()
        get_session_template_request.name = session_template_name
        created_template = (
            session_template_controller_client.get_session_template(
                get_session_template_request
            )
        )
        yield created_template.name
    finally:
        delete_session_template_request = DeleteSessionTemplateRequest()
        delete_session_template_request.name = session_template_name
        session_template_controller_client.delete_session_template(
            delete_session_template_request
        )


@pytest.mark.control_plane
def test_create_spark_session_with_session_template_and_user_provided_session_config(
    test_project,
    test_region,
    session_template_name,
    session_controller_client,
    isolated_session_state,
):
    """Test creating a Spark session with a session template and user-provided Dataproc configuration."""
    session_config = Session()
    session_config.environment_config.execution_config.ttl = {"seconds": 64800}
    session_config.session_template = session_template_name
    # Use spark.master=local (single-node mode) and 4-core override (instead of
    # 16) so this control-plane configuration test only provisions a single
    # 4-vCPU driver VM without an executor node pool.
    connect_session = (
        ManagedSparkSession.builder.projectId(test_project)
        .location(test_region)
        .config("spark.executor.cores", "8")
        .sessionConfig(session_config)
        .config("spark.executor.cores", "4")
        .config("spark.master", "local")
        .getOrCreate()
    )
    session_name = (
        f"projects/{test_project}/locations/{test_region}/sessions/"
        f"{ManagedSparkSession._active_s8s_session_id}"
    )

    get_session_request = GetSessionRequest()
    get_session_request.name = session_name
    session = session_controller_client.get_session(get_session_request)

    assert session.state == Session.State.ACTIVE
    assert session.session_template == session_template_name
    assert (
        session.runtime_config.version
        == ManagedSparkSession._DEFAULT_RUNTIME_VERSION
    )
    assert (
        session.environment_config.execution_config.ttl
        == datetime.timedelta(seconds=64800)
    )
    assert (
        session.runtime_config.properties["spark:spark.executor.cores"] == "4"
    )
    assert session.runtime_config.properties["spark:spark.master"] == "local"
    assert ManagedSparkSession._active_s8s_session_uuid is not None

    connect_session.stop()
    session = session_controller_client.get_session(get_session_request)

    assert session.state in [
        Session.State.TERMINATING,
        Session.State.TERMINATED,
    ]
    assert ManagedSparkSession._active_s8s_session_uuid is None


@contextlib.contextmanager
def _temporary_session_template(
    test_project,
    test_region,
    session_template_controller_client,
    *,
    runtime_version="",
    subnetwork_uri="",
    staging_bucket="",
    service_account="",
    single_node=True,
):
    template_id = f"sc-it-tmpl-{uuid.uuid4().hex[:12]}"
    template_name = (
        f"projects/{test_project}/locations/{test_region}/sessionTemplates/"
        f"{template_id}"
    )
    session_template = SessionTemplate(name=template_name)
    if runtime_version:
        session_template.runtime_config.version = runtime_version
    if single_node:
        session_template.runtime_config.properties["spark.master"] = "local"
    exec_cfg = session_template.environment_config.execution_config
    exec_cfg.idle_ttl = {"seconds": 600}
    exec_cfg.ttl = {"seconds": 600}
    if subnetwork_uri:
        exec_cfg.subnetwork_uri = subnetwork_uri
    if staging_bucket:
        exec_cfg.staging_bucket = staging_bucket
    if service_account:
        exec_cfg.service_account = service_account
    create_request = CreateSessionTemplateRequest(
        parent=f"projects/{test_project}/locations/{test_region}",
        session_template=session_template,
    )
    session_template_controller_client.create_session_template(create_request)
    try:
        yield template_id, template_name
    finally:
        delete_request = DeleteSessionTemplateRequest(name=template_name)
        session_template_controller_client.delete_session_template(
            delete_request
        )


def test_runtime_profile_preserves_non_default_supported_version(
    test_project,
    test_region,
    test_subnetwork_uri,
    session_controller_client,
    session_template_controller_client,
    isolated_session_state,
):
    """A 3.0+ Runtime Profile's runtime_config.version is preserved rather than overridden by the client default."""
    target_version = (
        "4.0"
        if ManagedSparkSession._DEFAULT_RUNTIME_VERSION.startswith("3.")
        else "3.0"
    )
    with _temporary_session_template(
        test_project,
        test_region,
        session_template_controller_client,
        runtime_version=target_version,
        subnetwork_uri=test_subnetwork_uri,
    ) as (template_id, template_name):
        connect_session = None
        try:
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always")
                # Pass a bare profile ID to exercise short-name qualification in
                # both GetSessionTemplate and CreateSession.
                connect_session = (
                    ManagedSparkSession.builder.projectId(test_project)
                    .location(test_region)
                    .runtimeProfile(template_id)
                    .config("spark.executor.cores", "4")
                    .config("spark.master", "local")
                    .getOrCreate()
                )
            session_name = (
                f"projects/{test_project}/locations/{test_region}/sessions/"
                f"{ManagedSparkSession._active_s8s_session_id}"
            )
            session = session_controller_client.get_session(
                GetSessionRequest(name=session_name)
            )
            assert session.state == Session.State.ACTIVE
            assert session.session_template == template_name
            assert session.runtime_config.version.startswith(target_version)

            from pyspark.version import __version__ as pyspark_version

            if target_version == "3.0" and pyspark_version.startswith("4.2."):
                assert any(
                    "Managed Spark runtime 3.0 runs Spark 4.0" in str(w.message)
                    for w in caught
                )
            else:
                assert connect_session.range(5).count() == 5
        finally:
            if connect_session is not None:
                connect_session.stop()


def test_runtime_profile_pre_3_0_warns_and_overrides_to_default(
    test_project,
    test_region,
    test_subnetwork_uri,
    session_controller_client,
    session_template_controller_client,
    isolated_session_state,
):
    """A 2.3 Runtime Profile without 2.3-only fields warns and starts on the client default runtime."""
    with _temporary_session_template(
        test_project,
        test_region,
        session_template_controller_client,
        runtime_version="2.3",
        subnetwork_uri=test_subnetwork_uri,
    ) as (_, template_name):
        connect_session = None
        try:
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always")
                connect_session = (
                    ManagedSparkSession.builder.projectId(test_project)
                    .location(test_region)
                    .runtimeProfile(template_name)
                    .config("spark.executor.cores", "4")
                    .config("spark.master", "local")
                    .getOrCreate()
                )
            override_warnings = [
                w for w in caught if "Runtime Profile" in str(w.message)
            ]
            assert len(override_warnings) == 1
            assert "'2.3'" in str(override_warnings[0].message)
            assert "dataproc-spark-connect~=0.9.0" in str(
                override_warnings[0].message
            )

            session_name = (
                f"projects/{test_project}/locations/{test_region}/sessions/"
                f"{ManagedSparkSession._active_s8s_session_id}"
            )
            session = session_controller_client.get_session(
                GetSessionRequest(name=session_name)
            )
            assert session.state == Session.State.ACTIVE
            assert session.runtime_config.version.startswith(
                ManagedSparkSession._DEFAULT_RUNTIME_VERSION
            )
            assert connect_session.range(5).count() == 5
        finally:
            if connect_session is not None:
                connect_session.stop()


@pytest.mark.control_plane
def test_runtime_profile_pre_3_0_with_staging_bucket_appends_override_note_on_error(
    test_project,
    test_region,
    test_subnetwork_uri,
    session_template_controller_client,
    isolated_session_state,
):
    """When overriding a 2.3 Runtime Profile causes CreateSession to reject staging_bucket, the error explains the override."""
    with _temporary_session_template(
        test_project,
        test_region,
        session_template_controller_client,
        runtime_version="2.3",
        subnetwork_uri=test_subnetwork_uri,
        staging_bucket=f"sc-it-staging-{uuid.uuid4().hex[:12]}",
    ) as (_, template_name):
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            with pytest.raises(ManagedSparkConnectException) as exc_info:
                (
                    ManagedSparkSession.builder.projectId(test_project)
                    .location(test_region)
                    .runtimeProfile(template_name)
                    .getOrCreate()
                )

        assert any("Runtime Profile" in str(w.message) for w in caught)
        err = str(exc_info.value)
        assert "staging_bucket" in err
        assert f"Note: Runtime Profile '{template_name}'" in err
        assert "specifies runtime version '2.3'" in err
        assert "dataproc-spark-connect~=0.9.0" in err


@pytest.mark.control_plane
def test_unreadable_pre_3_0_and_unversioned_runtime_profiles_fail_fast(
    test_project,
    test_region,
    test_subnetwork_uri,
    session_controller_client,
    session_template_controller_client,
    isolated_session_state,
    monkeypatch,
):
    """When GetSessionTemplate is unavailable, < 3.0 and unversioned (server-default 2.2) profiles fail fast before waiting for startup."""
    monkeypatch.setattr(
        ManagedSparkSession.Builder,
        "_get_session_template",
        lambda self, name: None,
    )

    for configured_version, expected_resolved_prefix in (
        ("2.3", "2.3"),
        ("", "2.2"),
    ):
        with _temporary_session_template(
            test_project,
            test_region,
            session_template_controller_client,
            runtime_version=configured_version,
            subnetwork_uri=test_subnetwork_uri,
            service_account=os.getenv(
                "MANAGED_SPARK_CONNECT_SERVICE_ACCOUNT", ""
            ),
            single_node=False,
        ) as (_, template_name):
            custom_id = f"sc-it-unreadable-{uuid.uuid4().hex[:8]}"
            session_name = (
                f"projects/{test_project}/locations/{test_region}/sessions/"
                f"{custom_id}"
            )
            with pytest.raises(ManagedSparkConnectException) as exc_info:
                (
                    ManagedSparkSession.builder.projectId(test_project)
                    .location(test_region)
                    .sessionId(custom_id)
                    .runtimeProfile(template_name)
                    .getOrCreate()
                )
            err = str(exc_info.value)
            assert (
                f"resolved to Managed Spark runtime version '{expected_resolved_prefix}"
                in err
            )
            assert ".runtimeVersion('3.0')" in err
            assert "dataproc-spark-connect~=0.9.0" in err

            created = session_controller_client.get_session(
                GetSessionRequest(name=session_name)
            )
            assert created.runtime_config.version.startswith(
                expected_resolved_prefix
            )


@pytest.mark.skip(
    reason="Skipping PyPI package installation test since it's not supported yet"
)
def test_add_artifacts_pypi_package():
    """Test adding PyPI packages as artifacts to a Spark session.

    Note: Skipped in CI due to infrastructure issues with PyPI package installation.
    """
    connect_session = ManagedSparkSession.builder.getOrCreate()
    from pyspark.sql.connect.functions import sum, udf
    from pyspark.sql.types import IntegerType

    def generate_random2(row) -> int:
        import random2 as random

        return row + random.Random().randint(1, 5)

    connect_session.addArtifacts("random2", pypi=True)

    sum_random = (
        connect_session.range(1, 10)
        .withColumn(
            "anotherCol", udf(generate_random2)("id").cast(IntegerType())
        )
        .select(sum("anotherCol"))
        .collect()[0][0]
    )

    assert isinstance(sum_random, int), "Result is not of type int"
    connect_session.stop()


def test_session_reuse_with_custom_id(
    auth_type,
    test_project,
    test_region,
    session_controller_client,
    isolated_session_state,
    create_session_with_fallback,
    get_session_controller_client,
):
    """Test named session lifecycle: create -> reuse -> stop (stays active) -> reattach -> stop(terminate=True)."""
    custom_session_id = f"ml-pipeline-session-{uuid.uuid4().hex[:8]}"
    session_name = None

    try:
        # PHASE 1: Create initial session with custom ID in single-node mode
        spark1 = create_session_with_fallback(
            lambda region: (
                ManagedSparkSession.builder.sessionId(custom_session_id)
                .projectId(test_project)
                .location(region)
                .config("spark.master", "local")
            )
        )
        test_region = ManagedSparkSession._region or test_region
        session_controller_client = get_session_controller_client(test_region)
        session_name = (
            f"projects/{test_project}/locations/{test_region}/sessions/"
            f"{custom_session_id}"
        )

        assert ManagedSparkSession._active_s8s_session_id == custom_session_id
        first_session_uuid = spark1._active_s8s_session_uuid

        df1 = spark1.createDataFrame([(1, "initial")], ["id", "stage"])
        assert df1.count() == 1

        # PHASE 2: Test session reuse while active when _default_session is cleared
        ManagedSparkSession._default_session = None

        spark2 = (
            ManagedSparkSession.builder.sessionId(custom_session_id)
            .projectId(test_project)
            .location(test_region)
            .getOrCreate()
        )

        assert ManagedSparkSession._active_s8s_session_id == custom_session_id
        assert spark2._active_s8s_session_uuid == first_session_uuid

        df2 = spark2.createDataFrame([(2, "reused")], ["id", "stage"])
        assert df2.count() == 1

        # PHASE 3: Default stop() on a named session does NOT terminate on the server
        spark2.stop()
        assert ManagedSparkSession._active_s8s_session_id is None

        get_session_request = GetSessionRequest(name=session_name)
        session = session_controller_client.get_session(get_session_request)
        assert session.state == Session.State.ACTIVE

        # PHASE 4: Reattach to the active server-side session with the same custom ID
        ManagedSparkSession._default_session = None
        ManagedSparkSession._active_s8s_session_id = None
        ManagedSparkSession._active_s8s_session_uuid = None

        spark3 = (
            ManagedSparkSession.builder.sessionId(custom_session_id)
            .projectId(test_project)
            .location(test_region)
            .getOrCreate()
        )

        assert ManagedSparkSession._active_s8s_session_id == custom_session_id
        assert spark3._active_s8s_session_uuid == first_session_uuid

        df3 = spark3.createDataFrame([(3, "recreated")], ["id", "stage"])
        assert df3.count() == 1

        # PHASE 5: stop(terminate=True) terminates the named session on the server
        spark3.stop(terminate=True)
        assert ManagedSparkSession._active_s8s_session_id is None

        session = session_controller_client.get_session(get_session_request)
        assert session.state in [
            Session.State.TERMINATING,
            Session.State.TERMINATED,
        ]
    finally:
        # Ensure the named session is never leaked on the server if an assertion fails mid-test
        if session_name:
            try:
                session = session_controller_client.get_session(
                    GetSessionRequest(name=session_name)
                )
                if session.state in [
                    Session.State.CREATING,
                    Session.State.ACTIVE,
                ]:
                    session_controller_client.terminate_session(
                        TerminateSessionRequest(name=session_name)
                    )
            except Exception:
                pass


def test_serverless_session_termination_and_deletion_lifecycle(
    test_project,
    test_region,
    session_controller_client,
    isolated_session_state,
    create_session_with_fallback,
    get_session_controller_client,
):
    """Test managed session stop(terminate=False), server-side termination recovery, and server-side deletion."""
    first_session_name = None
    second_session_name = None
    try:
        # PHASE 1: Create a managed session (auto-generated ID) in single-node mode
        # and verify stop(terminate=False) leaves the server-side session ACTIVE.
        first_spark = create_session_with_fallback(
            lambda region: (
                ManagedSparkSession.builder.projectId(test_project)
                .location(region)
                .config("spark.master", "local")
            )
        )
        test_region = ManagedSparkSession._region or test_region
        session_controller_client = get_session_controller_client(test_region)
        assert ManagedSparkSession._active_s8s_session_id is not None
        assert ManagedSparkSession._active_session_uses_custom_id is False
        first_session_id = ManagedSparkSession._active_s8s_session_id
        first_session_uuid = ManagedSparkSession._active_s8s_session_uuid
        first_session_name = (
            f"projects/{test_project}/locations/{test_region}/sessions/"
            f"{first_session_id}"
        )

        df = first_spark.createDataFrame([(1, "test")], ["id", "value"])
        assert df.count() == 1

        # Stop client without terminating server
        first_spark.stop(terminate=False)
        assert ManagedSparkSession._active_s8s_session_id is None

        get_first_request = GetSessionRequest(name=first_session_name)
        session = session_controller_client.get_session(get_first_request)
        assert session.state == Session.State.ACTIVE

        # PHASE 2: Re-associate client with first_session, terminate it on the
        # server, and verify getOrCreate() stops the terminated session and creates
        # a replacement session.
        ManagedSparkSession._active_s8s_session_id = first_session_id
        ManagedSparkSession._active_s8s_session_uuid = first_session_uuid

        terminate_request = TerminateSessionRequest(name=first_session_name)
        session_controller_client.terminate_session(terminate_request).result()

        second_spark = (
            ManagedSparkSession.builder.projectId(test_project)
            .location(test_region)
            .config("spark.master", "local")
            .getOrCreate()
        )
        second_session_id = ManagedSparkSession._active_s8s_session_id
        second_session_uuid = ManagedSparkSession._active_s8s_session_uuid
        second_session_name = (
            f"projects/{test_project}/locations/{test_region}/sessions/"
            f"{second_session_id}"
        )

        assert first_session_uuid != second_session_uuid
        assert second_session_uuid is not None
        assert second_session_id is not None

        first_state = session_controller_client.get_session(
            get_first_request
        ).state
        assert first_state in [
            Session.State.TERMINATING,
            Session.State.TERMINATED,
        ]

        get_second_request = GetSessionRequest(name=second_session_name)
        second_state = session_controller_client.get_session(
            get_second_request
        ).state
        assert second_state == Session.State.ACTIVE

        # PHASE 3: Delete the active session on the server and verify stop() cleans
        # up client state without error.
        delete_request = DeleteSessionRequest(name=second_session_name)
        session_controller_client.delete_session(delete_request).result()

        second_spark.stop()
        assert ManagedSparkSession._active_s8s_session_uuid is None
        assert ManagedSparkSession._active_s8s_session_id is None
    finally:
        for name in (first_session_name, second_session_name):
            if name:
                try:
                    session = session_controller_client.get_session(
                        GetSessionRequest(name=name)
                    )
                    if session.state in [
                        Session.State.CREATING,
                        Session.State.ACTIVE,
                    ]:
                        session_controller_client.terminate_session(
                            TerminateSessionRequest(name=name)
                        )
                except Exception:
                    pass


@pytest.mark.control_plane
def test_create_spark_session_with_invalid_project_id(
    test_project, test_region, os_environment, isolated_session_state
):
    """Test that a nonexistent project ID raises a clear ManagedSparkConnectException."""
    invalid_project = f"{test_project}-nonexistent-{uuid.uuid4().hex[:8]}"

    with pytest.raises(ManagedSparkConnectException) as exc_info:
        (
            ManagedSparkSession.builder.projectId(invalid_project)
            .location(test_region)
            .getOrCreate()
        )

    assert isinstance(exc_info.value.__cause__, Forbidden)
    msg = str(exc_info.value)
    assert msg.startswith("Error while creating Managed Spark Session:")
    assert f"Permission denied on resource project {invalid_project}." in msg
    assert "not found" in msg
    assert ManagedSparkSession._active_s8s_session_id is None


@pytest.mark.control_plane
def test_create_spark_session_with_invalid_region(
    test_project, os_environment, isolated_session_state
):
    """Test that an invalid region raises a clear ManagedSparkConnectException."""
    invalid_region = "us-east-4"

    with pytest.raises(ManagedSparkConnectException) as exc_info:
        (
            ManagedSparkSession.builder.projectId(test_project)
            .location(invalid_region)
            .getOrCreate()
        )

    msg = str(exc_info.value)
    custom_endpoint = (
        os.getenv("GOOGLE_CLOUD_DATAPROC_API_ENDPOINT") or ""
    ).strip()
    if custom_endpoint.rstrip("/") == "dataproc.googleapis.com":
        # Global REST endpoint validates the location in Chemist rather than
        # returning an HTTP 404 from a nonexistent regional hostname.
        assert isinstance(exc_info.value.__cause__, Forbidden)
        assert msg.startswith("Error while creating Managed Spark Session:")
        assert invalid_region in msg
    else:
        assert isinstance(
            exc_info.value.__cause__, (MethodNotImplemented, NotFound)
        )
        assert msg == (
            "Error while creating Managed Spark Session: Regional endpoint"
            " 'us-east-4-dataproc.googleapis.com' (derived from location"
            " 'us-east-4') returned HTTP 404; check that 'us-east-4' is a valid"
            " Managed Spark region."
        )
    assert ManagedSparkSession._active_s8s_session_id is None


@pytest.mark.control_plane
def test_create_spark_session_with_invalid_session_template(
    test_project, test_region, os_environment, isolated_session_state
):
    """Test that a nonexistent session template raises a clear ManagedSparkConnectException."""
    template_id = f"nonexistent-template-{uuid.uuid4().hex[:8]}"
    nonexistent_template = (
        f"projects/{test_project}/locations/{test_region}/sessionTemplates/"
        f"{template_id}"
    )
    session_config = Session()
    session_config.session_template = nonexistent_template

    with pytest.raises(ManagedSparkConnectException) as exc_info:
        (
            ManagedSparkSession.builder.projectId(test_project)
            .location(test_region)
            .sessionConfig(session_config)
            .getOrCreate()
        )

    assert isinstance(exc_info.value.__cause__, BadRequest)
    msg = str(exc_info.value)
    assert msg.startswith("Error while creating Managed Spark Session:")
    assert f"'{template_id}' does not exist" in msg
    assert ManagedSparkSession._active_s8s_session_id is None

    bare_template_config = Session()
    bare_template_config.session_template = template_id

    with pytest.raises(ManagedSparkConnectException) as bare_exc_info:
        (
            ManagedSparkSession.builder.projectId(test_project)
            .location(test_region)
            .sessionConfig(bare_template_config)
            .getOrCreate()
        )

    assert isinstance(bare_exc_info.value.__cause__, BadRequest)
    bare_msg = str(bare_exc_info.value)
    assert bare_msg.startswith("Error while creating Managed Spark Session:")
    assert f"'{template_id}' does not exist" in bare_msg
    assert ManagedSparkSession._active_s8s_session_id is None

    mismatched_region_config = Session()
    mismatched_region_config.session_template = (
        f"projects/{test_project}/locations/us-east-4/sessionTemplates/"
        f"{template_id}"
    )

    with pytest.raises(ManagedSparkConnectException) as mismatch_exc_info:
        (
            ManagedSparkSession.builder.projectId(test_project)
            .location(test_region)
            .sessionConfig(mismatched_region_config)
            .getOrCreate()
        )

    assert isinstance(mismatch_exc_info.value.__cause__, BadRequest)
    mismatch_msg = str(mismatch_exc_info.value)
    assert mismatch_msg.startswith(
        "Error while creating Managed Spark Session:"
    )
    assert "us-east-4" in mismatch_msg
    assert ManagedSparkSession._active_s8s_session_id is None
