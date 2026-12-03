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

import datetime
import os
import threading
import time
from unittest import mock

import pytest
from google.api_core.client_options import ClientOptions
from google.api_core.exceptions import (
    NotFound,
    PermissionDenied,
    ServiceUnavailable,
    Unauthenticated,
    Unauthorized,
)
from google.auth import credentials as google_auth_credentials
from google.auth.exceptions import DefaultCredentialsError, RefreshError
from google.cloud.managed_spark_connect import session as session_mod
from google.cloud.managed_spark_connect.client import proxy as proxy_mod
from google.cloud.managed_spark_connect.instrumentation import (
    InMemorySink,
    Instrumentation,
)


@pytest.fixture(autouse=True)
def _reset_caches():
    session_mod.clear_dataproc_caches()
    yield
    session_mod.clear_dataproc_caches()


class _FakeRealCredentials:
    """Minimal stand-in for google.auth.credentials.Credentials with bool .valid."""

    def __init__(self, valid: bool = False, token: str | None = None):
        self.valid = valid
        self.token = token
        self.refresh_calls = []

    def refresh(self, request):
        self.refresh_calls.append(request)
        self.valid = True
        self.token = "refreshed-bearer-token"


class _RealSubclassedCredentials(google_auth_credentials.Credentials):
    """Concrete subclass of google.auth.credentials.Credentials for expiry lifecycle testing."""

    def __init__(self):
        super().__init__()
        self.refresh_calls = []

    def refresh(self, request):
        self.refresh_calls.append(request)
        self.token = f"token-{len(self.refresh_calls)}"
        self.expiry = datetime.datetime.now(datetime.timezone.utc).replace(
            tzinfo=None
        ) + datetime.timedelta(hours=1)


def _set_client_cls(monkeypatch, cls):
    monkeypatch.setattr(session_mod.dataproc_v1, "SessionControllerClient", cls)


def test_get_default_credentials_caches_by_scopes_and_env(monkeypatch):
    calls = []
    fake_creds = _FakeRealCredentials(valid=True, token="tok")

    def fake_default(scopes=None):
        calls.append(tuple(scopes))
        return fake_creds, "proj-1"

    monkeypatch.setattr(proxy_mod.googleauth, "default", fake_default)

    c1, p1 = proxy_mod.get_default_credentials()
    c2, p2 = proxy_mod.get_default_credentials()
    assert c1 is fake_creds and c2 is fake_creds
    assert p1 == "proj-1" and p2 == "proj-1"
    assert calls == [proxy_mod._DEFAULT_SCOPES]

    # Distinct scopes tuple populates a separate cache key.
    custom_scopes = ["https://www.googleapis.com/auth/userinfo.email"]
    proxy_mod.get_default_credentials(scopes=custom_scopes)
    proxy_mod.get_default_credentials(scopes=custom_scopes)
    assert len(calls) == 2

    # Changing GOOGLE_CLOUD_PROJECT invalidates the cache key.
    monkeypatch.setenv("GOOGLE_CLOUD_PROJECT", "other-proj")
    proxy_mod.get_default_credentials()
    assert len(calls) == 3

    # Changing other google.auth.default() environment variables also
    # invalidates the cache key.
    for idx, env_var in enumerate(
        (
            "CLOUDSDK_CONFIG",
            "APPDATA",
            "GCLOUD_PROJECT",
            "DEVSHELL_PROJECT_ID",
        ),
        start=4,
    ):
        monkeypatch.setenv(env_var, f"val-{idx}")
        proxy_mod.get_default_credentials()
        assert len(calls) == idx

    # Clearing caches forces a fresh lookup.
    session_mod.clear_dataproc_caches()
    proxy_mod.get_default_credentials()
    assert len(calls) == 8


def test_get_refreshed_credentials_skips_refresh_when_valid_real_creds(
    monkeypatch,
):
    creds = _FakeRealCredentials(valid=False, token=None)

    def fake_default(scopes=None):
        return creds, "proj"

    monkeypatch.setattr(proxy_mod.googleauth, "default", fake_default)

    req_mod = mock.Mock()
    monkeypatch.setattr(proxy_mod, "googleauthrequests", req_mod)
    inst = Instrumentation([InMemorySink()])

    # First call: valid=False, token=None -> refreshes once and sets valid=True.
    out1 = proxy_mod.get_refreshed_credentials(recorder=inst.recorder)
    assert out1 is creds
    assert creds.valid is True
    assert creds.token == "refreshed-bearer-token"
    assert len(creds.refresh_calls) == 1

    # Second call: valid=True (bool) and token is non-empty -> skips refresh,
    # but still records both auth.default and auth.refresh spans.
    out2 = proxy_mod.get_refreshed_credentials(recorder=inst.recorder)
    assert out2 is creds
    assert len(creds.refresh_calls) == 1

    span_names = [r["name"] for r in inst.records if r["type"] == "span"]
    assert span_names == [
        "auth.default",
        "auth.refresh",
        "auth.default",
        "auth.refresh",
    ]


def test_real_subclassed_credentials_refresh_expiry_lifecycle(monkeypatch):
    creds = _RealSubclassedCredentials()
    monkeypatch.setattr(
        proxy_mod.googleauth, "default", lambda scopes=None: (creds, "proj")
    )
    monkeypatch.setattr(proxy_mod, "googleauthrequests", mock.Mock())

    # 1. Initially unrefreshed -> refreshes once.
    proxy_mod.get_refreshed_credentials()
    assert len(creds.refresh_calls) == 1
    assert creds.token == "token-1"

    # 2. Still valid -> skips refresh.
    proxy_mod.get_refreshed_credentials()
    assert len(creds.refresh_calls) == 1

    # 3. Expire the token -> refreshes again.
    creds.expiry = datetime.datetime.now(datetime.timezone.utc).replace(
        tzinfo=None
    ) - datetime.timedelta(minutes=5)
    proxy_mod.get_refreshed_credentials()
    assert len(creds.refresh_calls) == 2
    assert creds.token == "token-2"

    # 4. Credentials with expiry=None and a non-empty token (e.g. token-only
    # Credentials or UserAccessTokenCredentials after initial refresh) report
    # valid=True and do not re-refresh on every call.
    creds.expiry = None
    proxy_mod.get_refreshed_credentials()
    assert len(creds.refresh_calls) == 2


def test_token_only_and_user_access_token_credentials_with_none_expiry(
    monkeypatch,
):
    class _TokenOnlyCredentials(google_auth_credentials.Credentials):

        def __init__(self, token: str):
            super().__init__()
            self.token = token

        def refresh(self, request):
            raise RuntimeError("Token-only credentials cannot be refreshed")

    token_creds = _TokenOnlyCredentials("ya29.static-token")
    monkeypatch.setattr(
        proxy_mod.googleauth,
        "default",
        lambda scopes=None: (token_creds, "proj"),
    )
    monkeypatch.setattr(proxy_mod, "googleauthrequests", mock.Mock())

    assert proxy_mod.get_refreshed_credentials() is token_creds
    assert proxy_mod.get_refreshed_credentials() is token_creds

    class _UserAccessTokenLikeCredentials(google_auth_credentials.Credentials):

        def __init__(self):
            super().__init__()
            self.refresh_calls = 0

        def refresh(self, request):
            self.refresh_calls += 1
            self.token = f"gcloud-token-{self.refresh_calls}"
            # gcloud CLI ADC leaves expiry as None after refresh.

    session_mod.clear_dataproc_caches()
    gcloud_creds = _UserAccessTokenLikeCredentials()
    monkeypatch.setattr(
        proxy_mod.googleauth,
        "default",
        lambda scopes=None: (gcloud_creds, "proj"),
    )
    assert proxy_mod.get_refreshed_credentials() is gcloud_creds
    assert gcloud_creds.refresh_calls == 1
    assert proxy_mod.get_refreshed_credentials() is gcloud_creds
    assert gcloud_creds.refresh_calls == 1


def test_get_refreshed_credentials_evicts_cache_on_refresh_failure(monkeypatch):
    bad_creds = _FakeRealCredentials(valid=False, token=None)

    def failing_refresh(_request):
        raise RuntimeError("refresh failed")

    bad_creds.refresh = failing_refresh
    monkeypatch.setattr(
        proxy_mod.googleauth, "default", lambda scopes=None: (bad_creds, "proj")
    )
    monkeypatch.setattr(proxy_mod, "googleauthrequests", mock.Mock())

    with pytest.raises(RuntimeError, match="refresh failed"):
        proxy_mod.get_refreshed_credentials()
    assert proxy_mod._CREDENTIALS_CACHE == {}


@pytest.mark.parametrize(
    "valid,token",
    [
        (False, "existing-token"),
        (True, None),
        (True, ""),
    ],
)
def test_get_refreshed_credentials_refreshes_when_invalid_or_missing_token(
    monkeypatch, valid, token
):
    creds = _FakeRealCredentials(valid=valid, token=token)

    def fake_default(scopes=None):
        return creds, "proj"

    monkeypatch.setattr(proxy_mod.googleauth, "default", fake_default)
    monkeypatch.setattr(proxy_mod, "googleauthrequests", mock.Mock())

    proxy_mod.get_refreshed_credentials()
    assert len(creds.refresh_calls) == 1


def test_create_session_controller_client_caches_by_options(
    monkeypatch,
):
    fake_creds = _FakeRealCredentials(valid=True, token="tok")
    default_calls = []

    def fake_default(scopes=None):
        default_calls.append(scopes)
        return fake_creds, "proj"

    created_clients = []

    class FakeClient:

        def __init__(self, client_options=None, credentials=None):
            self.client_options = client_options
            self.credentials = credentials
            created_clients.append(self)

    monkeypatch.setattr(proxy_mod.googleauth, "default", fake_default)
    _set_client_cls(monkeypatch, FakeClient)

    opts_a1 = ClientOptions(api_endpoint="us-central1-dataproc.googleapis.com")
    opts_a2 = ClientOptions(api_endpoint="us-central1-dataproc.googleapis.com")
    opts_b = ClientOptions(api_endpoint="us-east4-dataproc.googleapis.com")
    opts_dict = {"api_endpoint": "us-central1-dataproc.googleapis.com"}
    opts_custom_creds = ClientOptions(
        api_endpoint="us-central1-dataproc.googleapis.com",
        credentials_file="/path/to/key.json",
    )

    c1 = session_mod._create_session_controller_client(client_options=opts_a1)
    c2 = session_mod._create_session_controller_client(client_options=opts_a2)
    c_dict = session_mod._create_session_controller_client(
        client_options=opts_dict
    )
    c3 = session_mod._create_session_controller_client(client_options=opts_b)
    c4 = session_mod._create_session_controller_client(client_options=None)
    c5 = session_mod._create_session_controller_client(
        client_options=opts_custom_creds
    )

    assert c1 is c2
    assert c1 is c_dict
    assert c1 is not c3
    assert c1 is not c4
    assert c1 is not c5
    assert c1.credentials is fake_creds
    assert c3.credentials is fake_creds
    # Custom credentials_file omits shared ADC credentials to avoid DuplicateCredentialArgs.
    assert c5.credentials is None
    assert len(created_clients) == 4
    assert len(default_calls) == 1

    # Changing CLOUDSDK_CONFIG / GCLOUD_PROJECT / DEVSHELL_PROJECT_ID / APPDATA
    # invalidates both the client cache and default credentials cache.
    for env_var in (
        "CLOUDSDK_CONFIG",
        "APPDATA",
        "GCLOUD_PROJECT",
        "DEVSHELL_PROJECT_ID",
    ):
        prev_clients = len(created_clients)
        monkeypatch.setenv(env_var, f"custom-{env_var}")
        c_env = session_mod._create_session_controller_client(
            client_options=opts_a1
        )
        assert len(created_clients) == prev_clients + 1
        assert c_env is created_clients[-1]


def test_thread_safety_under_concurrent_callers(monkeypatch):
    creds = _FakeRealCredentials(valid=False, token=None)
    default_count = 0
    client_count = 0
    counter_lock = threading.Lock()

    def slow_default(scopes=None):
        nonlocal default_count
        time.sleep(0.01)
        with counter_lock:
            default_count += 1
        return creds, "proj"

    class SlowClient:

        def __init__(self, client_options=None, credentials=None):
            nonlocal client_count
            time.sleep(0.01)
            with counter_lock:
                client_count += 1
            self.client_options = client_options
            self.credentials = credentials

    monkeypatch.setattr(proxy_mod.googleauth, "default", slow_default)
    monkeypatch.setattr(proxy_mod, "googleauthrequests", mock.Mock())
    _set_client_cls(monkeypatch, SlowClient)

    barrier = threading.Barrier(16)
    results_client = [None] * 16
    results_creds = [None] * 16
    opts = ClientOptions(api_endpoint="us-east4-dataproc.googleapis.com")

    def worker(idx: int):
        barrier.wait()
        results_creds[idx] = proxy_mod.get_refreshed_credentials()
        results_client[idx] = session_mod._create_session_controller_client(
            client_options=opts
        )

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(16)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=5)

    assert default_count == 1
    assert len(creds.refresh_calls) == 1
    assert client_count == 1
    assert len({id(c) for c in results_client}) == 1
    assert all(c is creds for c in results_creds)


def test_resolve_dataproc_transport_env_and_validation(monkeypatch):
    monkeypatch.delenv(session_mod.DATAPROC_TRANSPORT_ENV, raising=False)
    assert session_mod._resolve_dataproc_transport() == "grpc"

    monkeypatch.setenv(session_mod.DATAPROC_TRANSPORT_ENV, "")
    assert session_mod._resolve_dataproc_transport() == "grpc"

    monkeypatch.setenv(session_mod.DATAPROC_TRANSPORT_ENV, "  REST  ")
    assert session_mod._resolve_dataproc_transport() == "rest"

    monkeypatch.setenv(session_mod.DATAPROC_TRANSPORT_ENV, "http2")
    with pytest.raises(
        ValueError, match="Invalid MANAGED_SPARK_CONNECT_DATAPROC_TRANSPORT"
    ):
        session_mod._resolve_dataproc_transport()


def test_create_session_controller_client_respects_transport_and_caches_separately(
    monkeypatch,
):
    fake_creds = _FakeRealCredentials(valid=True, token="tok")
    monkeypatch.setattr(
        proxy_mod.googleauth, "default", lambda scopes=None: (fake_creds, "p")
    )

    calls = []

    class TransportAwareClient:

        def __init__(self, **kwargs):
            calls.append(kwargs)
            self.kwargs = kwargs

    _set_client_cls(monkeypatch, TransportAwareClient)
    opts = ClientOptions(api_endpoint="dataproc.googleapis.com")

    monkeypatch.delenv(session_mod.DATAPROC_TRANSPORT_ENV, raising=False)
    c_grpc = session_mod._create_session_controller_client(client_options=opts)
    assert "transport" not in c_grpc.kwargs

    monkeypatch.setenv(session_mod.DATAPROC_TRANSPORT_ENV, "rest")
    c_rest = session_mod._create_session_controller_client(client_options=opts)
    assert c_rest.kwargs["transport"] == "rest"
    assert c_rest is not c_grpc
    assert (
        session_mod._create_session_controller_client(client_options=opts)
        is c_rest
    )

    monkeypatch.setenv(session_mod.DATAPROC_TRANSPORT_ENV, "grpc")
    assert (
        session_mod._create_session_controller_client(client_options=opts)
        is c_grpc
    )

    monkeypatch.setenv(session_mod.DATAPROC_TRANSPORT_ENV, "rest")
    opts_cert = ClientOptions(
        api_endpoint="dataproc.googleapis.com",
        client_cert_source=lambda: (b"cert", b"key"),
    )
    c_cert = session_mod._create_session_controller_client(
        client_options=opts_cert
    )
    assert c_cert.kwargs["transport"] == "rest"


def test_builder_dataproc_transport_env_and_empty_endpoint_env(monkeypatch):
    fake_creds = _FakeRealCredentials(valid=True, token="tok")
    monkeypatch.setattr(
        proxy_mod.googleauth, "default", lambda scopes=None: (fake_creds, "p")
    )
    monkeypatch.setenv("GOOGLE_CLOUD_DATAPROC_API_ENDPOINT", "   ")
    monkeypatch.delenv(session_mod.DATAPROC_TRANSPORT_ENV, raising=False)

    session_calls = []
    template_calls = []

    class FakeSessionClient:

        def __init__(self, **kwargs):
            session_calls.append(kwargs)

    class FakeTemplateClient:

        def __init__(self, **kwargs):
            template_calls.append(kwargs)

    _set_client_cls(monkeypatch, FakeSessionClient)
    monkeypatch.setattr(
        session_mod.dataproc_v1,
        "SessionTemplateControllerClient",
        FakeTemplateClient,
    )

    builder = session_mod.ManagedSparkSession.builder.location("us-east4")
    assert (
        builder._client_options.api_endpoint
        == "us-east4-dataproc.googleapis.com"
    )
    _ = builder.session_controller_client
    _ = builder.session_template_controller_client
    assert "transport" not in session_calls[-1]
    assert "transport" not in template_calls[-1]

    monkeypatch.setenv(session_mod.DATAPROC_TRANSPORT_ENV, "rest")
    rest_builder = session_mod.ManagedSparkSession.builder.location("us-east4")
    _ = rest_builder.session_controller_client
    _ = rest_builder.session_template_controller_client
    assert session_calls[-1]["transport"] == "rest"
    assert template_calls[-1]["transport"] == "rest"


def test_adc_file_changes_invalidate_credentials_and_client_caches(
    monkeypatch, tmp_path
):
    config_dir = tmp_path / "gcloud"
    config_dir.mkdir()
    adc_file = config_dir / "application_default_credentials.json"
    adc_file.write_text('{"refresh_token": "tok-1"}')
    monkeypatch.delenv("GOOGLE_APPLICATION_CREDENTIALS", raising=False)
    monkeypatch.setenv("CLOUDSDK_CONFIG", str(config_dir))

    loaded_creds = []

    def fake_default(scopes=None):
        creds = _FakeRealCredentials(
            valid=True, token=f"t-{len(loaded_creds) + 1}"
        )
        loaded_creds.append(creds)
        return creds, "proj"

    class FakeClient:

        def __init__(self, client_options=None, credentials=None):
            self.client_options = client_options
            self.credentials = credentials

    monkeypatch.setattr(proxy_mod.googleauth, "default", fake_default)
    _set_client_cls(monkeypatch, FakeClient)

    opts = ClientOptions(api_endpoint="us-central1-dataproc.googleapis.com")
    c1 = session_mod._create_session_controller_client(client_options=opts)
    assert (
        session_mod._create_session_controller_client(client_options=opts) is c1
    )
    assert len(loaded_creds) == 1

    # Simulate `gcloud auth application-default login` replacing the ADC file.
    tmp_adc = config_dir / "adc.tmp"
    tmp_adc.write_text('{"refresh_token": "tok-2-reauthed"}')
    os.replace(tmp_adc, adc_file)

    c2 = session_mod._create_session_controller_client(client_options=opts)
    assert c2 is not c1
    assert c2.credentials is loaded_creds[1]
    assert len(loaded_creds) == 2

    # Unchanged file stays cached.
    assert (
        session_mod._create_session_controller_client(client_options=opts) is c2
    )
    assert len(loaded_creds) == 2

    # Deleting the ADC file (e.g. `gcloud auth application-default revoke`)
    # also invalidates both caches.
    adc_file.unlink()
    c3 = session_mod._create_session_controller_client(client_options=opts)
    assert c3 is not c2
    assert c3.credentials is loaded_creds[2]
    assert len(loaded_creds) == 3


def test_explicit_google_application_credentials_file_change_invalidates_cache(
    monkeypatch, tmp_path
):
    cred_file = tmp_path / "sa-key.json"
    cred_file.write_text('{"key": "v1"}')
    monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", str(cred_file))

    loaded = []

    def fake_default(scopes=None):
        creds = _FakeRealCredentials(valid=True, token=f"t-{len(loaded) + 1}")
        loaded.append(creds)
        return creds, "proj"

    monkeypatch.setattr(proxy_mod.googleauth, "default", fake_default)

    c1, _ = proxy_mod.get_default_credentials()
    assert proxy_mod.get_default_credentials()[0] is c1

    tmp_cred = tmp_path / "sa-key.new.json"
    tmp_cred.write_text('{"key": "v2-rotated"}')
    os.replace(tmp_cred, cred_file)

    c2, _ = proxy_mod.get_default_credentials()
    assert c2 is not c1
    assert len(loaded) == 2


def test_custom_credentials_file_change_invalidates_client_cache(
    monkeypatch, tmp_path
):
    key_file = tmp_path / "custom-key.json"
    key_file.write_text('{"key": "v1"}')

    created = []

    class FakeClient:

        def __init__(self, client_options=None, credentials=None):
            self.client_options = client_options
            self.credentials = credentials
            created.append(self)

    _set_client_cls(monkeypatch, FakeClient)
    opts = ClientOptions(
        api_endpoint="us-central1-dataproc.googleapis.com",
        credentials_file=str(key_file),
    )

    c1 = session_mod._create_session_controller_client(client_options=opts)
    assert (
        session_mod._create_session_controller_client(client_options=opts) is c1
    )
    assert len(created) == 1

    tmp_key = tmp_path / "custom-key.new.json"
    tmp_key.write_text('{"key": "v2-updated"}')
    os.replace(tmp_key, key_file)

    c2 = session_mod._create_session_controller_client(client_options=opts)
    assert c2 is not c1
    assert len(created) == 2


def test_client_cache_rebuilds_when_credentials_cache_cleared_or_refresh_fails(
    monkeypatch,
):
    creds_list = [
        _FakeRealCredentials(valid=True, token="tok-1"),
        _FakeRealCredentials(valid=True, token="tok-2"),
        _FakeRealCredentials(valid=True, token="tok-3"),
    ]
    creds_iter = iter(creds_list)

    def failing_refresh(_request):
        raise RefreshError("Reauthentication is needed")

    creds_list[0].refresh = failing_refresh

    monkeypatch.setattr(
        proxy_mod.googleauth,
        "default",
        lambda scopes=None: (next(creds_iter), "p"),
    )
    monkeypatch.setattr(proxy_mod, "googleauthrequests", mock.Mock())

    class FakeClient:

        def __init__(self, client_options=None, credentials=None):
            self.credentials = credentials

    _set_client_cls(monkeypatch, FakeClient)
    opts = ClientOptions(api_endpoint="us-central1-dataproc.googleapis.com")

    c1 = session_mod._create_session_controller_client(client_options=opts)
    assert c1.credentials is creds_list[0]

    # Token later expires; a refresh failure in proxy.get_refreshed_credentials()
    # clears _CREDENTIALS_CACHE, which must also force _CLIENT_CACHE to rebuild.
    creds_list[0].valid = False
    with pytest.raises(RefreshError):
        proxy_mod.get_refreshed_credentials()

    c2 = session_mod._create_session_controller_client(client_options=opts)
    assert c2 is not c1
    assert c2.credentials is creds_list[1]

    # Direct clear_credentials_cache() also forces _CLIENT_CACHE to rebuild.
    proxy_mod.clear_credentials_cache()
    c3 = session_mod._create_session_controller_client(client_options=opts)
    assert c3 is not c2
    assert c3.credentials is creds_list[2]


def test_builder_session_controller_client_tracks_reauth_and_preserves_injection(
    monkeypatch,
):
    creds_iter = iter(
        [
            _FakeRealCredentials(valid=True, token="tok-1"),
            _FakeRealCredentials(valid=True, token="tok-2"),
        ]
    )
    monkeypatch.setattr(
        proxy_mod.googleauth,
        "default",
        lambda scopes=None: (next(creds_iter), "p"),
    )

    class FakeClient:

        def __init__(self, client_options=None, credentials=None):
            self.credentials = credentials

    _set_client_cls(monkeypatch, FakeClient)
    builder = session_mod.ManagedSparkSession.builder.location("us-central1")

    c1 = builder.session_controller_client
    assert builder.session_controller_client is c1

    session_mod.clear_dataproc_caches()
    c2 = builder.session_controller_client
    assert c2 is not c1

    # Explicit injection on builder._session_controller_client still wins.
    injected = mock.Mock()
    builder._session_controller_client = injected
    assert builder.session_controller_client is injected


def test_is_auth_error_classification():
    assert session_mod._is_auth_error(
        RefreshError("Reauthentication is needed")
    )
    assert session_mod._is_auth_error(DefaultCredentialsError("missing adc"))
    assert session_mod._is_auth_error(Unauthenticated("401"))
    assert session_mod._is_auth_error(Unauthorized("401 REST"))
    assert session_mod._is_auth_error(
        ServiceUnavailable(
            "Getting metadata from plugin failed with error: "
            "Reauthentication is needed. Please run `gcloud auth application-default login`."
        )
    )
    wrapped = RuntimeError("outer")
    wrapped.__cause__ = ServiceUnavailable(
        "Getting metadata from plugin failed with error: expired"
    )
    assert session_mod._is_auth_error(wrapped)

    assert not session_mod._is_auth_error(
        ServiceUnavailable("503 Dataproc backend temporarily unavailable")
    )
    assert not session_mod._is_auth_error(NotFound("session not found"))
    assert not session_mod._is_auth_error(PermissionDenied("403 forbidden"))
    assert not session_mod._is_auth_error(RuntimeError("unrelated"))


@pytest.mark.parametrize(
    "auth_exc",
    [
        ServiceUnavailable(
            "Getting metadata from plugin failed with error: "
            "Reauthentication is needed."
        ),
        RefreshError("Reauthentication is needed."),
        Unauthenticated("Invalid Credentials"),
        Unauthorized("Request had invalid authentication credentials."),
    ],
)
def test_control_plane_auth_errors_evict_caches_and_recover(
    monkeypatch, auth_exc
):
    creds_calls = []

    def fake_default(scopes=None):
        creds = _FakeRealCredentials(
            valid=True, token=f"tok-{len(creds_calls) + 1}"
        )
        creds_calls.append(creds)
        return creds, "proj"

    monkeypatch.setattr(proxy_mod.googleauth, "default", fake_default)

    created_clients = []

    class FakeClient:

        def __init__(self, client_options=None, credentials=None):
            self.credentials = credentials
            self.idx = len(created_clients)
            created_clients.append(self)

        def get_session(self, request):
            if self.idx == 0:
                raise auth_exc
            raise NotFound("not found")

    _set_client_cls(monkeypatch, FakeClient)
    opts = ClientOptions(api_endpoint="us-central1-dataproc.googleapis.com")
    session_name = "projects/p/locations/us-central1/sessions/s1"

    # First call hits auth failure -> evicts both caches.
    with pytest.raises(type(auth_exc)):
        session_mod.get_active_s8s_session_response(session_name, opts)
    assert len(created_clients) == 1
    assert len(creds_calls) == 1

    # Next call builds a fresh client with freshly loaded credentials.
    assert (
        session_mod.get_active_s8s_session_response(session_name, opts) is None
    )
    assert len(created_clients) == 2
    assert len(creds_calls) == 2
    assert created_clients[1].credentials is creds_calls[1]


def test_builder_get_session_by_id_evicts_caches_on_auth_error(monkeypatch):
    creds_calls = []

    def fake_default(scopes=None):
        creds = _FakeRealCredentials(
            valid=True, token=f"tok-{len(creds_calls) + 1}"
        )
        creds_calls.append(creds)
        return creds, "proj"

    monkeypatch.setattr(proxy_mod.googleauth, "default", fake_default)

    created_clients = []

    class FakeClient:

        def __init__(self, client_options=None, credentials=None):
            self.credentials = credentials
            self.idx = len(created_clients)
            created_clients.append(self)

        def get_session(self, request):
            if self.idx == 0:
                raise ServiceUnavailable(
                    "Getting metadata from plugin failed with error: "
                    "Reauthentication is needed."
                )
            raise NotFound("gone")

    _set_client_cls(monkeypatch, FakeClient)

    builder = (
        session_mod.ManagedSparkSession.builder.projectId("p")
        .location("us-central1")
        .sessionId("my-session")
    )
    assert builder._get_session_by_id("my-session") is None
    assert len(created_clients) == 1

    # Auth error evicted both caches, so subsequent access reloads creds + client.
    assert builder._get_session_by_id("my-session") is None
    assert len(created_clients) == 2
    assert len(creds_calls) == 2


def test_non_auth_service_unavailable_keeps_caches_warm(monkeypatch):
    fake_creds = _FakeRealCredentials(valid=True, token="tok")
    monkeypatch.setattr(
        proxy_mod.googleauth, "default", lambda scopes=None: (fake_creds, "p")
    )

    created = []

    class FakeClient:

        def __init__(self, client_options=None, credentials=None):
            created.append(self)

        def get_session(self, request):
            raise ServiceUnavailable("503 transient backend error")

    _set_client_cls(monkeypatch, FakeClient)
    opts = ClientOptions(api_endpoint="us-central1-dataproc.googleapis.com")
    session_name = "projects/p/locations/us-central1/sessions/s1"

    with pytest.raises(ServiceUnavailable):
        session_mod.get_active_s8s_session_response(session_name, opts)
    with pytest.raises(ServiceUnavailable):
        session_mod.get_active_s8s_session_response(session_name, opts)

    assert len(created) == 1


def test_connect_tcp_bridge_clears_credentials_cache_on_401(monkeypatch):
    creds = _FakeRealCredentials(valid=True, token="stale-token")
    monkeypatch.setattr(
        proxy_mod.googleauth, "default", lambda scopes=None: (creds, "p")
    )

    class _FakeHttpError(Exception):

        def __init__(self, status_code):
            super().__init__(f"HTTP {status_code}")
            self.response = mock.Mock(status_code=status_code)

    monkeypatch.setattr(
        proxy_mod.websocketclient,
        "connect",
        mock.Mock(side_effect=_FakeHttpError(503)),
    )
    with pytest.raises(_FakeHttpError):
        proxy_mod.connect_tcp_bridge("backend.example.com")
    assert proxy_mod._CREDENTIALS_CACHE != {}

    monkeypatch.setattr(
        proxy_mod.websocketclient,
        "connect",
        mock.Mock(side_effect=_FakeHttpError(401)),
    )
    with pytest.raises(_FakeHttpError):
        proxy_mod.connect_tcp_bridge("backend.example.com")
    assert proxy_mod._CREDENTIALS_CACHE == {}


def test_create_terminate_and_dead_detail_evict_caches_on_auth_error(
    monkeypatch,
):
    creds_calls = []

    def fake_default(scopes=None):
        creds = _FakeRealCredentials(
            valid=True, token=f"tok-{len(creds_calls) + 1}"
        )
        creds_calls.append(creds)
        return creds, "proj"

    monkeypatch.setattr(proxy_mod.googleauth, "default", fake_default)
    auth_err = ServiceUnavailable(
        "Getting metadata from plugin failed with error: "
        "Reauthentication is needed."
    )

    created = []

    class FakeClient:

        def __init__(self, client_options=None, credentials=None):
            self.credentials = credentials
            created.append(self)

        def create_session(self, request):
            raise auth_err

        def terminate_session(self, request):
            raise auth_err

        def get_session(self, request):
            raise auth_err

    _set_client_cls(monkeypatch, FakeClient)
    opts = ClientOptions(api_endpoint="us-central1-dataproc.googleapis.com")

    # 1. Builder.__create evicts caches on auth error.
    builder = (
        session_mod.ManagedSparkSession.builder.projectId("p")
        .location("us-central1")
        .showProgressBar(False)
    )
    with pytest.raises(RuntimeError, match="Error while creating"):
        builder.getOrCreate()
    assert proxy_mod._CREDENTIALS_CACHE == {}
    assert session_mod._CLIENT_CACHE == {}

    # 2. terminate_s8s_session evicts caches on auth error.
    with pytest.raises(ServiceUnavailable):
        session_mod.terminate_s8s_session("p", "us-central1", "s1", opts)
    assert proxy_mod._CREDENTIALS_CACHE == {}
    assert session_mod._CLIENT_CACHE == {}

    # 3. _dead_session_detail evicts caches on auth error (use a distinct
    # session name because terminate_s8s_session marked s1 as terminated).
    assert (
        session_mod._dead_session_detail(
            "projects/p/locations/us-central1/sessions/s2", opts
        )
        is None
    )
    assert proxy_mod._CREDENTIALS_CACHE == {}
    assert session_mod._CLIENT_CACHE == {}
    assert len(created) == 3
    assert len(creds_calls) == 3


def test_quota_project_client_option_invalidates_when_adc_file_changes(
    monkeypatch, tmp_path
):
    config_dir = tmp_path / "gcloud"
    config_dir.mkdir()
    adc_file = config_dir / "application_default_credentials.json"
    adc_file.write_text('{"refresh_token": "tok-1"}')
    monkeypatch.delenv("GOOGLE_APPLICATION_CREDENTIALS", raising=False)
    monkeypatch.setenv("CLOUDSDK_CONFIG", str(config_dir))

    created = []

    class FakeClient:

        def __init__(self, client_options=None, credentials=None):
            created.append(self)

    _set_client_cls(monkeypatch, FakeClient)
    opts = ClientOptions(
        api_endpoint="us-central1-dataproc.googleapis.com",
        quota_project_id="my-quota-proj",
    )

    c1 = session_mod._create_session_controller_client(client_options=opts)
    assert (
        session_mod._create_session_controller_client(client_options=opts) is c1
    )

    tmp_adc = config_dir / "adc.tmp"
    tmp_adc.write_text('{"refresh_token": "tok-2-reauthed"}')
    os.replace(tmp_adc, adc_file)

    c2 = session_mod._create_session_controller_client(client_options=opts)
    assert c2 is not c1
    assert len(created) == 2


def test_builder_memoizes_uncacheable_client_cert_source(monkeypatch):
    created = []

    class FakeClient:

        def __init__(self, client_options=None, credentials=None):
            created.append(self)

    _set_client_cls(monkeypatch, FakeClient)
    opts = ClientOptions(
        api_endpoint="us-central1-dataproc.googleapis.com",
        client_cert_source=lambda: (b"cert", b"key"),
    )
    builder = session_mod.ManagedSparkSession.builder
    builder._client_options = opts
    c1 = builder.session_controller_client
    c2 = builder.session_controller_client
    assert c1 is c2
    assert len(created) == 1


def test_quota_project_env_var_invalidates_credentials_and_client_caches(
    monkeypatch,
):
    loaded = []

    def fake_default(scopes=None):
        creds = _FakeRealCredentials(valid=True, token=f"tok-{len(loaded) + 1}")
        loaded.append(creds)
        return creds, "proj"

    monkeypatch.setattr(proxy_mod.googleauth, "default", fake_default)

    created = []

    class FakeClient:

        def __init__(self, client_options=None, credentials=None):
            self.credentials = credentials
            created.append(self)

    _set_client_cls(monkeypatch, FakeClient)
    opts = ClientOptions(api_endpoint="us-central1-dataproc.googleapis.com")

    monkeypatch.setenv("GOOGLE_CLOUD_QUOTA_PROJECT", "quota-proj-1")
    c1 = session_mod._create_session_controller_client(client_options=opts)
    assert (
        session_mod._create_session_controller_client(client_options=opts) is c1
    )

    monkeypatch.setenv("GOOGLE_CLOUD_QUOTA_PROJECT", "quota-proj-2")
    c2 = session_mod._create_session_controller_client(client_options=opts)
    assert c2 is not c1
    assert c2.credentials is not c1.credentials
    assert len(loaded) == 2
    assert len(created) == 2


def test_custom_credentials_file_relative_path_and_empty_string_invalidation(
    monkeypatch, tmp_path
):
    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()
    (dir_a / "key.json").write_text('{"key": "a"}')
    (dir_b / "key.json").write_text('{"key": "b"}')

    created = []

    class FakeClient:

        def __init__(self, client_options=None, credentials=None):
            created.append(self)

    _set_client_cls(monkeypatch, FakeClient)
    rel_opts = ClientOptions(
        api_endpoint="us-central1-dataproc.googleapis.com",
        credentials_file="key.json",
    )

    monkeypatch.chdir(dir_a)
    c1 = session_mod._create_session_controller_client(client_options=rel_opts)
    monkeypatch.chdir(dir_b)
    c2 = session_mod._create_session_controller_client(client_options=rel_opts)
    assert c2 is not c1

    # Empty string credentials_file="" falls back to ADC in Dataproc clients,
    # so it must track default ADC file changes rather than caching forever.
    config_dir = tmp_path / "gcloud"
    config_dir.mkdir()
    adc_file = config_dir / "application_default_credentials.json"
    adc_file.write_text('{"refresh_token": "tok-1"}')
    monkeypatch.delenv("GOOGLE_APPLICATION_CREDENTIALS", raising=False)
    monkeypatch.setenv("CLOUDSDK_CONFIG", str(config_dir))

    empty_opts = ClientOptions(
        api_endpoint="us-central1-dataproc.googleapis.com",
        credentials_file="",
    )
    c3 = session_mod._create_session_controller_client(
        client_options=empty_opts
    )
    tmp_adc = config_dir / "adc.tmp"
    tmp_adc.write_text('{"refresh_token": "tok-2-updated"}')
    os.replace(tmp_adc, adc_file)
    c4 = session_mod._create_session_controller_client(
        client_options=empty_opts
    )
    assert c4 is not c3


def test_connect_tcp_bridge_401_does_not_evict_concurrently_rotated_credentials(
    monkeypatch,
):
    old_creds = _FakeRealCredentials(valid=True, token="stale-token")
    fresh_creds = _FakeRealCredentials(valid=True, token="fresh-token")
    creds_iter = iter([old_creds, fresh_creds])
    monkeypatch.setattr(
        proxy_mod.googleauth,
        "default",
        lambda scopes=None: (next(creds_iter), "p"),
    )

    class _FakeHttpError(Exception):

        def __init__(self, status_code):
            super().__init__(f"HTTP {status_code}")
            self.response = mock.Mock(status_code=status_code)

    def connect_with_concurrent_rotation(*args, **kwargs):
        # Simulate another thread clearing and reloading fresher credentials
        # while this handshake was in flight with old_creds.
        proxy_mod.clear_credentials_cache()
        loaded_fresh, _ = proxy_mod.get_default_credentials()
        assert loaded_fresh is fresh_creds
        raise _FakeHttpError(401)

    monkeypatch.setattr(
        proxy_mod.websocketclient,
        "connect",
        connect_with_concurrent_rotation,
    )
    with pytest.raises(_FakeHttpError):
        proxy_mod.connect_tcp_bridge("backend.example.com")

    # The stale 401 must not wipe out the concurrently loaded fresh credentials.
    cached_creds, _ = proxy_mod.get_default_credentials()
    assert cached_creds is fresh_creds


def test_builder_session_template_controller_client_tracks_reauth_and_preserves_injection(
    monkeypatch, tmp_path
):
    config_dir = tmp_path / "gcloud"
    config_dir.mkdir()
    adc_file = config_dir / "application_default_credentials.json"
    adc_file.write_text('{"refresh_token": "tok-1"}')
    monkeypatch.delenv("GOOGLE_APPLICATION_CREDENTIALS", raising=False)
    monkeypatch.setenv("CLOUDSDK_CONFIG", str(config_dir))

    creds_list = [
        _FakeRealCredentials(valid=True, token="tok-1"),
        _FakeRealCredentials(valid=True, token="tok-2"),
        _FakeRealCredentials(valid=True, token="tok-3"),
    ]
    creds_iter = iter(creds_list)
    monkeypatch.setattr(
        proxy_mod.googleauth,
        "default",
        lambda scopes=None: (next(creds_iter), "p"),
    )

    class FakeSessionClient:

        def __init__(self, client_options=None, credentials=None, **kwargs):
            self.credentials = credentials

    class FakeTemplateClient:

        def __init__(self, client_options=None, credentials=None, **kwargs):
            self.credentials = credentials

    _set_client_cls(monkeypatch, FakeSessionClient)
    monkeypatch.setattr(
        session_mod.dataproc_v1,
        "SessionTemplateControllerClient",
        FakeTemplateClient,
    )
    builder = session_mod.ManagedSparkSession.builder.location("us-central1")

    sc1 = builder.session_controller_client
    tc1 = builder.session_template_controller_client
    assert builder.session_template_controller_client is tc1
    assert tc1.credentials is sc1.credentials is creds_list[0]

    # Rewriting ADC on disk invalidates the template client on the same Builder.
    tmp_adc = config_dir / "adc.tmp"
    tmp_adc.write_text('{"refresh_token": "tok-2-reauthed"}')
    os.replace(tmp_adc, adc_file)
    tc2 = builder.session_template_controller_client
    assert tc2 is not tc1
    assert tc2.credentials is creds_list[1]

    # clear_dataproc_caches() also invalidates the template client.
    session_mod.clear_dataproc_caches()
    tc3 = builder.session_template_controller_client
    assert tc3 is not tc2
    assert tc3.credentials is creds_list[2]

    # Explicit injection on builder._session_template_controller_client still wins.
    injected = mock.Mock()
    builder._session_template_controller_client = injected
    assert builder.session_template_controller_client is injected

    # Uncacheable client_cert_source still memoizes on the Builder.
    cert_created = []

    class RecordingTemplateClient:

        def __init__(self, client_options=None, credentials=None, **kwargs):
            cert_created.append(self)

    monkeypatch.setattr(
        session_mod.dataproc_v1,
        "SessionTemplateControllerClient",
        RecordingTemplateClient,
    )
    cert_builder = session_mod.ManagedSparkSession.builder
    cert_builder._client_options = ClientOptions(
        api_endpoint="us-central1-dataproc.googleapis.com",
        client_cert_source=lambda: (b"cert", b"key"),
    )
    assert (
        cert_builder.session_template_controller_client
        is cert_builder.session_template_controller_client
    )
    assert len(cert_created) == 1


def test_builder_get_session_template_evicts_caches_on_auth_error(monkeypatch):
    creds_calls = []

    def fake_default(scopes=None):
        creds = _FakeRealCredentials(
            valid=True, token=f"tok-{len(creds_calls) + 1}"
        )
        creds_calls.append(creds)
        return creds, "proj"

    monkeypatch.setattr(proxy_mod.googleauth, "default", fake_default)

    sentinel_template = mock.Mock(name="session_template")
    created_clients = []

    class FakeTemplateClient:

        def __init__(self, client_options=None, credentials=None, **kwargs):
            self.credentials = credentials
            self.idx = len(created_clients)
            created_clients.append(self)

        def get_session_template(self, request):
            if self.idx == 0:
                raise Unauthorized("401 expired")
            return sentinel_template

    monkeypatch.setattr(
        session_mod.dataproc_v1,
        "SessionTemplateControllerClient",
        FakeTemplateClient,
    )
    builder = session_mod.ManagedSparkSession.builder.projectId("p").location(
        "us-central1"
    )

    assert builder._get_session_template("my-tpl") is None
    assert proxy_mod._CREDENTIALS_CACHE == {}
    assert session_mod._CLIENT_CACHE == {}

    # Subsequent call on the same Builder reloads credentials + template client.
    assert builder._get_session_template("my-tpl") is sentinel_template
    assert len(created_clients) == 2
    assert len(creds_calls) == 2
    assert created_clients[1].credentials is creds_calls[1]
