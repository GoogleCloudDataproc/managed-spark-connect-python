import logging
import re
import threading
import weakref
from typing import Any, Optional, Sequence, TYPE_CHECKING

if TYPE_CHECKING:
    from packaging.requirements import Requirement

logger = logging.getLogger(__name__)

DATAPROC_COMMAND_RUNNER = "org.apache.spark.sql.artifact.DataprocCommandRunner"
INSTALL_PACKAGES_COMMAND = "InstallPackages"
PIP_INSTALL_COMMAND = "PipInstallPackages"
_INSTALL_FAILURE_PATTERN = re.compile(
    r"^(?:Pip|Pixi) install failed\b", re.MULTILINE
)
_UNSUPPORTED_COMMAND_PATTERN = re.compile(
    r"^Command\s+(?P<command>\S+)\s+is not supported\."
    r"(?:\s+Available commands:\s*(?P<available>[^\n]*))?\s*$",
    re.MULTILINE,
)
_EXCEPTION_PREFIX_PATTERN = re.compile(
    r"^\s*(?:\([^)]+\)\s+)?(?:[\w.$]+(?:Exception|Error):\s+)*"
)
_SERVER_INSTALL_FAILURE_PATTERN = re.compile(
    r"^Package installation (?:failed|interrupted)\b"
)
_JVM_STACKTRACE_SEPARATOR = "\n\nJVM stacktrace:\n"
_CAUSED_BY_PREFIX = "Caused by: "

_command_cache_lock = threading.Lock()
_client_command_cache: weakref.WeakKeyDictionary[Any, str] = (
    weakref.WeakKeyDictionary()
)


def _get_cached_command(client: Any) -> Optional[str]:
    with _command_cache_lock:
        try:
            return _client_command_cache.get(client)
        except TypeError:
            return None


def _set_cached_command(client: Any, command_name: str) -> None:
    with _command_cache_lock:
        try:
            _client_command_cache[client] = command_name
        except TypeError:
            pass


def _extract_grpc_message(exc: Exception) -> str:
    get_message = getattr(exc, "getMessage", None)
    text: Any = None
    if callable(get_message):
        try:
            text = get_message()
        except TypeError:
            text = None
    if not isinstance(text, str):
        try:
            text = str(exc)
        except TypeError:
            return ""
    return text.split(_JVM_STACKTRACE_SEPARATOR, 1)[0]


def _strip_exception_prefix(message: str) -> str:
    return _EXCEPTION_PREFIX_PATTERN.sub("", message, count=1)


def _extract_jvm_cause(exc: Exception) -> Optional[str]:
    get_stack_trace = getattr(exc, "getStackTrace", None)
    if not callable(get_stack_trace):
        return None
    stacktrace = get_stack_trace()
    if not isinstance(stacktrace, str):
        return None
    causes = [
        stripped[len(_CAUSED_BY_PREFIX) :].strip()
        for line in stacktrace.splitlines()
        if (stripped := line.strip()).startswith(_CAUSED_BY_PREFIX)
    ]
    return next((cause for cause in reversed(causes) if cause), None)


def _parse_unsupported_command(
    message: str,
    expected_command: str,
) -> Optional[tuple[str, ...]]:
    """Return advertised commands if message reports expected_command unsupported."""
    for match in _UNSUPPORTED_COMMAND_PATTERN.finditer(message):
        if match.group("command") != expected_command:
            continue
        raw_available = match.group("available") or ""
        return tuple(
            cmd.strip() for cmd in raw_available.split(",") if cmd.strip()
        )
    return None


def _try_fallback_to_pip(
    client: Any,
    command_name: str,
    available: Optional[tuple[str, ...]],
) -> bool:
    if (
        command_name != INSTALL_PACKAGES_COMMAND
        or available is None
        or PIP_INSTALL_COMMAND not in available
    ):
        return False
    logger.debug(
        "Server does not support %s; falling back to %s",
        INSTALL_PACKAGES_COMMAND,
        PIP_INSTALL_COMMAND,
    )
    _set_cached_command(client, PIP_INSTALL_COMMAND)
    return True


def _format_server_failure(message: str, exc: Exception) -> str:
    stripped = message.strip()
    if stripped in (
        "Package installation failed",
        "Package installation interrupted",
    ):
        cause = _extract_jvm_cause(exc)
        if cause:
            return f"{stripped}: {cause}"
    return message


def _build_command(command_name: str, args: Sequence[str]) -> Any:
    import pyspark.sql.connect.proto as pb2

    command = pb2.Command()
    command.execute_external_command.runner = DATAPROC_COMMAND_RUNNER
    command.execute_external_command.command = command_name
    for index, package in enumerate(args):
        command.execute_external_command.options[str(index)] = package
    return command


def _decode_command_output(properties: Any) -> str:
    import pyarrow as pa

    try:
        local_relation = properties["sql_command_result"].local_relation
        binary_data = local_relation.data
    except (KeyError, AttributeError, TypeError) as e:
        raise RuntimeError(
            "Unexpected response structure: missing binary data."
        ) from e
    if not binary_data:
        schema = getattr(local_relation, "schema", None)
        if isinstance(schema, str) and schema:
            return ""
        raise RuntimeError(
            "Unexpected response structure: missing binary data."
        )

    try:
        table = pa.ipc.RecordBatchStreamReader(binary_data).read_all()
        if table.num_columns == 0:
            return ""
        return "\n".join(table.column(0).to_pylist())
    except Exception as e:
        raise RuntimeError(f"Error decoding Arrow data: {e}") from e


def validate_pypi_requirements(packages: Sequence[str]) -> list["Requirement"]:
    from packaging.requirements import Requirement

    reqs = [Requirement(p) for p in packages]
    if any(len(req.specifier) == 0 for req in reqs):
        logger.debug("It is recommended to pin the version of the package")
    return reqs


def install_pypi_packages(
    client: Any,
    packages: Sequence[str],
    *,
    validate: bool = True,
) -> str:
    """Install PyPI packages on the remote session via DataprocCommandRunner.

    Used by both ``ManagedSparkSession.addArtifacts(..., pypi=True)`` and the
    ``%dpip`` notebook magic. Tries runtime 4.0+'s ``InstallPackages`` command
    first, falls back to runtime 3.0's ``PipInstallPackages`` if advertised,
    and caches the fallback per Spark Connect client.
    """
    args = list(packages)
    if validate:
        args = list(dict.fromkeys(args))
        validate_pypi_requirements(args)
    if not args:
        return ""

    # Imported lazily: PySpark (and with it pyarrow) is an optional extra, so
    # importing this module or loading %dpip must work without it.
    from pyspark.errors.exceptions.connect import SparkConnectGrpcException

    command_name = _get_cached_command(client) or INSTALL_PACKAGES_COMMAND

    while True:
        command = _build_command(command_name, args)
        try:
            _, properties, _ = client.execute_command(command)
        except SparkConnectGrpcException as e:
            message = _strip_exception_prefix(_extract_grpc_message(e))
            available = _parse_unsupported_command(message, command_name)
            if _try_fallback_to_pip(client, command_name, available):
                command_name = PIP_INSTALL_COMMAND
                continue
            if available is not None:
                raise RuntimeError(message) from e
            if _SERVER_INSTALL_FAILURE_PATTERN.match(message):
                raise RuntimeError(_format_server_failure(message, e)) from e
            raise

        output = _decode_command_output(properties)
        available = _parse_unsupported_command(output, command_name)
        if _try_fallback_to_pip(client, command_name, available):
            command_name = PIP_INSTALL_COMMAND
            continue
        if available is not None or _INSTALL_FAILURE_PATTERN.search(output):
            raise RuntimeError(output)
        return output
