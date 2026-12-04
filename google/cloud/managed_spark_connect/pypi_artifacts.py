import logging
import re
from typing import Any, Optional, Sequence, TYPE_CHECKING

from google.cloud.managed_spark_connect import _runtimes

if TYPE_CHECKING:
    from packaging.requirements import Requirement

logger = logging.getLogger(__name__)

DATAPROC_COMMAND_RUNNER = "org.apache.spark.sql.artifact.DataprocCommandRunner"
INSTALL_PACKAGES_COMMAND = "InstallPackages"
PIP_INSTALL_COMMAND = "PipInstallPackages"
_INSTALL_FAILURE_PATTERN = re.compile(
    r"^(?:Pip|Pixi) install failed\b", re.MULTILINE
)
_JVM_STACKTRACE_SEPARATOR = "\n\nJVM stacktrace:\n"


def pypi_install_command(
    runtime_version: Optional[str] = None,
    *,
    spark_version: Optional[str] = None,
) -> str:
    """Return the DataprocCommandRunner command for a Managed Spark session.

    Runtime 4.0+ (Spark 4.2+) uses ``InstallPackages`` (Pixi); runtime 3.0
    (Spark 4.0) uses ``PipInstallPackages`` (pip).
    """
    runtime_mm = _runtimes.major_minor(runtime_version or "")
    if runtime_mm is not None:
        return (
            INSTALL_PACKAGES_COMMAND
            if runtime_mm >= (4, 0)
            else PIP_INSTALL_COMMAND
        )
    spark_mm = _runtimes.major_minor(spark_version or "")
    if spark_mm is not None:
        return (
            INSTALL_PACKAGES_COMMAND
            if spark_mm >= (4, 2)
            else PIP_INSTALL_COMMAND
        )
    return PIP_INSTALL_COMMAND


def _has_spark_error_class(exc: Exception) -> bool:
    get_condition = getattr(exc, "getCondition", None)
    if callable(get_condition):
        try:
            return bool(get_condition())
        except Exception:
            pass
    return bool(
        getattr(exc, "_errorClass", None) or getattr(exc, "_error_class", None)
    )


def _format_server_error(exc: Exception) -> str:
    get_message = getattr(exc, "getMessage", None)
    text: Any = None
    if callable(get_message):
        try:
            text = get_message()
        except Exception:
            text = None
    if not isinstance(text, str):
        try:
            text = str(exc)
        except Exception:
            return ""
    return text.split(_JVM_STACKTRACE_SEPARATOR, 1)[0]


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
    command: str = PIP_INSTALL_COMMAND,
) -> str:
    """Install PyPI packages on the remote session via DataprocCommandRunner.

    Used by both ``ManagedSparkSession.addArtifacts(..., pypi=True)`` and the
    ``%dpip`` notebook magic.
    """
    args = list(packages)
    if validate:
        args = list(dict.fromkeys(args))
        validate_pypi_requirements(args)
    if not args:
        return ""

    # Imported lazily: PySpark (and with it pyarrow) is an optional extra, so
    # importing this module or loading %dpip must work without it.
    import pyarrow as pa
    from pyspark.errors.exceptions.connect import UnknownException
    import pyspark.sql.connect.proto as pb2

    proto_command = pb2.Command()
    proto_command.execute_external_command.runner = DATAPROC_COMMAND_RUNNER
    proto_command.execute_external_command.command = command
    for index, package in enumerate(args):
        proto_command.execute_external_command.options[str(index)] = package

    try:
        _, properties, _ = client.execute_command(proto_command)
    except UnknownException as e:
        if not _has_spark_error_class(e):
            raise RuntimeError(_format_server_error(e)) from e
        raise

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
        output = "\n".join(
            x for x in table.column(0).to_pylist() if x is not None
        )
    except Exception as e:
        raise RuntimeError(f"Error decoding Arrow data: {e}") from e

    if _INSTALL_FAILURE_PATTERN.search(output):
        raise RuntimeError(output)
    return output
