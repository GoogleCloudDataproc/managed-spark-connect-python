from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile
import unittest
import zipfile

from unittest import mock

from packaging.requirements import InvalidRequirement
import pyarrow as pa
from pyspark.errors.exceptions.connect import (
    IllegalArgumentException,
    SparkConnectGrpcException,
    UnknownException,
)
import pyspark.sql.connect.proto as pb2
import pytest

from google.cloud.managed_spark_connect.pypi_artifacts import (
    DATAPROC_COMMAND_RUNNER,
    INSTALL_PACKAGES_COMMAND,
    PIP_INSTALL_COMMAND,
    install_pypi_packages,
    pypi_install_command,
    validate_pypi_requirements,
)


def _arrow_lines(lines: list[str | None]) -> bytes:
    schema = pa.schema([pa.field("output", pa.string())])
    table = pa.Table.from_arrays([lines], schema=schema)
    sink = pa.BufferOutputStream()
    with pa.ipc.RecordBatchStreamWriter(sink, table.schema) as writer:
        writer.write_table(table)
    return sink.getvalue()


def _arrow_response(lines: list[str | None]):
    props = mock.Mock()
    props.sql_command_result.local_relation.data = _arrow_lines(lines)
    return (None, {"sql_command_result": props.sql_command_result}, None)


class PyPiArtifactsTest(unittest.TestCase):

    def test_pypi_install_command_selection(self):
        cases = (
            ("3.0", None, PIP_INSTALL_COMMAND),
            ("3.0.12", None, PIP_INSTALL_COMMAND),
            ("4.0", None, INSTALL_PACKAGES_COMMAND),
            ("4.0.1", None, INSTALL_PACKAGES_COMMAND),
            ("4.1", None, INSTALL_PACKAGES_COMMAND),
            ("5.0", None, INSTALL_PACKAGES_COMMAND),
            (None, "4.0.2", PIP_INSTALL_COMMAND),
            ("", "4.2.0", INSTALL_PACKAGES_COMMAND),
            ("not-a-version", "4.2.0", INSTALL_PACKAGES_COMMAND),
            ("3.0", "4.2.0", PIP_INSTALL_COMMAND),
            ("4.0", "4.0.2", INSTALL_PACKAGES_COMMAND),
            (None, None, PIP_INSTALL_COMMAND),
            ("", "", PIP_INSTALL_COMMAND),
        )
        for runtime_ver, spark_ver, expected in cases:
            with self.subTest(
                runtime_version=runtime_ver, spark_version=spark_ver
            ):
                self.assertEqual(
                    pypi_install_command(runtime_ver, spark_version=spark_ver),
                    expected,
                )

    def test_valid_inputs(self):
        packages = [
            "spacy",
            "spacy==1.2.3",
            "spacy>=1.2",
            "spacy==1.2.*",
            "spacy==1.*",
            "abc.whl",
        ]
        reqs = validate_pypi_requirements(packages)
        self.assertEqual([str(r) for r in reqs], packages)

    def test_bad_format(self):
        with self.assertRaisesRegex(
            InvalidRequirement,
            r"Expected semicolon \(after name with no version specifier\) or end",
        ):
            validate_pypi_requirements(["pypi://spacy:23"])

    def test_install_pypi_packages_empty_list_is_noop(self):
        client = mock.Mock()
        self.assertEqual(install_pypi_packages(client, []), "")
        client.execute_command.assert_not_called()

    def test_install_pypi_packages_executes_command_runner(self):
        for kwargs, expected_command, lines in (
            (
                {},
                PIP_INSTALL_COMMAND,
                ["Successfully installed spacy-1.2.3 roman-4.0"],
            ),
            (
                {"command": INSTALL_PACKAGES_COMMAND},
                INSTALL_PACKAGES_COMMAND,
                ["✔ Added spacy >=1.2.3", "✔ Added roman >=4.0"],
            ),
        ):
            with self.subTest(expected_command=expected_command):
                client = mock.Mock()
                client.execute_command.return_value = _arrow_response(lines)

                output = install_pypi_packages(
                    client, ["spacy==1.2.3", "roman", "spacy==1.2.3"], **kwargs
                )
                self.assertEqual(output, "\n".join(lines))
                client.execute_command.assert_called_once()
                cmd = client.execute_command.call_args[0][0]
                self.assertIsInstance(cmd, pb2.Command)
                self.assertEqual(
                    cmd.execute_external_command.runner, DATAPROC_COMMAND_RUNNER
                )
                self.assertEqual(
                    cmd.execute_external_command.command, expected_command
                )
                self.assertEqual(
                    dict(cmd.execute_external_command.options),
                    {"0": "spacy==1.2.3", "1": "roman"},
                )

    def test_install_pypi_packages_preserves_duplicates_without_validation(
        self,
    ):
        client = mock.Mock()
        client.execute_command.return_value = _arrow_response(
            ["Successfully installed roman-4.0"]
        )

        tokens = [
            "--index-url",
            "https://example.com/simple",
            "--extra-index-url",
            "https://example.com/simple",
            "roman",
        ]
        install_pypi_packages(client, tokens, validate=False)
        cmd = client.execute_command.call_args[0][0]
        self.assertEqual(
            dict(cmd.execute_external_command.options),
            {str(i): tok for i, tok in enumerate(tokens)},
        )

    def test_install_pypi_packages_wraps_runtime_4_unknown_exceptions(self):
        cases = (
            (
                "exit_code_with_stacktrace",
                UnknownException(
                    "Package installation failed with exit code 1:\n"
                    "Error: Because dp-non-existent-package was not found in "
                    "the package registry",
                    reason="java.lang.RuntimeException",
                    errorClass="",
                    server_stacktrace=(
                        "java.lang.RuntimeException\n"
                        "\tat org.apache.spark.sql.artifact."
                        "DataprocCommandRunner.installPackages("
                        "DataprocCommandRunner.java:88)"
                    ),
                    display_server_stacktrace=True,
                ),
                "(java.lang.RuntimeException) Package installation failed with "
                "exit code 1:\n"
                "Error: Because dp-non-existent-package was not found in "
                "the package registry",
            ),
            (
                "unchecked_io",
                UnknownException(
                    "Package installation failed",
                    reason="java.io.UncheckedIOException",
                ),
                "(java.io.UncheckedIOException) Package installation failed",
            ),
            (
                "interrupted",
                UnknownException(
                    "Package installation interrupted",
                    reason="java.lang.RuntimeException",
                ),
                "(java.lang.RuntimeException) Package installation interrupted",
            ),
        )
        for label, exc, expected_message in cases:
            with self.subTest(case=label):
                client = mock.Mock()
                client.execute_command.side_effect = exc
                with self.assertRaises(RuntimeError) as ctx:
                    install_pypi_packages(
                        client,
                        ["dp-non-existent-package"],
                        command=INSTALL_PACKAGES_COMMAND,
                    )
                self.assertEqual(str(ctx.exception), expected_message)
                self.assertNotIn("JVM stacktrace:", str(ctx.exception))
                self.assertIs(ctx.exception.__cause__, exc)
                client.execute_command.assert_called_once()

    def test_install_pypi_packages_propagates_unrelated_grpc_exceptions(self):
        for exc in (
            SparkConnectGrpcException("gRPC failure"),
            SparkConnectGrpcException("UNAVAILABLE: connection reset"),
            IllegalArgumentException("Some unrelated invalid argument"),
            UnknownException(
                "Session changed",
                errorClass="INVALID_HANDLE.SESSION_CHANGED",
            ),
        ):
            with self.subTest(
                exc=type(exc).__name__, msg=getattr(exc, "_message", None)
            ):
                client = mock.Mock()
                client.execute_command.side_effect = exc
                with self.assertRaises(SparkConnectGrpcException) as ctx:
                    install_pypi_packages(
                        client, ["roman"], command=INSTALL_PACKAGES_COMMAND
                    )
                self.assertIs(ctx.exception, exc)
                client.execute_command.assert_called_once()

    def test_install_pypi_packages_raises_on_io_and_pixi_failures(self):
        for failure_lines, expected_pattern in (
            (
                [
                    "Collecting roman",
                    "Pip install failed with non-zero exit code: 1",
                ],
                "Pip install failed with non-zero exit code: 1",
            ),
            (
                ["Pip install failed: IOException during pip install process"],
                "Pip install failed: IOException during pip install process",
            ),
            (
                [
                    "Pip install failed: InterruptedException during pip install process"
                ],
                "Pip install failed: InterruptedException during pip install process",
            ),
            (
                ["Pixi install failed with non-zero exit code: 1"],
                "Pixi install failed with non-zero exit code: 1",
            ),
        ):
            with self.subTest(failure_lines=failure_lines):
                client = mock.Mock()
                client.execute_command.return_value = _arrow_response(
                    failure_lines
                )
                with self.assertRaisesRegex(RuntimeError, expected_pattern):
                    install_pypi_packages(client, ["roman"])

    def test_install_pypi_packages_ignores_midline_failure_phrase(self):
        client = mock.Mock()
        client.execute_command.return_value = _arrow_response(
            [
                "Collecting roman",
                "  note: Pip install failed previously but recovered",
                "Successfully installed roman-4.0",
            ]
        )

        output = install_pypi_packages(client, ["roman"])
        self.assertIn("Successfully installed roman-4.0", output)

    def test_install_pypi_packages_empty_arrow_nulls_and_schema_only_output(
        self,
    ):
        # 0-row Arrow IPC stream (valid schema bytes, zero rows).
        client_zero_rows = mock.Mock()
        client_zero_rows.execute_command.return_value = _arrow_response([])
        self.assertEqual(install_pypi_packages(client_zero_rows, ["roman"]), "")

        # Arrow column with None entries skips nulls cleanly.
        client_with_nulls = mock.Mock()
        client_with_nulls.execute_command.return_value = _arrow_response(
            ["Collecting roman", None, "Successfully installed roman-4.0"]
        )
        self.assertEqual(
            install_pypi_packages(client_with_nulls, ["roman"]),
            "Collecting roman\nSuccessfully installed roman-4.0",
        )

        # 0-column Arrow IPC stream.
        zero_col_table = pa.Table.from_pydict({}, schema=pa.schema([]))
        sink = pa.BufferOutputStream()
        with pa.ipc.RecordBatchStreamWriter(
            sink, zero_col_table.schema
        ) as writer:
            writer.write_table(zero_col_table)
        zero_col_props = mock.Mock()
        zero_col_props.sql_command_result.local_relation.data = sink.getvalue()
        client_zero_cols = mock.Mock()
        client_zero_cols.execute_command.return_value = (
            None,
            {"sql_command_result": zero_col_props.sql_command_result},
            None,
        )
        self.assertEqual(install_pypi_packages(client_zero_cols, ["roman"]), "")

        # Empty LocalRelation with schema set and empty data bytes.
        client_schema_only = mock.Mock()
        relation = pb2.Relation(
            local_relation=pb2.LocalRelation(
                schema='{"type":"struct","fields":[{"name":"output","type":"string"}]}'
            )
        )
        client_schema_only.execute_command.return_value = (
            None,
            {"sql_command_result": relation},
            None,
        )
        self.assertEqual(
            install_pypi_packages(client_schema_only, ["roman"]), ""
        )

    def test_install_pypi_packages_missing_or_null_properties(self):
        empty_result = mock.Mock()
        empty_result.local_relation.data = b""
        empty_proto = pb2.Relation(local_relation=pb2.LocalRelation())
        for bad_props in (
            None,
            {},
            {"sql_command_result": None},
            {"sql_command_result": empty_result},
            {"sql_command_result": empty_proto},
        ):
            with self.subTest(bad_props=bad_props):
                client = mock.Mock()
                client.execute_command.return_value = (None, bad_props, None)
                with self.assertRaisesRegex(
                    RuntimeError,
                    "Unexpected response structure: missing binary data.",
                ):
                    install_pypi_packages(client, ["roman"])


class PackageBuildWhiteoutTest(unittest.TestCase):

    @staticmethod
    def _find_python_with_setuptools() -> str | None:
        candidates = [sys.executable]
        sys_python3 = shutil.which("python3")
        if sys_python3 and sys_python3 not in candidates:
            candidates.append(sys_python3)
        for candidate in candidates:
            probe = subprocess.run(
                [
                    candidate,
                    "-c",
                    "import setuptools, setuptools.command.bdist_wheel",
                ],
                capture_output=True,
                check=False,
            )
            if probe.returncode == 0:
                return candidate
        return None

    @pytest.mark.slow
    def test_sdist_and_wheel_exclude_oci_whiteouts_and_stale_egg_info(self):
        python_exe = self._find_python_with_setuptools()
        if python_exe is None:
            self.skipTest("setuptools with bdist_wheel not available")

        repo_root = Path(__file__).resolve().parents[2]
        with tempfile.TemporaryDirectory() as tmp:
            work_dir = Path(tmp) / "src"
            work_dir.mkdir()
            for name in (
                "setup.py",
                "setup.cfg",
                "pyproject.toml",
                "README.md",
                "LICENSE",
            ):
                src = repo_root / name
                if src.exists():
                    shutil.copy2(src, work_dir / name)
            shutil.copytree(repo_root / "google", work_dir / "google")

            # Simulate overlayfs .wh..wh..opq whiteout markers and stale
            # egg-info files left in an existing working tree before building.
            egg_info = work_dir / "google_cloud_spark_connect.egg-info"
            egg_info.mkdir()
            (egg_info / ".wh..wh..opq").write_bytes(b"")
            (egg_info / "stale.txt").write_text("stale\n", encoding="utf-8")
            (egg_info / "SOURCES.txt").write_text(
                "README.md\n"
                "setup.py\n"
                "google/cloud/managed_spark_connect/__init__.py\n"
                "google_cloud_spark_connect.egg-info/.wh..wh..opq\n",
                encoding="utf-8",
            )
            (
                work_dir
                / "google"
                / "cloud"
                / "managed_spark_connect"
                / ".wh..wh..opq"
            ).write_bytes(b"")
            build_whiteout = (
                work_dir / "build" / "lib" / "google" / ".wh..wh..opq"
            )
            build_whiteout.parent.mkdir(parents=True)
            build_whiteout.write_bytes(b"")

            subprocess.run(
                [python_exe, "setup.py", "sdist", "bdist_wheel"],
                cwd=work_dir,
                check=True,
                capture_output=True,
                text=True,
            )

            self.assertFalse((egg_info / ".wh..wh..opq").exists())
            self.assertFalse((egg_info / "stale.txt").exists())
            self.assertFalse(build_whiteout.exists())
            sources_txt = (egg_info / "SOURCES.txt").read_text(encoding="utf-8")
            self.assertNotIn(".wh.", sources_txt)
            self.assertNotIn("stale.txt", sources_txt)

            sdists = list((work_dir / "dist").glob("*.tar.gz"))
            self.assertEqual(len(sdists), 1)
            with tarfile.open(sdists[0], "r:gz") as tar:
                tar_names = tar.getnames()
            self.assertFalse(
                any(
                    ".wh." in name or name.endswith("stale.txt")
                    for name in tar_names
                ),
                tar_names,
            )

            wheels = list((work_dir / "dist").glob("*.whl"))
            self.assertEqual(len(wheels), 1)
            with zipfile.ZipFile(wheels[0]) as whl:
                whl_names = whl.namelist()
                record = next(
                    n for n in whl_names if n.endswith(".dist-info/RECORD")
                )
                record_text = whl.read(record).decode("utf-8")
            self.assertFalse(
                any(
                    ".wh." in name or name.endswith("stale.txt")
                    for name in whl_names
                ),
                whl_names,
            )
            self.assertNotIn(".wh.", record_text)
            self.assertNotIn("stale.txt", record_text)
