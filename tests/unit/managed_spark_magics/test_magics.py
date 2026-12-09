# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import io
import unittest
from contextlib import redirect_stdout
from unittest import mock

import pyarrow as pa
from pyspark.errors.exceptions.connect import UnknownException
import pyspark.sql.connect.proto as pb2
from google.cloud.managed_spark_connect import ManagedSparkSession
from google.cloud.managed_spark_connect.pypi_artifacts import (
    INSTALL_PACKAGES_COMMAND,
    PIP_INSTALL_COMMAND,
)
from google.cloud.managed_spark_magics import ManagedSparkMagics
from IPython.core.interactiveshell import InteractiveShell
from traitlets.config import Config


class ManagedSparkMagicsTest(unittest.TestCase):

    def setUp(self):
        self.shell = mock.create_autospec(InteractiveShell, instance=True)
        self.shell.user_ns = {}
        self.shell.config = Config()
        self.magics = ManagedSparkMagics(shell=self.shell)

    def _create_mock_arrow_binary(self, lines: list[str]) -> bytes:
        schema = pa.schema([pa.field("output", pa.string())])
        table = pa.Table.from_arrays([lines], schema=schema)
        sink = pa.BufferOutputStream()
        with pa.ipc.RecordBatchStreamWriter(sink, table.schema) as writer:
            writer.write_table(table)
        return sink.getvalue()

    def test_dpip_with_flags(self):
        with self.assertRaisesRegex(
            RuntimeError, "Error: Flags are not currently supported."
        ):
            self.magics.dpip("install --upgrade numpy")

    def test_dpip_no_install(self):
        with self.assertRaisesRegex(
            RuntimeError, "Usage: %dpip install <package1> <package2> ..."
        ):
            self.magics.dpip("pandas numpy")

    def test_dpip_invalid_command(self):
        with self.assertRaisesRegex(
            RuntimeError, "Usage: %dpip install <package1> <package2> ..."
        ):
            self.magics.dpip("foo bar")

    def test_dpip_no_session(self):
        with self.assertRaisesRegex(
            RuntimeError, "Error: No active Managed Spark Session found"
        ):
            self.magics.dpip("install pandas")

    def test_dpip_multiple_sessions(self):
        mock_session = mock.Mock(spec=ManagedSparkSession)
        self.shell.user_ns["spark1"] = mock_session
        self.shell.user_ns["spark2"] = mock_session

        with self.assertRaisesRegex(
            RuntimeError,
            "Error: Found more than one active Managed Spark Sessions",
        ):
            self.magics.dpip("install pandas")

    def test_dpip_no_packages_specified(self):
        with self.assertRaisesRegex(
            RuntimeError, "Error: No packages specified"
        ):
            self.magics.dpip("install")

    def _make_mock_session(self, command: str = PIP_INSTALL_COMMAND):
        mock_session = mock.Mock(spec=ManagedSparkSession)
        mock_session.client = mock.Mock()
        mock_session._pypi_install_command.return_value = command
        return mock_session

    def test_dpip_install_packages_success(self):
        for expected_command in (PIP_INSTALL_COMMAND, INSTALL_PACKAGES_COMMAND):
            with self.subTest(command=expected_command):
                mock_session = self._make_mock_session(command=expected_command)

                properties = mock.Mock()
                binary_data = self._create_mock_arrow_binary(
                    ["Collecting pandas", "Successfully installed pandas"]
                )
                properties.sql_command_result.local_relation.data = binary_data
                mock_session.client.execute_command.return_value = (
                    None,
                    {"sql_command_result": properties.sql_command_result},
                    None,
                )

                self.shell.user_ns = {"spark": mock_session}

                f = io.StringIO()
                with redirect_stdout(f):
                    self.magics.dpip("install pandas numpy")

                mock_session.client.execute_command.assert_called_once()
                call_args = mock_session.client.execute_command.call_args[0][0]
                self.assertIsInstance(call_args, pb2.Command)
                self.assertEqual(
                    call_args.execute_external_command.command,
                    expected_command,
                )
                self.assertEqual(
                    call_args.execute_external_command.options["0"], "pandas"
                )
                self.assertEqual(
                    call_args.execute_external_command.options["1"], "numpy"
                )

                output = f.getvalue()
                self.assertIn(
                    "Installing packages: ['pandas', 'numpy']", output
                )
                self.assertIn("Collecting pandas", output)
                self.assertIn("Successfully installed pandas", output)
                self.assertIn("Finished installing packages.", output)

    def test_dpip_install_failure_runtime_4_server_exception(self):
        mock_session = self._make_mock_session(command=INSTALL_PACKAGES_COMMAND)
        mock_session.client.execute_command.side_effect = UnknownException(
            "Package installation failed with exit code 1:\n"
            "Error: Because dp-non-existent-package was not found in the "
            "package registry",
            reason="java.lang.RuntimeException",
            errorClass="",
            server_stacktrace="java.lang.RuntimeException\n\tat DataprocCommandRunner",
            display_server_stacktrace=True,
        )
        self.shell.user_ns["spark"] = mock_session

        with self.assertRaises(RuntimeError) as ctx:
            self.magics.dpip("install dp-non-existent-package")
        self.assertIn(
            "Package installation failed with exit code 1:",
            str(ctx.exception),
        )
        self.assertIn(
            "not found in the package registry",
            str(ctx.exception),
        )
        self.assertNotIn("JVM stacktrace:", str(ctx.exception))

    def test_dpip_install_empty_output(self):
        mock_session = self._make_mock_session(command=INSTALL_PACKAGES_COMMAND)
        properties = mock.Mock()
        properties.sql_command_result.local_relation.data = (
            self._create_mock_arrow_binary([])
        )
        mock_session.client.execute_command.return_value = (
            None,
            {"sql_command_result": properties.sql_command_result},
            None,
        )
        self.shell.user_ns["spark"] = mock_session

        f = io.StringIO()
        with redirect_stdout(f):
            self.magics.dpip("install roman")
        self.assertEqual(
            f.getvalue().splitlines(),
            [
                "Active session found: spark",
                "Installing packages: ['roman']",
                "Finished installing packages.",
            ],
        )

    def test_dpip_install_failure(self):
        mock_session = self._make_mock_session()

        # Create a mock for the properties object with failure message
        properties = mock.Mock()
        binary_data = self._create_mock_arrow_binary(
            [
                "Pip install failed with non-zero exit code",
                "ERROR: some pip error",
            ]
        )

        properties.sql_command_result.local_relation.data = binary_data
        mock_session.client.execute_command.return_value = (
            None,
            {"sql_command_result": properties.sql_command_result},
            None,
        )

        self.shell.user_ns["spark"] = mock_session

        with self.assertRaisesRegex(
            RuntimeError, "Failed to install packages: Pip install failed"
        ):
            self.magics.dpip("install non-existent-package")

    def test_dpip_install_io_exception_failure(self):
        mock_session = self._make_mock_session()
        properties = mock.Mock()
        properties.sql_command_result.local_relation.data = (
            self._create_mock_arrow_binary(
                ["Pip install failed: IOException during pip install process"]
            )
        )
        mock_session.client.execute_command.return_value = (
            None,
            {"sql_command_result": properties.sql_command_result},
            None,
        )
        self.shell.user_ns["spark"] = mock_session

        with self.assertRaisesRegex(
            RuntimeError,
            "Failed to install packages: Pip install failed: IOException",
        ):
            self.magics.dpip("install roman")

    def test_dpip_unexpected_response(self):
        mock_session = self._make_mock_session()
        # Return response without 'sql_command_result'
        mock_session.client.execute_command.return_value = (None, {}, None)
        self.shell.user_ns["spark"] = mock_session

        with self.assertRaisesRegex(
            RuntimeError, "Unexpected response structure: missing binary data"
        ):
            self.magics.dpip("install pandas")


class DpipExtensionTest(unittest.TestCase):

    _EXTENSIONS = (
        "google.cloud.managed_spark_magics",
        "google.cloud.managed_spark_magics.magics",
    )

    def _reset(self):
        magics = self.ip.magics_manager.magics
        magics.get("line", {}).pop("dpip", None)
        for kind in ("line", "cell"):
            magics.get(kind, {}).pop("sparksql", None)
        for ext in self._EXTENSIONS:
            self.ip.extension_manager.loaded.discard(ext)

    def setUp(self):
        self.ip = InteractiveShell.instance()
        self._reset()

    def tearDown(self):
        self._reset()
        InteractiveShell.clear_instance()

    def test_standalone_load_and_unload_ext(self):
        magics = self.ip.magics_manager.magics
        self.ip.run_line_magic(
            "load_ext", "google.cloud.managed_spark_magics.magics"
        )
        self.assertIn("dpip", magics["line"])
        self.assertNotIn("sparksql", magics["line"])
        self.assertNotIn("sparksql", magics["cell"])

        self.ip.run_line_magic(
            "unload_ext", "google.cloud.managed_spark_magics.magics"
        )
        self.assertNotIn("dpip", magics["line"])

    def test_package_unload_keeps_separately_loaded_dpip(self):
        magics = self.ip.magics_manager.magics
        self.ip.run_line_magic(
            "load_ext", "google.cloud.managed_spark_magics.magics"
        )
        self.ip.run_line_magic("load_ext", "google.cloud.managed_spark_magics")
        self.ip.run_line_magic(
            "unload_ext", "google.cloud.managed_spark_magics"
        )
        self.assertIn("dpip", magics["line"])
        self.assertNotIn("sparksql", magics["cell"])

        self.ip.run_line_magic(
            "unload_ext", "google.cloud.managed_spark_magics.magics"
        )
        self.assertNotIn("dpip", magics["line"])


if __name__ == "__main__":
    unittest.main()
