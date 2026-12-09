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

"""Managed Spark magic implementations."""

import shlex
from IPython.core.magic import (Magics, magics_class, line_magic)


@magics_class
class ManagedSparkMagics(Magics):

    def __init__(
        self,
        shell,
        **kwargs,
    ):
        super().__init__(shell, **kwargs)

    @line_magic
    def dpip(self, line):
        """
        Custom magic to install pip packages as Spark Connect artifacts.
        Usage: %dpip install pandas numpy
        """
        try:
            args = shlex.split(line)
            packages, session = self._check_preconditions(args)

            print(f"Installing packages: {packages}")
            output = self._run_command(packages, session)

            if output:
                print(output)
            print("Finished installing packages.")
        except Exception as e:
            raise RuntimeError(f"Failed to install packages: {e}") from e

    def _check_preconditions(self, args):
        # Imported here rather than at module scope: google.cloud
        # .managed_spark_connect loads this extension from its own __init__,
        # so a module-level import back into it would be circular.
        from google.cloud.managed_spark_connect import ManagedSparkSession

        if not args or args[0] != "install":
            raise RuntimeError("Usage: %dpip install <package1> <package2> ...")

        packages = args[1:]  # remove `install`

        if not packages:
            raise RuntimeError("Error: No packages specified.")

        if any(pkg.startswith("-") for pkg in packages):
            raise RuntimeError("Error: Flags are not currently supported.")

        sessions = [
            (key, value)
            for key, value in self.shell.user_ns.items()
            if isinstance(value, ManagedSparkSession)
        ]

        if not sessions:
            raise RuntimeError(
                "Error: No active Managed Spark Session found. Please create one first."
            )
        if len(sessions) > 1:
            raise RuntimeError(
                "Error: Found more than one active Managed Spark Sessions."
            )

        ((name, session),) = sessions
        print(f"Active session found: {name}")
        return packages, session

    def _run_command(self, packages, session):
        from google.cloud.managed_spark_connect.pypi_artifacts import (
            install_pypi_packages,
        )

        return install_pypi_packages(
            session.client,
            packages,
            validate=False,
            command=session._pypi_install_command(),
        )


def load_ipython_extension(ipython):
    ipython.register_magics(ManagedSparkMagics)


def unload_ipython_extension(ipython):
    magics_mgr = getattr(ipython, "magics_manager", None)
    magics = getattr(magics_mgr, "magics", None)
    if isinstance(magics, dict):
        line_magics = magics.get("line")
        if isinstance(line_magics, dict):
            owner = getattr(line_magics.get("dpip"), "__self__", None)
            if isinstance(owner, ManagedSparkMagics):
                del line_magics["dpip"]
