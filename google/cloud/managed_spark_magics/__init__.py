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

from . import magics, sparksql
from .magics import ManagedSparkMagics


def _is_loaded(ipython, ext_name):
    ext_mgr = getattr(ipython, "extension_manager", None)
    loaded = getattr(ext_mgr, "loaded", None)
    return isinstance(loaded, (set, dict, list, tuple)) and ext_name in loaded


def load_ipython_extension(ipython):
    if not _is_loaded(ipython, magics.__name__):
        magics.load_ipython_extension(ipython)
    # %%sparksql is implemented as a standalone extension in `.sparksql` so it
    # can be cleanly split out into a separate project later; delegate to it
    # here so `%load_ext google.cloud.managed_spark_magics` loads both.
    if not _is_loaded(ipython, sparksql.__name__):
        sparksql.load_ipython_extension(ipython)


def unload_ipython_extension(ipython):
    # If a sub-extension was also loaded in its own right, it stays until that
    # extension is unloaded. Removing it here would leave IPython believing it
    # is still loaded, so a later `%load_ext` of it would do nothing.
    if not _is_loaded(ipython, magics.__name__):
        magics.unload_ipython_extension(ipython)
    if not _is_loaded(ipython, sparksql.__name__):
        sparksql.unload_ipython_extension(ipython)
