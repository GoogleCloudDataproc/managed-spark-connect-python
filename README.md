# Managed Spark Connect Client

A wrapper of the Apache [Spark Connect](https://spark.apache.org/spark-connect/)
client with additional functionalities that allow applications to communicate
with a remote Managed Spark Session using the Spark Connect protocol without
requiring additional steps.

## Install

For notebooks and interactive development, install with the `client` and
`interactive` extras to get the lightweight `pyspark-client` package along with
the interactive extras (`explore_dataframe()`, `%dpip`, `%%sparksql`, and `%cellmonitor`):

```sh
pip install 'google-cloud-spark-connect[client,interactive]'
```

Other installation options:

* `pip install 'google-cloud-spark-connect[client]'`: Installs `pyspark-client`
  without the interactive extras (for standalone scripts or applications).
* `pip install 'google-cloud-spark-connect[spark]'` (or
  `'[spark,interactive]'`): Installs the full `pyspark[connect]` distribution
  instead of `pyspark-client`, for environments that also need a local Spark JVM
  or already have full `pyspark` installed.
* `pip install google-cloud-spark-connect` (or `'[interactive]'`): Does not
  install a Spark package, relying on whichever `pyspark` or `pyspark-client` is
  already present in your environment (such as pre-installed Dataproc or Colab
  runtime images). Use this in Dataproc batch and Serverless runtimes, which
  must keep their bundled `pyspark`.

> **Note:** Avoid installing both `pyspark` and `pyspark-client` in the same
> Python environment. Both packages write to the `pyspark` module namespace, so
> mixing them can cause version skew or break the remaining package if one is
> later uninstalled. In particular, never combine the `client` and `spark`
> extras (`'[client,spark]'`).

### Python versions

This package requires Python 3.10 or later. To use Python UDFs (including
`applyInPandas`, `mapInPandas`, and similar APIs), the client's Python minor
version must match the Python of the Managed Spark runtime the session runs on,
for example Python 3.12 for runtime 3.0. The client warns when they differ.

## Uninstall

```sh
pip uninstall google-cloud-spark-connect pyspark-client
```

`pip uninstall` never removes dependencies, so this also names the
`pyspark-client` that the `client` extra installed. If you installed the `spark`
extra instead, uninstall `pyspark` too if nothing else needs it.

## Setup

This client requires permissions to
manage [Managed Spark Sessions and Runtime Profiles (formerly known as Session Templates)](https://cloud.google.com/dataproc-serverless/docs/concepts/iam).

If you are running the client outside of Google Cloud, you need to provide
authentication credentials. Set the `GOOGLE_APPLICATION_CREDENTIALS` environment
variable to point to
your [Application Credentials](https://cloud.google.com/docs/authentication/provide-credentials-adc)
file.

You can specify the project and region either via environment variables or directly
in your code using the builder API:

* Environment variables: `GOOGLE_CLOUD_PROJECT` and `GOOGLE_CLOUD_REGION`
* Builder API: `.projectId()` and `.location()` methods (recommended)

## Usage

1. Install the latest version of Managed Spark Connect:

   ```sh
   pip install -U 'google-cloud-spark-connect[client,interactive]'
   ```

2. Add the required imports into your PySpark application or notebook and start
   a Spark session using the fluent API:

   ```python
   from google.cloud.managed_spark_connect import ManagedSparkSession
   spark = ManagedSparkSession.builder.getOrCreate()
   ```

3. You can configure Spark properties using the `.config()` method:

   ```python
   from google.cloud.managed_spark_connect import ManagedSparkSession
   spark = ManagedSparkSession.builder.config('spark.executor.memory', '4g').config('spark.executor.cores', '2').getOrCreate()
   ```

4. For advanced configuration, you can use the `Session` class to customize
   settings like subnetwork or other environment configurations:

   ```python
   from google.cloud.managed_spark_connect import ManagedSparkSession
   from google.cloud.dataproc_v1 import Session
   session_config = Session()
   session_config.environment_config.execution_config.subnetwork_uri = '<subnet>'
   session_config.runtime_config.version = '3.0'
   spark = ManagedSparkSession.builder.projectId('my-project').location('us-central1').sessionConfig(session_config).getOrCreate()
   ```

### Runtime versions

Sessions run on Managed Spark runtime 3.0 unless you choose another version
with `runtimeVersion()` or `Session.runtime_config.version`. Spark Connect
supports clients whose PySpark minor version is the same as or older than the
runtime's Spark version, but not newer, and Python UDFs require matching Python
minor versions:

| Runtime | Spark | Python | Install                                                          |
|---------|-------|--------|------------------------------------------------------------------|
| 3.0     | 4.0   | 3.12   | `pip install 'google-cloud-spark-connect[client]'`               |
| 4.0     | 4.2   | 3.13   | `pip install google-cloud-spark-connect 'pyspark-client~=4.2.0'` |

The `client` and `spark` extras install PySpark 4.0, which works with both
runtimes, but only has the APIs of Spark 4.0. To use newer APIs on runtime 4.0,
install a newer PySpark instead of the extras, for example in a fresh Python
3.13 environment:

```sh
pip install google-cloud-spark-connect 'pyspark-client~=4.2.0'
```

```python
from google.cloud.managed_spark_connect import ManagedSparkSession

spark = (
    ManagedSparkSession.builder.runtimeVersion('4.0')
    .subnetwork('default')
    .getOrCreate()
)
```

The client warns when the installed PySpark is newer than the session runtime's
Spark, or the Python version does not match.

Runtime 4.0 notes (see the
[Managed Spark runtime 4.0 documentation](https://docs.cloud.google.com/managed-spark/docs/concepts/versions/spark-runtime-4.0)):

* **Subnetwork required:** Runtime 4.0 requires an IPv4-only subnetwork via
  `.subnetwork()`, `MANAGED_SPARK_CONNECT_SUBNET`, or `.runtimeProfile()`.
* **Default catalog:** Runtime 4.0 defaults `spark.sql.defaultCatalog` to the
  BigLake Iceberg `default_catalog`, which has no default namespace. Unqualified
  single-part DDL like `CREATE TABLE foo` therefore fails; qualify the namespace
  or pass `.config('spark.sql.defaultCatalog', 'spark_catalog')`.
  `MANAGED_SPARK_CONNECT_DEFAULT_DATASOURCE=bigquery` sets this automatically.
* **Remote PyPI installation:** `%dpip` and `spark.addArtifacts(..., pypi=True)`
  are not yet supported on runtime 4.0.

### Builder Configuration

The `ManagedSparkSession.builder` provides a fluent API to configure the session. Below is a list of available methods:

| Method | Description |
|--------|-------------|
| `config(key, value)` | Sets a Spark configuration property. |
| `sessionConfig(session_config)` | Sets the [Dataproc Session](https://docs.cloud.google.com/python/docs/reference/dataproc/latest/google.cloud.dataproc_v1.types.Session) configuration object. |
| `sessionId(session_id)` | Sets a custom session ID for creating or reusing sessions. |
| `idleTtl(duration)` | Sets the idle time-to-live (idle TTL) for the session using a `datetime.timedelta` object. |
| `label(key, value)` | Adds a single label to the session. |
| `labels(labels)` | Adds multiple labels to the session. |
| `location(location)` | Sets the Google Cloud region. |
| `projectId(project_id)` | Sets the Google Cloud project ID. |
| `runtimeProfile(profile)` | Sets the Runtime Profile to use. |
| `runtimeVersion(version)` | Sets the Managed Spark runtime version (e.g., `"3.0"`, `"4.0"`). |
| `serviceAccount(account)` | Sets the service account for the session. |
| `sessionTemplate(profile)` | Alias for `runtimeProfile(profile)`. |
| `subnetwork(subnet)` | Sets the subnetwork URI for the session. |
| `ttl(duration)` | Sets the time-to-live (TTL) for the session using a `datetime.timedelta` object. |
| `instrumentation(inst)` | Records what the library does on your behalf; see [Instrumentation (opt-in)](#instrumentation-opt-in). |
| `showOperationLinks(enabled)` | Show each query's Spark UI link (default `True`). Links only appear in notebooks and interactive terminals; `False` hides them there too. |
| `showProgressBar(enabled)` | Show session-creation and query progress bars (default `True`). Like links, they only appear in notebooks and interactive terminals. |
| `progressBarLeave(leave)` | Keep a query's progress bar on screen once it finishes (default `False`). |

The three display settings apply when `getOrCreate()` creates or attaches to a session, not to a session it reuses from this process.

### Configuration (environment variables)

These environment variables change how the client behaves.

| Variable | Default | Effect |
|----------|---------|--------|
| `MANAGED_SPARK_CONNECT_REPLAY_ON_POSITION_LOST` | `1` | When a read query (`collect`, `toPandas`, `count`, ...) fails with `INVALID_CURSOR.POSITION_NOT_AVAILABLE` because the server no longer buffers the result the client has to resume from, re-run it once under a new operation id and log a `WARNING`. Commands (writes, DDL) are never re-run, and neither are queries whose plan contains a UDF, UDTF, `mapInPandas`, `mapInArrow` or `applyInPandas`, or that come from `foreach` or `foreachPartition`, since re-running them re-runs any side effects of that code. UDFs only called by name (registered with `spark.udf.register` and called from SQL) aren't detected. Set to `0` to disable, e.g. for queries that are expensive or not deterministic, or that call side-effecting UDFs by name. Read when the session is created. |
| `MANAGED_SPARK_CONNECT_WS_SILENCE_LIMIT_S` | `150` | Cut the proxy WebSocket connection if a query's result stream (a reattachable `ExecutePlan` or `ReattachExecute`) has been waiting this many seconds for its next response and nothing at all was received, so a wedged stream behind an open WebSocket fails and pyspark reattaches instead of hanging or hitting `INVALID_HANDLE.OPERATION_ABANDONED`. By default the server sends progress updates while tasks run and ends these streams every 2 minutes (`spark.connect.execute.reattachable.senderMaxStreamDuration`) even when it has nothing to send; keep custom values above `senderMaxStreamDuration` so idle streams are not cut prematurely. Other RPCs, such as a long `AnalyzePlan`, and result streams that nobody is reading from don't count. The check runs on each 60 s WebSocket receive poll, so the cut happens between this limit and the limit plus 60 s (150–210 s by default, before Spark's 5-minute default `detachedTimeout`). Set to `0` to disable. |
| `MANAGED_SPARK_CONNECT_LIVENESS_TTL_SECONDS` | unset | Before an RPC, the client checks that the Dataproc session is still alive. Once a check finds it `ACTIVE`, that answer is reused for this many seconds: unset or negative reuses it until an RPC fails, `0` checks before every RPC. A failed RPC always triggers a fresh check. The session only counts as gone when Dataproc reports it not found or in a terminal state; when the check itself fails (for example during a control-plane outage), the RPC proceeds. An RPC on a gone session raises `SessionNotActiveError` (a `RuntimeError`, from `google.cloud.managed_spark_connect.exceptions`) saying what Dataproc reported, e.g. `FAILED` and why. |
| `MANAGED_SPARK_CONNECT_SESSION_START_RETRIES` | `1` | `getOrCreate()` makes a new session's first RPC itself, and if that fails and Dataproc reports the session gone (failed or terminated before it could be used), creates another session in its place, this many times, logging a `WARNING`. Only for generated session IDs: a session created with `sessionId()` raises `SessionNotActiveError` instead. `0` disables retrying. |
| `GRPC_VERBOSITY` | `ERROR` | gRPC's own variable. If it is unset when this package is imported, and gRPC hasn't initialized a channel or server yet (including when another package such as `google.cloud.dataproc_v1` was imported first), the package sets it to `ERROR` for the whole process to silence gRPC's informational fork messages. Set it yourself to override. |
| `MANAGED_SPARK_CONNECT_LOG_LEVEL` | unset | A level name (`DEBUG`, `INFO`, ...) or a positive number for the `google.cloud.managed_spark_connect` loggers. If the root logger has no handlers when the package is imported, the library logs to stderr itself, and its records then don't reach root handlers configured later: configure logging before importing the package to send them elsewhere. The library never configures the root logger. Setting it also lets pyspark print its query-context JSON for failed queries (see `SPARK_CONNECT_LOG_LEVEL`). |
| `SPARK_CONNECT_LOG_LEVEL` | unset | pyspark's own variable. Unless it or `MANAGED_SPARK_CONNECT_LOG_LEVEL` is set, creating a session silences pyspark's `SQLQueryContextLogger` and `DataFrameQueryContextLogger`, which otherwise print a JSON dump to stderr for every failed query. This applies to the whole process. |
| `MANAGED_SPARK_CONNECT_SHOW_OPERATION_LINKS` | `true` | Default for `showOperationLinks()`. |
| `MANAGED_SPARK_CONNECT_PROGRESS_BAR` | `true` | Default for `showProgressBar()`. |
| `MANAGED_SPARK_CONNECT_PROGRESS_BAR_LEAVE` | `false` | Default for `progressBarLeave()`. |
| `MANAGED_SPARK_CONNECT_DATAPROC_TRANSPORT` | `grpc` | Transport for Dataproc control-plane calls (`grpc` or `rest`). Pair `rest` with `GOOGLE_CLOUD_DATAPROC_API_ENDPOINT=dataproc.googleapis.com` in environments whose egress allowlists permit `dataproc.googleapis.com` but not regional `*-dataproc.googleapis.com` hostnames. |

### Reusing Named Sessions Across Notebooks

Named sessions allow you to share a single Spark session across multiple notebooks, improving efficiency by avoiding repeated session startup times and reducing costs.

To create or connect to a named session:

1. Create a session with a custom ID in your first notebook:

   ```python
   from google.cloud.managed_spark_connect import ManagedSparkSession
   session_id = 'my-ml-pipeline-session'
   spark = ManagedSparkSession.builder.sessionId(session_id).getOrCreate()
   df = spark.createDataFrame([(1, 'data')], ['id', 'value'])
   df.show()
   ```

2. Reuse the same session in another notebook by specifying the same session ID:

   ```python
   from google.cloud.managed_spark_connect import ManagedSparkSession
   session_id = 'my-ml-pipeline-session'
   spark = ManagedSparkSession.builder.sessionId(session_id).getOrCreate()
   df = spark.createDataFrame([(2, 'more-data')], ['id', 'value'])
   df.show()
   ```

3. Session IDs must be 4-63 characters long, start with a lowercase letter, contain only lowercase letters, numbers, and hyphens, and not end with a hyphen.

4. Named sessions persist until explicitly terminated or reach their configured TTL.

5. If a session with the specified ID is already in a `TERMINATED` or `FAILED` state (or is `TERMINATING`), the client emits a warning, deletes the old session, and creates a new session with the same ID. Deleting the old session removes its previous metadata and Spark UI history from Dataproc, though logs remain available in Cloud Logging.

### Instrumentation (opt-in)

The library can record what it does on your behalf — Dataproc session
lifecycle steps, every Spark Connect gRPC call (with and without the local
proxy's overhead), the proxy's own connections, and the client-side plan and
result conversions — as timed *spans*. It is off by default; opt in via
`ManagedSparkSession.builder.instrumentation(...)` or the
`MANAGED_SPARK_CONNECT_INSTRUMENTATION_FILE` and
`MANAGED_SPARK_CONNECT_INSTRUMENTATION_LOG` environment variables.

Without instrumentation the session still hooks a few pyspark client methods
on its own client (operation ids and links, progress bars, the
`INVALID_CURSOR.POSITION_NOT_AVAILABLE` replay, and
`INVALID_HANDLE.OPERATION_ABANDONED` error guidance; see
[Configuration](#configuration-environment-variables)) and coalesces the
`ReleaseExecute` RPCs of its result streams.

See [docs/instrumentation.md](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/blob/main/docs/instrumentation.md)
for usage, the API, the record schema, and the span and event catalogues.

### Interactive Extras

For notebooks and other interactive use, include the `interactive` extra (along
with `client` or `spark`, unless PySpark is already in your environment):

```sh
pip install 'google-cloud-spark-connect[client,interactive]'
```

When you import the package inside an IPython kernel, it then automatically sets
up a few interactive conveniences:

- `explore_dataframe()` from
  [google-colabsqlviz](https://pypi.org/project/google-colabsqlviz/) is injected
  into your notebook globals.
- The [`%dpip` and `%%sparksql`](#bundled-magics) magics are loaded.
- `%cellmonitor` from
  [managed-spark-cell-monitoring](https://pypi.org/project/managed-spark-cell-monitoring/)
  is loaded automatically. On supported Spark Connect runtimes it renders an
  inline cell monitoring widget and suppresses the legacy per-operation links
  and `tqdm` progress bars, falling back automatically on unsupported runtimes.

```python
import google.cloud.managed_spark_connect  # extras load here
```

Each extra is only set up if its dependency is importable, so without the
`interactive` extra you get whichever of them your environment already happens
to provide. On import, a single line lists the extras that were loaded.

The extras won't override anything you've already set up, for example if `explore_dataframe` is already present, or `%%sparksql` was loaded from somewhere else, it is left alone.

#### Opting out

To opt out of cell monitoring while keeping the other interactive extras, run `%cellmonitor off` (or set `MANAGED_SPARK_CELL_MONITORING_ENABLED=0` before starting the kernel). To disable all auto-loaded interactive extras:

Set the environment variable before starting the kernel:

```sh
export MANAGED_SPARK_CONNECT_ENABLE_EXTRAS=false
```

Alternatively, configure it through IPython, either persistently in
`~/.ipython/profile_default/ipython_config.py`:

```python
c.ManagedSparkConnect.enable_extras = False
```

Or at runtime:

```python
%config ManagedSparkConnect.enable_extras = False
```

An explicit IPython setting takes precedence over the environment variable.

To control individual extras through IPython config (or `%config`), set any of
`enable_explore_dataframe`, `enable_dpip`, `enable_sparksql`, or
`enable_cellmonitor` on `ManagedSparkConnect`. Each defaults to `None` (inherit
`enable_extras`), and an explicit `True` or `False` overrides `enable_extras`
(so setting a per-extra option to `True` also overrides
`MANAGED_SPARK_CONNECT_ENABLE_EXTRAS=false`). Auto-loaded `%dpip` and
`%%sparksql` are registered via their submodules rather than the umbrella
`google.cloud.managed_spark_magics` extension, so disable or unload them with
`%config` rather than `%unload_ext google.cloud.managed_spark_magics`:

```python
c.ManagedSparkConnect.enable_explore_dataframe = False
c.ManagedSparkConnect.enable_cellmonitor = False
```

### Bundled Magics

These are loaded with the interactive extras, or explicitly with
`%load_ext google.cloud.managed_spark_magics` (and `%load_ext managed_spark_cell_monitoring.spark_connect` for `%cellmonitor`).

#### `%dpip`

Installs PyPI packages on the session's driver and executors, so your UDFs can
import them:

```python
%dpip install spacy==3.8.4 torch
```

See [docs/dpip.md](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/blob/main/docs/dpip.md)
for details.

#### `%%sparksql`

Runs Spark SQL against the active session and displays the result as a table,
with `:name` binding notebook variables as SQL values:

```python
%%sparksql
SELECT * FROM IDENTIFIER(:table) WHERE id > :min_id
```

See [docs/sparksql.md](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/blob/main/docs/sparksql.md)
for options, passing Python values (including `IDENTIFIER()` for table names)
and more.

## Migrating from dataproc-spark-connect

The `dataproc-spark-connect` package has been renamed to `google-cloud-spark-connect`. This is a breaking change with no compatibility shims — you need to update your code in the following places when you switch to the new package.

### 1. Update the package you install

`dataproc-spark-connect` previously pulled in full `pyspark` by default. When
upgrading an existing environment in-place, use the `spark` extra so `pip`
reuses your existing `pyspark` installation without installing `pyspark-client`
alongside it (along with `interactive` for the interactive extras):

```sh
# Before
pip install dataproc-spark-connect

# After (upgrading an existing environment with pyspark already installed)
pip install 'google-cloud-spark-connect[spark,interactive]'
```

In a fresh environment (or after running `pip uninstall dataproc-spark-connect pyspark`),
prefer the lightweight `client` extra instead:

```sh
pip install 'google-cloud-spark-connect[client,interactive]'
```

### 2. Update your imports and session class

`google.cloud.dataproc_spark_connect` is now `google.cloud.managed_spark_connect`, and `DataprocSparkSession` is now `ManagedSparkSession`:

```python
# Before
from google.cloud.dataproc_spark_connect import DataprocSparkSession
spark = DataprocSparkSession.builder.getOrCreate()

# After
from google.cloud.managed_spark_connect import ManagedSparkSession
spark = ManagedSparkSession.builder.getOrCreate()
```

If you use the Jupyter magic commands, `google.cloud.dataproc_magics` is now `google.cloud.managed_spark_magics` and `DataprocMagics` is now `ManagedSparkMagics` (the `%dpip` magic itself is unchanged).

### 3. Rename `dataprocSessionConfig(...)` and `dataprocSessionId(...)` calls

These builder methods drop the `dataproc` prefix — they take the same arguments and behave identically, only the names change:

```python
# Before
spark = (
    DataprocSparkSession.builder
        .dataprocSessionId('my-session')
        .dataprocSessionConfig(session_config)
        .getOrCreate()
)

# After
spark = (
    ManagedSparkSession.builder
        .sessionId('my-session')
        .sessionConfig(session_config)
        .getOrCreate()
)
```

### 4. Rename any `DATAPROC_SPARK_CONNECT_*` environment variables

If you set any of the library's own environment variables (as opposed to standard GCP ones like `GOOGLE_CLOUD_PROJECT`), rename the `DATAPROC_SPARK_CONNECT_` prefix to `MANAGED_SPARK_CONNECT_`:

| Before | After |
|--------|-------|
| `DATAPROC_SPARK_CONNECT_SERVICE_ACCOUNT` | `MANAGED_SPARK_CONNECT_SERVICE_ACCOUNT` |
| `DATAPROC_SPARK_CONNECT_SUBNET` | `MANAGED_SPARK_CONNECT_SUBNET` |
| `DATAPROC_SPARK_CONNECT_AUTH_TYPE` | `MANAGED_SPARK_CONNECT_AUTH_TYPE` |
| `DATAPROC_SPARK_CONNECT_TTL_SECONDS` | `MANAGED_SPARK_CONNECT_TTL_SECONDS` |
| `DATAPROC_SPARK_CONNECT_IDLE_TTL_SECONDS` | `MANAGED_SPARK_CONNECT_IDLE_TTL_SECONDS` |
| `DATAPROC_SPARK_CONNECT_SESSION_TERMINATE_AT_EXIT` | `MANAGED_SPARK_CONNECT_SESSION_TERMINATE_AT_EXIT` |
| `DATAPROC_SPARK_CONNECT_DEFAULT_DATASOURCE` | `MANAGED_SPARK_CONNECT_DEFAULT_DATASOURCE` |
| `DATAPROC_SPARK_CONNECT_ACTIVE_SESSION_FILE_PATH` | `MANAGED_SPARK_CONNECT_ACTIVE_SESSION_FILE_PATH` |

Note that `GOOGLE_CLOUD_DATAPROC_API_ENDPOINT` and other variables naming the actual Dataproc API (not this library's own config) are unchanged.

## Developing

For development instructions see [guide](DEVELOPING.md).

## Contributing

We'd love to accept your patches and contributions to this project. There are
just a few small guidelines you need to follow.

### Contributor License Agreement

Contributions to this project must be accompanied by a Contributor License
Agreement. You (or your employer) retain the copyright to your contribution;
this simply gives us permission to use and redistribute your contributions as
part of the project. Head over to <https://cla.developers.google.com> to see
your current agreements on file or to sign a new one.

You generally only need to submit a CLA once, so if you've already submitted one
(even if it was for a different project), you probably don't need to do it
again.

### Code reviews

All submissions, including submissions by project members, require review. We
use GitHub pull requests for this purpose. Consult
[GitHub Help](https://help.github.com/articles/about-pull-requests/) for more
information on using pull requests.
