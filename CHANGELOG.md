# Changelog

## [2.4.2](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/compare/v2.4.1...v2.4.2) (2026-12-10)


### Bug Fixes

* **ipython:** add per-extra interactive auto-load config ([#262](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/issues/262)) ([4bc29dc](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/commit/4bc29dc3c9693f0fff93e24b4997125a9f0e4248))
* **proxy:** surface WebSocket 401/403 auth errors and preserve session across sign-in ([#260](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/issues/260)) ([a5084f5](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/commit/a5084f5f98246aaef244f154eea2c531619dffda))

## [2.4.1](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/compare/v2.4.0...v2.4.1) (2026-12-08)


### Bug Fixes

* **auth:** invalidate cached ADC credentials and clients on file change or auth error ([#248](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/issues/248)) ([0dd0726](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/commit/0dd0726b421de41345e4eec7e9bb0bff05cfdb1f))
* **cell_monitoring:** forward ExecutePlanRequest to begin_operation ([#251](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/issues/251)) ([ee5353a](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/commit/ee5353a78f01ac0b4718600d9d3b25271e76c3de))
* **grpc:** silence fork noise after early grpc import and remaining forks ([#249](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/issues/249)) ([a446c74](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/commit/a446c74ed4064b53a8d3e4ac054e43ede6848502))
* **proxy:** authenticate local proxy connections via HTTP CONNECT ([#253](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/issues/253)) ([5cfa0c2](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/commit/5cfa0c203476afda07907dcf08efbf412f501fd6))
* **pypi:** dispatch InstallPackages on runtime 4.0 based on session version ([#257](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/issues/257)) ([64be54f](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/commit/64be54f8ef515cbdc04be98d3aa6f8d17d8ba223))

## [2.4.0](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/compare/v2.3.1...v2.4.0) (2026-12-02)


### Features

* integrate ManagedSparkSession with Spark Connect cell monitoring ([#237](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/issues/237)) ([cdbe7c5](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/commit/cdbe7c5ef39f616f19eb51bae6e2a981d5469dee))
* **packaging:** include managed-spark-cell-monitoring in interactive extra ([#246](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/issues/246)) ([f8d5f6e](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/commit/f8d5f6eddfe3d9e92c1b2d6c17e2be3a2a42d41e))


### Bug Fixes

* classify SQL DML/CTAS queries as eager in _sql_lazy_transformation ([#244](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/issues/244)) ([b21a663](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/commit/b21a6635bc24630c3f36ae13ef6f445cb643b4d8))
* **resilience:** cut silent streams before server detach timeout and clarify OPERATION_ABANDONED ([#238](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/issues/238)) ([c08191d](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/commit/c08191d4f85641d8ec23fb2307006d4e44d0f5e4))

## [2.3.1](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/compare/v2.3.0...v2.3.1) (2026-11-30)


### Bug Fixes

* **session:** support REST transport for Dataproc control plane ([#241](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/issues/241)) ([6002ec4](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/commit/6002ec44f5d5c887a1e17451629afa1f6ffb6399))

## [2.3.0](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/compare/v2.2.0...v2.3.0) (2026-11-19)


### Features

* support Managed Spark runtime 4.0 ([#233](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/issues/233)) ([c521c83](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/commit/c521c837dc0ddcb3fce14f0cdd5c5ec2aeaf1e81))


### Bug Fixes

* **session:** preserve 3.0+ runtimeProfile versions and warn when overriding pre-3.0 ([#234](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/issues/234)) ([b4546f5](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/commit/b4546f5a0c657fee7bc1b824a9ecb7d7343b6d65))


### Performance Improvements

* **session:** render Colab Enterprise session button without importing aiplatform ([#240](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/issues/240)) ([93cd280](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/commit/93cd280956690a131daacffd09f970a9245fe530))

## [2.2.0](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/compare/v2.1.1...v2.2.0) (2026-11-04)


### Features

* declare Requires-Python &gt;=3.10, warn on PySpark newer than the runtime, and test newer pyspark-client ([#226](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/issues/226)) ([b820d12](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/commit/b820d12351b563347f26b698cd95f2234da3daee))
* **instrumentation:** opt-in instrumentation of sessions, RPCs, proxy and client ([#210](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/issues/210)) ([5269a2b](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/commit/5269a2b62911861020e7442a4c6c001054248a81))


### Bug Fixes

* add runtimeProfile builder method and qualify short template names ([#227](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/issues/227)) ([bd4cf6c](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/commit/bd4cf6cd2a6201e4361b38df8cf7165be035357d))
* **hygiene:** eliminate gRPC fork/ReleaseExecute hazards and clean up logging and notebook output noise ([#217](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/issues/217)) ([6f1ec7e](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/commit/6f1ec7ed11b4e0c1450970b31362ad59c0a55111))
* **resilience:** recover from mid-stream drops, blackholed connections, slow-consumer ping timeouts, and transient guard errors ([#216](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/issues/216)) ([8d0491e](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/commit/8d0491e7592703915bf0e13643f8c6ce5a825be6))
* **session:** include root cause for invalid project, region, or session template ([#229](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/issues/229)) ([10cc871](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/commit/10cc871efd8175ccff828b36ab427ecb49ba99c0))
* **session:** notice, explain and replace a new session that fails to start ([#228](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/issues/228)) ([31a09e4](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/commit/31a09e44cad4544c3b9729e5788fc34b640fdbe6))
* sync pyink pin in requirements-dev.txt with pyink.yaml ([#230](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/issues/230)) ([95eb5a0](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/commit/95eb5a099d91948b107f4ca673c88d0defc08a8a))


### Performance Improvements

* eliminate per-RPC control-plane polling, cache auth/clients, and optimize proxy framing ([#211](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/issues/211)) ([6dc44d5](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/commit/6dc44d5dff66ed8923273ed8c946e06c1146f24f))

## [2.1.1](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/compare/v2.1.0...v2.1.1) (2026-10-28)


### Bug Fixes

* **deps:** lower ipython requirement to &gt;=7.34.0 for Colab Enterprise ([#209](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/issues/209)) ([2c9e2d8](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/commit/2c9e2d8309603eb46cefe10f9f992a23b12fc415))
* **session:** IDE-aware Data Agent Kit session links and compact session output ([#214](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/issues/214)) ([252fe26](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/commit/252fe26433b54a4ef4255eefd5015aa1292c4124))
* Use DataprocCommandRunner to run "pip install" ([#187](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/issues/187)) ([4c12a13](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/commit/4c12a137a717d489e9904ba4aabfe9a3d7cb7504))
* **windows:** support artifact uploads, PyPI installation, and VS Code IDE detection on Windows ([#218](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/issues/218)) ([597f8da](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/commit/597f8daa88d5c3ebd58c61358b44f3ff934e329d))

## [2.1.0](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/compare/v2.0.0...v2.1.0) (2026-10-20)


### Features

* **session:** transparently delete and recreate terminated custom-ID sessions ([#208](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/issues/208)) ([24415cf](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/commit/24415cfc8898e22f9726dc8f2270186de4fba02d))


### Bug Fixes

* do not override session template settings with env variables ([#212](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/issues/212)) ([d4e7417](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/commit/d4e741774dc242cf3a6872c7e0a1bcadfaca856c))

## [2.0.0](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/compare/v1.1.0...v2.0.0) (2026-10-16)


### ⚠ BREAKING CHANGES

* pyspark[connect] is no longer installed by default. Install google-cloud-spark-connect[client] (or [client,interactive] for notebooks), google-cloud-spark-connect[spark], or provide pyspark / pyspark-client in the environment.

### Features

* Automatically load interactive extras on import with opt-out controls ([#199](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/issues/199)) ([18d1960](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/commit/18d1960cef9c9c886b9195e10bc3e302c72c89c3))
* Detect Antigravity IDE for usage tracking ([#183](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/issues/183)) ([c6636e1](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/commit/c6636e18c3ee98be463a2f4dbbe19bfe64d76cf0))
* Move PySpark dependencies into [client] and [spark] extras ([#202](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/issues/202)) ([749ba5a](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/commit/749ba5a469a9b0041c61e436855c72b4f4b8ecac))
* store %%sparksql results in _df by default ([#203](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/issues/203)) ([1aced7f](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/commit/1aced7f754c882021a81fb9973e120fa2820bf06))


### Bug Fixes

* update GitHub Actions to Node 24 runtime versions ([#195](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/issues/195)) ([6296265](https://github.com/GoogleCloudDataproc/managed-spark-connect-python/commit/62962657da4b200db84f59b5c91aadde282b4ee1))

## [1.1.0](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/compare/v1.0.2...v1.1.0) (2026-04-06)


### Features

* Add support for %dpip magic to install packages on Spark session ([#176](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/176)) ([e335569](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/e335569a2c701f08bda4205d6977c5c4a26c75bf))
* Auto-detect more popular IDEs for usage tracking ([#182](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/182)) ([51c6f92](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/51c6f928068890a7998a018f7b756994cc6b15ba))


### Documentation

* Document all builder methods ([#178](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/178)) ([b596df7](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/b596df72445bbec391053384eb7c53eea9c29abe))

## [1.0.2](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/compare/v1.0.1...v1.0.2) (2026-02-04)


### Bug Fixes

* Improve the error message when Application Default Credentials are not configured ([#173](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/173)) ([4a5be44](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/4a5be445e179965ee54a9bee40a0969503b774d4))

## [1.0.1](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/compare/v1.0.0...v1.0.1) (2025-12-05)


### Bug Fixes

* Switch to pyspark package as a dependency ([#170](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/170)) ([9b0e306](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/9b0e306c536d723c2d174e88d018aec5cd268d7b))

## [1.0.0](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/compare/v1.0.0rc7...v1.0.0) (2025-12-04)


### Bug Fixes

* Add validation when location or project ID are not provided ([#168](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/168)) ([8da16ed](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/8da16ede47c3db1a9f2575a8195db381f107da9b))

## [1.0.0rc7](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/compare/v1.0.0rc6...v1.0.0rc7) (2025-11-13)


### Features

* Depend on the lightweight Spark Connect client ([#166](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/166)) ([89d77af](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/89d77af5b179b0d4cff83c218f5f59c54a8662f4))
* support sharable session termination by adding `terminate` option to `stop()` function ([#162](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/162)) ([3beb0fc](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/3beb0fccc93fbc0e7013d0cb67ee60074884b7ca))


### Bug Fixes

* address the error display issue on workbench only ([#154](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/154)) ([538b7ca](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/538b7cab4ee260e2f73188e043c92c989545d13c))
* Do not manually set already pre-defined Spark BQ Connector configs ([#165](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/165)) ([3403ce7](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/3403ce79bebd381055dc164163dc2d419f16fa50))
* Do not print stacktrace for known errors in all IPython envs ([#159](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/159)) ([c693b63](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/c693b632ab95aabe11127185748c07a9581748d6))
* error (stack trace) propagation in non-Colab IPython environments ([#158](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/158)) ([1988c42](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/1988c42e037cb1b7fd0e0fbaf94f7b8bb2fe2d15))
* Remove 'Dataproc Session' link from the cell output and update 'View Session Details' button url. ([#163](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/163)) ([43b696c](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/43b696c09dfe68b3bcaef6a4fd08ff03cbf13be9))
* Remove redundant empty/non-actionable per-operation Spark UI link and progress bar ([#157](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/157)) ([7059ecc](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/7059eccbfb8b0d0da831817c3cc825a27aa49374))
* Update Python version mapping for Dataproc runtime 3.0 to Python 3.12 ([#155](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/155)) ([16e98e3](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/16e98e3ca7a495e5e25d5b79b1d06d7cc81941ec))
* Use CLI tqdm if ipywidgets not installed ([#167](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/167)) ([a0d2551](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/a0d25513cce22ca8079eb995c9ded2fed28af01a))

## [1.0.0rc6](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/compare/v1.0.0rc5...v1.0.0rc6) (2025-10-10)


### Features

* Add support for running Spark Connect client inside the Dataproc s8s batch ([#150](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/150)) ([e5b1708](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/e5b17086d1fbd37a91b50fe4c725df0e5eb5fcd8))
* add support for sparksql magic ([#137](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/137)) ([274f013](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/274f0135d2f6b0fe65511eb79ca0f4154377cd4c))


### Bug Fixes

* Ensure DataprocSparkConnectException displays error messages in all Jupyter environments ([#136](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/136)) ([1fc26f5](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/1fc26f597a67542a562b1c2d0a57e4276827802b))
* pysparkvalue error ([#144](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/144)) ([436d97e](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/436d97e798bd26661871c6cad3673d913d10377f))
* Revert the exception message fix in SC 1.0 ([#147](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/147)) ([21b6239](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/21b6239c500bd45447b2c07d404082dbd2fa7169))

## [1.0.0rc5](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/compare/v1.0.0rc4...v1.0.0rc5) (2025-09-19)


### Bug Fixes

* Automatically set authentication type to SERVICE_ACCOUNT when a service account is provided ([#139](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/139)) ([ee1d237](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/ee1d2374daf2edac6cc9b0596f51e86a25ed18ef))

## [1.0.0rc4](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/compare/v1.0.0rc3...v1.0.0rc4) (2025-08-28)


### Features

* Add custom session ID support and validation for DataprocSparkSession ([#132](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/132)) ([112574d](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/112574d08eb0be89d00da286fa14acc54d211e4d))


### Bug Fixes

* Fix session creation display logic and session details button ([#134](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/134)) ([cd6f813](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/cd6f813e5055e67298210109c5407637a510b400))

## [1.0.0rc3](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/compare/v1.0.0rc2...v1.0.0rc3) (2025-08-21)


### Features

* Add server/client runtime version compatibility check ([#128](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/128)) ([065cb50](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/065cb509842ab97795965d70f0d6f989c0f12317))


### Bug Fixes

* Fix per-operation Spark UI link display logic ([#131](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/131)) ([547b2fe](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/547b2fe19a6505ad868b0bbde9b32d8e3fdb97ba))

## [1.0.0rc2](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/compare/v1.0.0rc1...v1.0.0rc2) (2025-08-18)


### Features

* Per-operation execution progress bar ([#129](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/129)) ([ba68104](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/ba68104903c767f0499b51cac05db7142b362f64))

## [1.0.0rc1](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/compare/v0.9.0...v1.0.0rc1) (2025-08-05)


### ⚠ BREAKING CHANGES

* Upgrade to Spark 4 client ([#111](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/111))

### Features

* Upgrade to Spark 4 client ([#111](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/111)) ([931b560](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/931b56015cb83ad6db19df8a7219c9d829dd2f08))

## [0.9.0](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/compare/v0.8.3...v0.9.0) (2025-07-31)


### Features

* add builder methods for session configuration ([#115](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/115)) ([3a6a218](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/3a6a21883782ccc8b62624906bee53e0cb708e64))
* Add Python version check and warning ([#114](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/114)) ([65e8d4d](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/65e8d4d83c35e02a0ed3cac66c95db5cb5255a9f))
* Add view session details button ([#123](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/123)) ([01b8f05](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/01b8f05e6fbff2d359fe01924fb2e0d212d34402))
* Refactor and centralize client environment detection ([#117](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/117)) ([3b1a0a0](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/3b1a0a0c928b89773ee583aa2303d1f334dbc82d))


### Bug Fixes

* Detect only IDE (not plugins) in the `environment.py` ([#125](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/125)) ([4733981](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/47339810b8015169951fd418fe11e3de5f78359f))

## [0.8.3](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/compare/v0.8.2...v0.8.3) (2025-07-21)


### Bug Fixes

* Update per-operation Spark UI URL print logic to skip SELECT clause ([#118](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/118)) ([c01f9a5](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/c01f9a54d3c0101b6d6cd54d4653338b7321af39))

## [0.8.2](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/compare/v0.8.1...v0.8.2) (2025-07-08)


### Bug Fixes

* Set SPARK_CONNECT_MODE_ENABLED env var ([#112](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/112)) ([f3e0b7a](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/f3e0b7a482146aa25420c10c3d1b21cde1b576ed))

## [0.8.1](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/compare/v0.8.0...v0.8.1) (2025-07-01)


### Features

* Hyperlink Session URL on Session creation ([#105](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/105)) ([58d3cdb](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/58d3cdbbab0d6a08e528451bb1bdfc3605d30ecc))


### Bug Fixes

* Don't show IPython display object for non-interactive IPython Environment ([#106](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/106)) ([832d018](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/832d01890d7401c11bcca9bf8e8ac1573a70a98e))
* Fix unit tests providing needed mock dependencies ([#110](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/110)) ([d6e2ed6](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/d6e2ed619cbce8c31ef01f1cb55bdf780c1a3cdf))
* Hide 'View Session Details' button from the output. ([#107](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/107)) ([a36df90](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/a36df90ea3b465a007d96e388ba12022b2be6ae4))

## [0.8.0](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/compare/v0.7.5...v0.8.0) (2025-06-13)


### Features

* Add 'View Session Details' button on Session create. ([#88](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/88)) ([54e42b7](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/54e42b7324e291ae6353266e1b32f093937ab981))
* Add colab-notebook-id label to Dataproc Spark Connect session ([#94](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/94)) ([66883f7](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/66883f7a1c8c3ef98a450fc99780467d67961e04))
* Per-operation Spark UI URL ([#91](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/91)) ([09392c7](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/09392c7bc30ccd3ff93212a04d63cdce04f6f170))


### Bug Fixes

* Extract Colab notebook ID from full path ([#103](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/103)) ([c209798](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/c209798476dc66e31fd6524846cb216b14ab5572))
* Validate Colab notebook ID for Dataproc session labels ([#104](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/104)) ([d9fbf51](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/d9fbf518f2eb6b11bc1a1a519522e304c78f4a6f))

## [0.7.5](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/compare/v0.7.4...v0.7.5) (2025-05-27)


### Bug Fixes

* Pin PySpark dependency until new version is supported ([#92](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/92)) ([0d238f3](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/0d238f3568d4efeff332227e7ef048a7e898346b))

## [0.7.4](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/compare/v0.7.3...v0.7.4) (2025-05-16)


### Features

* Add default datasource config via env var ([#87](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/87)) ([71c3c1a](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/71c3c1ae42566b7b55d303c0e98cf12092aa3369))

## [0.7.3](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/compare/v0.7.2...v0.7.3) (2025-05-08)


### Bug Fixes

* change default runtime version to 2.3 ([#82](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/82)) ([7796cfe](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/7796cfee4fa0d0b3c4ea0398d09e516b0df3b4c6))
* use event to stop pbar thread ([#80](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/80)) ([14c9e01](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/14c9e013577c215a29c2f3851a7b6e853dc0eba1))

## [0.7.2](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/compare/v0.7.1...v0.7.2) (2025-04-28)


### Bug Fixes

* stop session creation progress bar on cell termination ([#78](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/78)) ([ebf71c8](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/ebf71c8163c5f3367f090dfab2a0dc0dbe0d941a))

## [0.7.1](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/compare/v0.7.0...v0.7.1) (2025-04-28)


### Bug Fixes

* remove version validation for SC client/server ([#76](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/76)) ([7c9a4e6](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/7c9a4e6f30360c64f3aa3cddd29edc50ed49e37d))

## [0.7.0](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/compare/v0.6.0...v0.7.0) (2025-04-24)


### Features

* display progress bar during session creation ([#70](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/70)) ([bd74d93](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/bd74d937702c1f2897023e4f3980996d7696fc9c))
* Migrate to env vars from the config file for defaults configuration ([#73](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/73)) ([5be4355](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/5be4355c0d27387fc22f9147269af98362a28622))


### Bug Fixes

* fix unit test run from hanging indefinitely ([#71](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/71)) ([eb78141](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/eb781413ff8728fffe88b2f9e31eae0e221a30cf))
* improve log and output messages consistency ([#74](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/74)) ([6558119](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/655811908b20695d86dc3bab9569cf058ef616d2))
* minor code cleanup and output fixes ([#68](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/68)) ([474e15c](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/474e15c57093fc958965f9cc365bbc34fc2e0302))

## [0.6.0](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/compare/v0.5.6...v0.6.0) (2025-04-22)


### ⚠ BREAKING CHANGES

* rename code and Python package to dataproc-spark-connect ([#66](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/66))

### Code Refactoring

* rename code and Python package to dataproc-spark-connect ([#66](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/66)) ([aa58789](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/aa58789d67d31ccb62c1f711b37526bd935ecf77))

## [0.5.6](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/compare/v0.5.5...v0.5.6) (2025-03-13)


### Bug Fixes

* return error message in _render_traceback_ ([#60](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/60)) ([9bc71d7](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/9bc71d7b2d4c081d0840ec72fdc1093920884584))

## [0.5.5](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/compare/v0.5.4...v0.5.5) (2025-03-12)


### Bug Fixes

* Check if the s8s session is terminated before creating connection ([#55](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/55)) ([9f7e806](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/9f7e806580e0e27a8041247eb19a84aff3019b6c))

## [0.5.4](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/compare/v0.5.3...v0.5.4) (2025-03-10)


### Bug Fixes

* catch PermissionDenied errors while creating session ([#53](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/53)) ([b0905cf](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/b0905cfd0916af2d92b892f206f6bc7275e78976))
* integration test table cleanup ([#58](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/58)) ([755de6d](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/755de6dc6f9da83702928b31356059f8c4d37104))
* only use error message to throw RuntimeError ([#51](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/51)) ([1f9136e](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/1f9136eda682cade422bc1fae68cc2b23273888c))
* suppress stack trace for InvalidArgument and PermissionDenied ([#56](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/56)) ([87e5eb0](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/87e5eb0be1874d9909e55f8ffa0893677c67a6ac))
* unit test expected error message ([#54](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/54)) ([e43c8bd](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/e43c8bddb28ca0c95c68dc19e0c8abfb24c34460))

## [0.5.3](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/compare/v0.5.2...v0.5.3) (2025-02-28)


### Bug Fixes

* fixed a bug in the TCP-over-websocket proxy where  one end of the connection might not be closed when the other end is closed. ([932cb48](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/932cb482646cbec4acaead035a4f68750e4878ae))
* Switch pyspark dependency to pyspark[connect] ([#43](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/43)) ([23aec22](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/23aec22642a7d7e11999047e31fef4f2b90dd67b))


### Documentation

* Add basic developer docs ([#44](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/44)) ([d77626b](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/d77626b85d786660c20e0a8fd7f05decc64cf334))

## [0.5.2](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/compare/v0.5.1...v0.5.2) (2025-02-11)


### Bug Fixes

* append project to session URIs and use location instead of the region in the builder ([#40](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/40)) ([b7134d9](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/b7134d90722f22b8511c46f861737f968fdb8eb0))

## [0.5.1](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/compare/v0.5.0...v0.5.1) (2025-02-05)


### Bug Fixes

* Support Spark Connect Server URIs w/o trailing / ([23dff94](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/23dff94c204548a61efd49d33f7525efc27d186b))

## [0.5.0](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/compare/v0.4.1...v0.5.0) (2025-02-04)


### ⚠ BREAKING CHANGES

* rename dataprocConfig to googleSessionConfig

### Bug Fixes

* rename dataprocConfig to googleSessionConfig ([f041e9d](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/f041e9d857d33634361bf2399a2f8b7790d04a76))

## [0.4.1](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/compare/v0.4.0...v0.4.1) (2025-01-31)


### Bug Fixes

* remove import reference of old package ([#31](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/31)) ([28651cb](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/28651cb78ebb2c8bc7910afd0c17d8081e7d78f5))

## [0.4.0](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/compare/v0.2.0...v0.4.0) (2025-01-29)


### ⚠ BREAKING CHANGES

* rename python package to google-spark-connect ([#25](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/25))
* Rename package to google.cloud.spark_connect.GoogleSparkSession

### Bug Fixes

* Remove unused/invalid "spark" field in session config proto ([d349b15](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/d349b159e7f00072f4003830246815a23b86d3be))
* terminate s8s session on kernel termination ([#24](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/24)) ([beeaa98](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/beeaa98ef60fa6f92c490ba0e8a69945c8bbf0b4))


### Code Refactoring

* rename package and class to google.cloud.spark_connect.GoogleSparkSession ([#21](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/21)) ([313dba4](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/313dba423f80c5b15535a40e239db1ab6e886ace))
* rename python package to google-spark-connect ([#25](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/25)) ([357d1fe](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/357d1fe8383040e506a251aa7b3af99a07752058))

## [0.2.0](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/compare/v0.1.0...v0.2.0) (2024-12-05)


### Miscellaneous Chores

* release 0.2.0 ([78da6a1](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/78da6a180cfed022e66b53c642f025e5c015af1f))

## 0.1.0 (2024-12-05)


### Bug Fixes

* Rename /regions/ path to /locations/ ([8d7e4c8](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/8d7e4c88497eebb06949c6319b0e995a3f27ef0b))
* Rename /regions/ path to /locations/ in client ([#13](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/issues/13)) ([f51151a](https://github.com/GoogleCloudDataproc/dataproc-spark-connect-python/commit/f51151a4f0eb63af9c593881f199a01a9c004023))
