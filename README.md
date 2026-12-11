# flamesdk — FLAME Python SDK

Python SDK for building federated analyses on the [FLAME/PrivateAIM](https://privateaim.net) platform.

An analysis container instantiates `FlameCoreSDK`, which bootstraps the connections to the platform's
sidecar services (MessageBroker, PO service, ResultService/Storage, DataAPI) and exposes methods for
inter-node messaging, result exchange and data source access.

## Installation

Install it into your analysis image straight from the repository:

```bash
pip install git+https://github.com/PrivateAIM/flame-python-sdk.git
```

When working on the SDK itself (dependencies are managed with Poetry, the virtualenv is kept
in-project via `poetry.toml`):

```bash
poetry install                  # with dev dependencies
poetry install --without dev    # runtime only
```

Runtime requirements: Python >= 3.9, `httpx`, `fastapi`, `uvicorn`.

## Getting started

Every FLAME analysis starts by connecting itself to the other components of the FLAME platform and
starting an analysis REST API. All of this is done by instantiating a `FlameCoreSDK` object.

```python
from flamesdk import FlameCoreSDK


def main():
    flame = FlameCoreSDK()

    # Your code here

    flame.analysis_finished()


if __name__ == "__main__":
    main()
```

`analysis_finished()` signals all participating nodes to finish and flags this node as `executed`,
which lets the platform shut the container down.

### Constructor options

```python
FlameCoreSDK(
    aggregator_requires_data: bool = False,
    default_requires_data: bool = True,
    stream_log_level: int = 20,
    silent: bool = False,
    status_sync: Optional[tuple[Literal['executed', 'stopped', 'failed']]] = ('executed', 'stopped', 'failed'),
)
```

- `aggregator_requires_data` — also connect the DataAPI on aggregator nodes (by default only nodes
  with `node_role == 'default'` connect to it).
- `default_requires_data` — if `False`, a default node whose DataAPI connection fails is accepted as
  a proxy node (its role is set to `"proxy"`) instead of failing startup.
- `stream_log_level` — minimum log level submitted to the hub (see [Logging](#logging)).
- `silent` — suppress console output.
- `status_sync` — terminal states this node **adopts** when a partner node reports them, checked
  in the order `executed`, `stopped`, `failed`. Pass an empty tuple to disable status syncing.
  Partner statuses are ignored for the first 100 seconds after startup, so a node that is still
  coming up is not dragged into a terminal state by partners that are further along.

### Startup sequence

Constructing `FlameCoreSDK()` performs the platform handshake in a fixed order:

1. Read the node config from the environment (see below).
2. Wait until the local nginx sidecar (`nginx-<DEPLOYMENT_NAME>`) is reachable.
3. Connect to MessageBroker → PO service → ResultService/Storage → DataAPI (the latter only when
   required, see `aggregator_requires_data`).
4. Connect the plugin services registered in `flamesdk/plugins/constants.py` that are enabled via
   their environment variable (see [NextFlow plugin](#nextflow-plugin)).
5. Start the `FlameAPI` (FastAPI + uvicorn) on a background thread for incoming messages, health
   checks, token refresh and partner status updates.
6. If all clients and the API thread came up, the analysis status is flipped to `executing`.

Each connection is wrapped individually — a partial startup is allowed, failures are logged and the
missing client is stored as `None`.

### Environment variables

Read by `NodeConfig` and injected by the platform:

| Variable | Purpose |
| --- | --- |
| `ANALYSIS_ID` | id of the analysis |
| `PROJECT_ID` | id of the project |
| `AUTHUP_TOKEN` | bearer token for the sidecar services; takes precedence over the legacy `KEYCLOAK_TOKEN` |
| `DATA_SOURCE_TOKEN` | token for the data sources |
| `DEPLOYMENT_NAME` | used to derive the nginx sidecar host name |
| `NF_PLUGIN` | enables the NextFlow plugin when set to `true`, `1`, `yes` or `on` (case-insensitive); read into `NodeConfig.nf_plugin` |

For compatibility with older deployments, `KEYCLOAK_TOKEN` is used when `AUTHUP_TOKEN` is unset or
empty. `NodeConfig.analysis_token` holds the selected token. Token attributes and parameter names
now use `analysis_token`; callers using the former identity-provider-specific attribute or keyword
arguments must update.
Token refresh remains `POST /token_refresh` with a `{"token": "..."}` body and updates all connected
clients and the token lifetime reported by `/healthz`.

Analysis images must install an SDK revision containing this change before running with an
orchestrator that injects only `AUTHUP_TOKEN`. Update SDK pins (including those in
`PrivateAIM/master-images`), rebuild and publish those images before rollout.

`node_id`, `node_type` and `node_role` are not read from the environment — they are filled in by the
MessageBroker handshake.

## General methods

- `get_id() -> str` — node id of this node.
- `get_analysis_id() -> str` / `get_project_id() -> str`
- `get_type() -> Literal['default', 'aggregator']` — the node type. `"aggregator"` means the node may
  call `submit_final_result(...)`.
- `get_role() -> str` / `set_role(role) -> str` — the node role; equal to the node type right after
  startup unless set manually (or set to `"proxy"`, see `default_requires_data`).
- `get_participants() -> list[dict[str, str]]` — configs of all other participating nodes.
- `get_participant_ids() -> list[str]`
- `get_aggregator_id() -> Optional[str]` — node id of the node dedicated as aggregator.
- `get_self_node_index() -> int` / `get_node_index(node_id) -> Optional[int]` — index of a node in the
  alphanumerically sorted list of all analysis node ids.
- `partner_role_call(node_ids, max_attempts=1, timeout=None, attempt_timeout=10) -> dict[str, Optional[str]]`
  — ask the given partner nodes for their role (`None` per node on timeout/unknown id).
- `full_role_call(max_attempts=1, timeout=None, attempt_timeout=10) -> dict[str, Optional[str]]` —
  `partner_role_call` for all participants.
- `ready_check(nodes='all', attempt_interval=30, timeout=None) -> dict[str, bool]` — repeatedly ping
  the given nodes until they respond or the timeout is reached.
- `node_has_data() -> bool` — whether this node is connected to the DataAPI.
- `analysis_finished() -> bool` — tell all nodes to finish, then mark this node as `executed`.

### Logging

```python
flame.flame_log("training round 3 done")
flame.flame_log("connecting...", end='', halt_submission=True)
flame.flame_log("success", append=True)
```

`flame_log(msg, sep='', end='', log_type='info', append=False, halt_submission=False, hidden_error_msg=None)`
prints to the console and submits the log to the hub (logs created before the PO service connection
is up are queued). Log types are defined by `LogTypeLiteral` in
`flamesdk/resources/utils/constants.py`: `debug` (10), `info` (20), `notice` (25), `warn` (30),
`alert` (33), `emerg` (36), `error` (40), `crit` (50). Only logs at or above `stream_log_level` are
submitted. `hidden_error_msg` keeps a stacktrace in the local log without submitting it to the
hub. `halt_submission=True` defers submission until the following log call, which is how
`"…success"` / `"…failed"` end up on one line.

> **`log_type='error'` is terminal, and despite the name it raises nothing.** It routes to
> `FlameLogger.raise_error`, which submits the message, flips the analysis status to `failed`, and
> then sleeps for 1000 seconds so the platform can collect the final logs and reap the container.
> Control does not come back to your code and there is no exception to catch — treat a call to it
> as the last line that runs. The same applies to the internal `raise_error` calls in the client
> APIs, which is why a failed validation shows up as a stalled container rather than a traceback.
> If the node is already `executed`, `stopped` or `failed`, the message is only written to the
> local log.

Unhandled exceptions in analysis code (main thread or other threads) are handled the same way:
the stacktrace is written to the local log only, and the hub receives the generic message
*"Analysis failed due to an unhandled exception (stack trace see in node)"*. Stacktraces are never
submitted to the hub; anything passed as `msg` to `flame_log` is, so keep error details in
`hidden_error_msg`.

### Progress

- `get_progress() -> int`
- `set_progress(progress: Union[int, float]) -> None` — floats are truncated to integers; finishing
  the node sets it to 100.

### Checkpointing

- `set_checkpoint(kwargs: dict[str, Any], file_paths: Optional[list[str]] = None) -> None` — saves the
  given kwargs plus the diff of the working directory (files created since startup, extended by
  `file_paths`) to local storage under the tag `checkpoint-<n>-end`.
- `load_checkpoint(index: int) -> Optional[dict[str, Any]]` — restores the kwargs and recreates the
  saved files/directories. Returns `None` if the checkpoint does not exist or is ambiguous.

The `checkpoint-` tag prefix is reserved — `save_intermediate_data` refuses tags containing it.

### Analysis status

`AnalysisStatus` (`flamesdk/resources/utils/constants.py`) defines `starting`, `started`, `stuck`,
`stopping`, `stopped`, `executing`, `executed`, `failed`. Always pass `AnalysisStatus.<NAME>.value`
rather than a hardcoded string.

## Message Broker

The Message Broker is used for control flow and small data exchange between nodes. Volume data (ML
models, datasets) should be exchanged via the Result Service instead.

- `send_message(receivers, message_category, message, max_attempts=1, timeout=None, attempt_timeout=10) -> tuple[list[str], list[str]]`
  — returns the node ids that acknowledged and those that did not.
- `await_messages(senders, message_category, message_id=None, timeout=None) -> dict[str, Optional[list[Message]]]`
- `send_message_and_wait_for_responses(receivers, message_category, message, max_attempts=1, timeout=None, attempt_timeout=10) -> dict[str, Optional[list[Message]]]`
- `get_messages(status='unread') -> list[Message]`
- `delete_messages(message_ids) -> int`
- `clear_messages(status='read', min_age=None) -> int` — delete messages by status, optionally only
  those older than `min_age` seconds.

### Message structure

A `Message` carries the user payload in `message.body`. The `meta` field is reserved and added by the
SDK — a message body must not contain it.

```json
{
  "meta": {
    "type": "outgoing | incoming",
    "category": "str",
    "id": "str",
    "akn_id": "str | null",
    "status": "unread | read",
    "sender": "node_id",
    "created_at": "datetime",
    "arrived_at": "datetime | null",
    "number": "int"
  },
  "...": "your payload"
}
```

The message categories `role_call`, `role_call_answer`, `ready_check`, `analysis_finished` and
`intermediate_data` are used internally by the SDK.

## Result Service / Storage

Saves and exchanges results between the nodes of one analysis and locally between analyses of the
same project.

- `submit_final_result(result, output_type='str', multiple_results=False, filename=None, local_dp=None) -> Union[dict[str, str], list[dict[str, str]]]`
  — sends the final result to the hub for analysts to download. Only available on nodes whose
  `get_type()` is `"aggregator"`. `output_type` is `'str'`, `'bytes'` or `'pickle'` (or a list of
  those when `multiple_results=True`); `local_dp` takes
  `LocalDifferentialPrivacyParams({"epsilon": float, "sensitivity": float})` and applies to
  floating-point results only.
- `save_intermediate_data(data, location, remote_node_ids=None, tag=None) -> Optional[dict]` —
  `location='local'` stores in the node, `location='global'` stores in the central MinIO instance.
  Global saves require `remote_node_ids` (the recipients' public keys are used for encryption) and
  return one dict per recipient.
- `get_intermediate_data(location, query=None, tag=None, tag_option='all') -> Any` — `tag_option` is
  `'all'`, `'last'` or `'first'` when multiple entries share a tag.
- `get_local_tags(filter=None) -> list[str]`
- `send_intermediate_data(receivers, data, message_category='intermediate_data', max_attempts=1, timeout=None, attempt_timeout=10) -> tuple[list[str], list[str]]`
  — saves the data globally and notifies the receivers via the Message Broker.
- `await_intermediate_data(senders, message_category='intermediate_data', timeout=None) -> dict[str, Any]`
  — waits for such notifications and retrieves the referenced data; senders that did not deliver in
  time map to `None`.

```python
flame.send_intermediate_data(receivers=flame.get_participant_ids(), data={"weights": weights})
partner_data = flame.await_intermediate_data(senders=flame.get_participant_ids(), timeout=300)
```

## Data Source Client

Access to the FHIR and S3 stores linked to the project. All of these return `None` and log a warning
when the node is not connected to the DataAPI (check with `node_has_data()`).

- `get_data_sources() -> Optional[list[dict[str, Any]]]`
- `get_data_client(data_id) -> Optional[AsyncClient]` — raw httpx client for a specific store.
- `get_fhir_data(fhir_queries=[]) -> Optional[list[dict[str, Union[str, dict]]]]`
- `get_s3_data(s3_keys=[]) -> Optional[list[dict[str, bytes]]]`
- `fhir_to_csv(fhir_data, col_key_seq, value_key_seq, input_resource, row_key_seq=None, row_id_filters=None, col_id_filters=None, row_col_name='', separator=',', output_type='file') -> Optional[Union[StringIO, dict]]`
  — pivots a FHIR bundle into CSV (`output_type='file'` returns a `StringIO`, `'dict'` a nested dict).

## NextFlow plugin

Runs Nextflow pipelines through the NextFlow Launcher sidecar (`http://nginx-<DEPLOYMENT_NAME>/nextflow`).
The plugin is only connected when `NF_PLUGIN` is enabled. Only one run per node can be in progress at a time; all methods log a warning and do nothing when the
plugin is not connected.

```python
flame.start_nf_run(
    pipeline_name="nf-core/sarek",
    run_args=["-r", "3.5.1", "-profile", "docker"],
    s3_keys=[("sarek/samplesheet.csv", True)],
    refs={"fasta": "s3://flame/references/sarek-test/genome.fasta"},
)
manifest = flame.await_nf_termination()
```

- `start_nf_run(pipeline_name, run_args, s3_keys=None, refs=None) -> None` — `s3_keys` are
  `(s3_key, is_samplesheet)` pairs, `refs` are appended to `run_args` as `--<param> <location>`. Input
  files are read from the project's S3 data source (the first data source if none is S3), so the node
  needs the DataAPI.
- `await_nf_termination() -> Optional[dict]` — blocks until the launcher posts the run manifest
  (`run_id`, `analysis_id`, `end_status`, `list_objects`, `started_at`, `finished_at`) to `/nextflow`.
- `start_nf_run_and_await_termination(pipeline_name, run_args, s3_keys=None, refs=None)` — both of the above.
- `stop_nf_run(salvaged_paths=[]) -> None` — stops the current run; `salvaged_paths` are kept.
- `retrieve_nf_run_results(data_urls) -> list[Any]` — fetches result files from local intermediate
  data storage.

A failed start or stop request is terminal, like `log_type='error'` (see [Logging](#logging)).

New plugins are registered in `_PLUGINS` in `flamesdk/plugins/constants.py`; entries that break the
naming rules documented there are dropped silently by `get_plugins()`. A plugin's client must provide
`refresh_token(token)`, which `POST /token_refresh` calls on every connected plugin client.

## Analysis REST API

The background `FlameAPI` thread exposes:

| Route | Purpose |
| --- | --- |
| `GET /healthz` | health check, reports the current analysis status |
| `POST /webhook` | incoming messages from the Message Broker |
| `POST /partner_status` | partner node status updates (see `status_sync`; ignored for the first 100 s) |
| `POST /token_refresh` | refreshes the analysis token on all clients |
| `POST /nextflow` | run manifest callback from the NextFlow Launcher (see [NextFlow plugin](#nextflow-plugin)) |

## Repository layout

```
flamesdk/
  flame_core.py                     # FlameCoreSDK — the public API
  resources/
    node_config.py                  # env var config, node id/type/role
    rest_api.py                     # FlameAPI (FastAPI)
    client_apis/
      message_broker_api.py         # high-level API layer: orchestration,
      storage_api.py                #   retries, timeouts, type conversion
      data_api.py
      po_api.py
      clients/*_client.py           # thin httpx transports per sidecar service
    utils/
      logging.py                    # FlameLogger
      constants.py                  # AnalysisStatus, LogTypeLiteral
      fhir.py, utils.py
  plugins/
    constants.py                    # plugin registry (get_plugins)
    nextflow/
      nextflow_api.py               # NextFlowAPI
      clients/nextflow_client.py    # NextFlowClient, NFRunManifest
tests/
  unit_test/                        # pytest unit tests
  test_images/                      # end-to-end scripts run inside containers
```

When adding a capability, extend the `*_api.py` layer and keep `clients/*_client.py` limited to
request/response plumbing.

## Development

```bash
poetry run pytest                                # unit tests (tests/test_images is ignored)
poetry run pytest tests/unit_test/test_util.py   # a single test module
poetry run ruff check flamesdk/                  # lint
poetry run ruff format flamesdk/                 # format
poetry run pre-commit run --all-files
```

Run pytest from the repository root — fixtures reference their data files relative to it.

`flamesdk/` is lint-clean and `ruff format`-clean, and every module, class and function in it carries
a docstring, so `help(...)` and IDE tooltips are the fastest reference for anything below. Note that
`pre-commit run --all-files` also rewrites files under `tests/`, which is not always what you want
mid-change.

Commits are checked by `conventional-pre-commit`, so use Conventional Commits (`feat:`, `fix:`,
`chore:`, `refactor:` …).

## License

Apache-2.0 — see [LICENSE](LICENSE).