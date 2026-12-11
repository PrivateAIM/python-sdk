"""HTTP client for the NextFlow Launcher sidecar."""

from pydantic import BaseModel
from typing import Optional
from httpx import Client, HTTPStatusError, ConnectError, TimeoutException

from flamesdk.resources.node_config import NodeConfig
from flamesdk.resources.utils.logging import FlameLogger
from flamesdk.resources.utils.constants import LogTypeLiteral


class NFRunManifest(BaseModel):
    """Conclusion of a Nextflow run, as reported by the launcher's callback."""

    run_id: str
    analysis_id: str

    end_status: str
    list_objects: list[dict[str, str]]

    started_at: str
    finished_at: str


class NextFlowClient(Client):
    """Thin transport to the launcher's ``/nextflow`` routes.

    Also holds the id of the current run and the manifest the launcher posts
    back once that run has concluded.
    """

    def __init__(self,
                 config: NodeConfig,
                 flame_logger: FlameLogger) -> None:
        """Create the client for the launcher behind this node's nginx sidecar.

        :param config: node configuration providing the sidecar host and token
        :param flame_logger: logger used to report transport errors
        """
        self.config = config
        self.flame_logger = flame_logger

        self.run_id = None
        self.run_manifest = None

        super().__init__(
            base_url=f"http://{self.config.nginx_name}/nextflow",
            headers={
                "Authorization": f"Bearer {self.config.analysis_token}",
                "accept": "application/json",
                "Connection": "close"
            },
            follow_redirects=True,
        )

    def refresh_token(self, analysis_token: str) -> None:
        """Use a freshly issued token for all further requests to the launcher.

        :param analysis_token: the renewed bearer token
        """
        self.headers["Authorization"] = f"Bearer {analysis_token}"

    def start_nf_run(self,
                     datastore: str,
                     pipeline_name: str,
                     run_args: list[str],
                     s3_keys: Optional[list[tuple[str, bool]]] = None,
                     refs: Optional[dict[str, str]] = None) -> bool:
        """Request a new Nextflow run from the launcher.

        :param datastore: name of the project's data source the launcher reads
            input files from
        :param pipeline_name: the pipeline to run, e.g. ``'nf-core/sarek'``
        :param run_args: command line arguments passed on to Nextflow; extended
            in place by ``refs``
        :param s3_keys: input files as ``(s3_key, is_samplesheet)`` pairs; ``None``
            sends no inputs
        :param refs: reference data as ``{pipeline_param: location}``
        :return: ``True`` if the launcher accepted the run; a failure is reported
            as an unrecoverable error
        """
        inputs = [{"key": s3_key, "param_name": "input", "samplesheet": is_samplesheet}
                  for s3_key, is_samplesheet in (s3_keys or [])]
        if refs:
            for param, ref in refs.items():
                # TODO: list with ref keys from storage service pointing towards globally stored reference data
                # TODO: pull from global store if not found locally
                # TODO: use ref keys to retrieve local store urls
                run_args.extend([f"--{param}", ref])
        body = {
            "analysis_id": self.config.analysis_id,
            "project_id": self.config.project_id,
            "pipeline_name": pipeline_name,
            "run_args": run_args,
            "inputs": inputs,
            "kong_apikey": self.config.data_source_token,
            "kong_datastore": datastore
        }
        try:
            response = self.post("/run", json=body)
            response.raise_for_status()
            self.run_id = response.json()["run_id"]
            self.flame_logger.new_log(
                f"Successfully started nf-run (run_id={self.run_id})",
                log_type=LogTypeLiteral.INFO.value
            )
            return True
        except (HTTPStatusError, ConnectError, TimeoutException) as e:
            self.flame_logger.raise_error("Failed to start nf-run", hidden_error_msg=repr(e))
            return False

    def receive_feedback(self, body: NFRunManifest) -> None:
        """Store the manifest the launcher posted for the concluded run.

        :param body: the run manifest
        """
        self.run_manifest = body

    def reset_feedback(self) -> None:
        """Discard the stored run manifest."""
        self.run_manifest = None

    def stop_nf_run(self, salvaged_paths: list[str] = []) -> bool:
        """Ask the launcher to stop and remove this analysis' run.

        :param salvaged_paths: paths of the run's output the launcher should keep
        :return: ``True`` if the launcher accepted the request; a failure is
            reported as an unrecoverable error
        """
        body = {
            "analysis_id": self.config.analysis_id,
            "salvaged_paths": salvaged_paths
        }
        try:
            response = self.post("/delete", json=body)
            response.raise_for_status()
            return True
        except (HTTPStatusError, ConnectError, TimeoutException) as e:
            self.flame_logger.raise_error("Failed to stop nf-run", hidden_error_msg=repr(e))
            return False
