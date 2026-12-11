"""High-level API for running Nextflow pipelines through the NextFlow Launcher."""

import time

from typing import Optional

from flamesdk.resources.node_config import NodeConfig
from flamesdk.resources.utils.logging import FlameLogger
from flamesdk.resources.utils.constants import LogTypeLiteral

from flamesdk.plugins.nextflow.clients.nextflow_client import NextFlowClient, NFRunManifest


_TERMINATION_CHECK_INTERVAL_SECONDS = 10


class NextFlowAPI:
    """Starts, stops and awaits Nextflow runs, one run at a time per node.

    A started run locks the API until the launcher reports its conclusion
    (see :meth:`await_termination`) or the run is stopped, so a second run
    cannot be started while one is still in progress.
    """

    def __init__(self, config: NodeConfig, flame_logger: FlameLogger) -> None:
        """Open the NextFlow Launcher connection for this analysis.

        :param config: node configuration providing the sidecar host and token
        :param flame_logger: logger used to report run and transport errors
        """
        self.client = NextFlowClient(config, flame_logger)
        self.flame_logger = flame_logger
        self.run_locked = False

    def start_nf_run(self,
                     datastore: str,
                     pipeline_name: str,
                     run_args: list[str],
                     s3_keys: Optional[list[tuple[str, bool]]] = None,
                     refs: Optional[dict[str, str]] = None) -> None:
        """Start a Nextflow run, unless another run is still locked.

        :param datastore: name of the project's data source the launcher reads
            input files from
        :param pipeline_name: the pipeline to run, e.g. ``'nf-core/sarek'``
        :param run_args: command line arguments passed on to Nextflow
        :param s3_keys: input files as ``(s3_key, is_samplesheet)`` pairs
        :param refs: reference data as ``{pipeline_param: location}``, appended to
            ``run_args`` as ``--pipeline_param location``
        """
        if not self.run_locked:
            if self.client.start_nf_run(datastore, pipeline_name, run_args, s3_keys, refs):
                self.run_locked = True
        else:
            self.flame_logger.new_log(
                "A NextFlow Run is already locked. Wait until it is finished before starting a new one.",
                log_type=LogTypeLiteral.WARNING.value
            )

    def stop_nf_run(self, salvaged_paths: list[str] = []) -> None:
        """Stop the locked Nextflow run and release the lock.

        :param salvaged_paths: paths of the run's output the launcher should keep
        """
        if self.run_locked:
            if self.client.stop_nf_run(salvaged_paths):
                self.run_locked = False
                self.client.reset_feedback()
        else:
            self.flame_logger.new_log(
                "No NextFlow Run found. Ignoring attempt to stop it.",
                log_type=LogTypeLiteral.WARNING.value
            )

    def await_termination(self) -> Optional[NFRunManifest]:
        """Block until the launcher reports the locked run as concluded.

        Polls every ``_TERMINATION_CHECK_INTERVAL_SECONDS`` for the manifest the
        launcher posts to this node's ``/nextflow`` endpoint, then releases the lock.

        :return: a copy of the run manifest, or ``None`` if no run is locked
        """
        while self.run_locked:
            current_manifest = self.client.run_manifest
            if current_manifest is not None:
                self.run_locked = False
                self.client.reset_feedback()
                return current_manifest.copy()
            else:
                time.sleep(_TERMINATION_CHECK_INTERVAL_SECONDS)
        return None
