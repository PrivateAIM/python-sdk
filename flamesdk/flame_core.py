"""Entry point of the FLAME SDK: the analysis-facing :class:`FlameCoreSDK`."""

import os
import time
import asyncio
from httpx import AsyncClient
from datetime import datetime
from io import StringIO

from typing import Any, Literal, Optional, Union
from collections.abc import Iterable
from threading import Thread

from flamesdk.resources.client_apis.data_api import DataAPI
from flamesdk.resources.client_apis.message_broker_api import MessageBrokerAPI, Message
from flamesdk.resources.client_apis.storage_api import (
    StorageAPI,
    LocalDifferentialPrivacyParams,
)
from flamesdk.resources.client_apis.po_api import POAPI
from flamesdk.resources.node_config import NodeConfig
from flamesdk.resources.rest_api import FlameAPI
from flamesdk.resources.utils.fhir import fhir_to_csv
from flamesdk.resources.utils.utils import wait_until_nginx_online
from flamesdk.resources.utils.logging import FlameLogger
from flamesdk.resources.utils.constants import (
    AnalysisStatus,
    LogTypeLiteral,
    CHECKPOINT_TAG_PREFIX,
)

from flamesdk.plugins.constants import get_plugins


class FlameCoreSDK:
    """The interface an analysis container uses to talk to the FLAME platform.

    Constructing this performs the full platform handshake, in order: read the
    node configuration from the environment, wait for the local nginx sidecar,
    then connect the MessageBroker, PO service and Storage/ResultService. The
    Data API is only connected for nodes that read data - those whose role is
    ``'default'``, or aggregators started with ``aggregator_requires_data=True``.
    Finally the node's own :class:`FlameAPI` is started on a background thread
    to answer health checks and receive messages.

    Startup is deliberately tolerant: each connection is attempted separately
    and a failure is logged and left as ``None`` rather than aborting, so that a
    partly-connected node can still report why it is unhealthy. The status only
    moves to ``EXECUTING`` once all four APIs and the API thread came up.

    Typical use::

        flame = FlameCoreSDK()
        if flame.get_role() == 'aggregator':
            flame.submit_final_result(result)
    """

    def __init__(
            self,
            aggregator_requires_data: bool = False,
            default_requires_data: bool = True,  # TODO: Apply different method to determine Proxy Node
            stream_log_level: int = 20,
            silent: bool = False,
            status_sync: Optional[tuple[Literal["executed", "stopped", "failed"]]] = (
                    AnalysisStatus.EXECUTED.value,
                    AnalysisStatus.STOPPED.value,
                    AnalysisStatus.FAILED.value,
            ),
    ) -> None:
        """Connect to the platform and start this node's API.

        :param aggregator_requires_data: connect the Data API on an aggregator
            too, for analyses where the aggregating node also reads data
        :param default_requires_data: whether a node whose data requirement is
            not stated explicitly should still be given its project's data sources
        :param stream_log_level: minimum numeric severity forwarded to the PO
            service; lower-severity logs stay in the container
        :param silent: suppress printing logs to the container's console
        :param status_sync: terminal states this node adopts when a partner node
            reports them; pass an empty tuple to disable status syncing
        """
        self._flame_logger = FlameLogger(silent=silent)
        self.flame_log("Starting FlameCoreSDK")

        self.flame_log("\tExtracting node config")
        # Extract node config
        self.config = NodeConfig()

        # Wait until nginx is online
        try:
            wait_until_nginx_online(self.config.nginx_name, self._flame_logger)
        except Exception as e:
            self.flame_log(
                "Nginx connection failure",
                log_type=LogTypeLiteral.CRITICAL.value,
                hidden_error_msg=repr(e),
            )

        # Set up the connection to all the services needed
        ## Connect to MessageBroker
        self.flame_log("\tConnecting to MessageBroker...", end="", halt_submission=True)
        try:
            self._message_broker_api = MessageBrokerAPI(self.config, self._flame_logger)
            self.flame_log("success", append=True)
        except Exception as e:
            self._message_broker_api = None
            self.flame_log(
                "failed",
                log_type=LogTypeLiteral.CRITICAL.value,
                append=True,
                hidden_error_msg=repr(e),
            )
        try:
            ### Update config with self_config from MessageBroker
            self.config = self._message_broker_api.config
        except Exception as e:
            self.flame_log(
                "Unable to retrieve node config from message broker",
                log_type=LogTypeLiteral.CRITICAL.value,
                hidden_error_msg=repr(e),
            )

        ## Connect to POService
        self.flame_log("\tConnecting to PO service...", end="", halt_submission=True)
        try:
            self._po_api = POAPI(self.config, self._flame_logger, stream_log_level)
            self._flame_logger.add_po_api(self._po_api)
            self.flame_log("success", append=True)
        except Exception as e:
            self._po_api = None
            self.flame_log(
                "failed",
                log_type=LogTypeLiteral.CRITICAL.value,
                append=True,
                hidden_error_msg=repr(e),
            )

        ## Connect to ResultService
        self.flame_log("\tConnecting to ResultService...", end="", halt_submission=True)
        try:
            self._storage_api = StorageAPI(self.config, self._flame_logger)
            self.flame_log("success", append=True)
        except Exception as e:
            self._storage_api = None
            self.flame_log(
                "failed",
                log_type=LogTypeLiteral.CRITICAL.value,
                append=True,
                hidden_error_msg=repr(e),
            )

        if (self.config.node_role == "default") or aggregator_requires_data:
            ## Connection to DataService
            self.flame_log("\tConnecting to DataApi...", end="", halt_submission=True)
            try:
                self._data_api = DataAPI(
                    self.config, self._flame_logger, default_requires_data
                )
                self.flame_log("success", append=True)
            except Exception as e:
                if isinstance(e, ValueError) and (
                        not default_requires_data
                ):  # TODO: Apply different method to determine Proxy Node
                    self._data_api = True
                    self.config.set_role(
                        "proxy"
                    )  # set role to proxy if data api connection fails
                    self.flame_log("success (as proxy)", append=True)
                else:
                    self._data_api = None
                    self.flame_log(
                        "failed",
                        log_type=LogTypeLiteral.CRITICAL.value,
                        append=True,
                        hidden_error_msg=repr(e),
                    )
        else:
            self._data_api = True

        ## Connect Plugin Services
        plugins = get_plugins()
        if plugins:
            for value in plugins.values():
                # only connect plugins enabled via their environment variable (e.g. NF_PLUGIN=true)
                self.config.add_plugin_env(value["env"])
                if not getattr(self.config, value["env"].lower()):
                    continue
                self.flame_log(f"\tConnecting to {value['service_name']}...", end="", halt_submission=True)
                try:
                    setattr(self, value["api"], value["api_class"](self.config, self._flame_logger))
                    self.flame_log("success", append=True)
                except Exception as e:
                    self.flame_log(
                        "failed",
                        log_type=LogTypeLiteral.CRITICAL.value,
                        append=True,
                        hidden_error_msg=repr(e),
                    )


        # Start the FlameAPI thread used for incoming messages and health checks
        self.flame_log("\tStarting FlameApi thread...", end="", halt_submission=True)
        try:
            self._flame_api_thread = Thread(target=self._start_flame_api)
            self._status_sync = status_sync
            self._flame_api_thread.start()
            self.flame_log("success", append=True)
        except Exception as e:
            self._flame_api_thread = None
            self.flame_log(
                "failed",
                log_type=LogTypeLiteral.CRITICAL.value,
                append=True,
                hidden_error_msg=repr(e),
            )

        if all(
                [
                    self._message_broker_api,
                    self._po_api,
                    self._storage_api,
                    self._data_api,
                    self._flame_api_thread,
                ]
        ):
            self._flame_logger.set_runstatus(AnalysisStatus.EXECUTING.value)
            self.flame_log("FlameCoreSDK ready")
            self._file_system_lock = os.listdir(os.getcwd())
        else:
            self.flame_log(
                "FlameCoreSDK startup failed", log_type=LogTypeLiteral.CRITICAL.value
            )

    ########################################General##################################################
    def get_aggregator_id(self) -> Optional[str]:
        """
        Returns node_id of node dedicated as aggregator
        :return:
        """
        for participant in self.get_participants():
            if participant["nodeType"] == "aggregator":
                return participant["nodeId"]
        return None

    def get_participants(self) -> list[dict[str, str]]:
        """
        Returns a list of all participant configs in the analysis. Note: This will only return the participating nodes'
        types, which are not to be confused with the nodes' roles (see ``self.partner_role_call(...)`` or
        ``self.full_role_call(...)`` instead).
        :return: the list of participants
        """
        return self._message_broker_api.participants

    def get_participant_ids(self) -> list[str]:
        """
        Returns a list of all participant ids in the analysis
        :return: the list of participant ids
        """
        return [p["nodeId"] for p in self.get_participants()]

    def get_analysis_id(self) -> str:
        """
        Returns the analysis id
        :return: the analysis id
        """
        return self.config.analysis_id

    def get_project_id(self) -> str:
        """
        Returns the project id
        :return: the project id
        """
        return self.config.project_id

    def get_id(self) -> str:
        """
        Returns the node id
        :return: the node id
        """
        return self.config.node_id

    def get_type(self) -> Literal["default", "aggregator"]:
        """
        Returns the node type. ``"aggregator"`` means that the node can submit final results using
        ``"self.submit_final_result(...)"``, else ``"default"``.
        :return: the type of this node
        """
        return self.config.node_type

    def get_role(self) -> str:
        """
        Returns the node role. Immediately after node analysis initialization equal to ``self.get_type()``,
        if not set manually via ``self.set_role(...)``.
        :return: the role of this node
        """
        return self.config.node_role

    def set_role(self, role: str) -> str:
        """
        Sets the role of this node.
        :return: the role of this node
        """
        return self.config.set_role(role)

    def partner_role_call(
            self,
            node_ids: list[str],
            max_attempts: int = 1,
            timeout: Optional[int] = None,
            attempt_timeout: int = 10,
    ) -> dict[str, Optional[str]]:
        """
        Returns a dict of roles for partner nodes given their node_ids. Will set None as value instead, if respective
        node_id could not be found in get_participant_ids, or if timeout was reached.
        :return: the role of partner node
        """
        returned_roles = {}
        verified_partner_node_ids = []
        for id in node_ids:
            if id in self.get_participant_ids():
                verified_partner_node_ids.append(id)
            else:
                self.flame_log(
                    f"Found unknown node_id in partner_role_call input id={id} not "
                    f"contained in participant_ids. Excluding this id for result.",
                    log_type=LogTypeLiteral.WARNING.value,
                )
        acknowledged, _ = self.send_message(
            receivers=verified_partner_node_ids,
            message_category="role_call",
            message={},
            max_attempts=max_attempts,
            timeout=timeout,
            attempt_timeout=attempt_timeout,
        )
        message_dict = self.await_messages(
            senders=verified_partner_node_ids,
            message_category="role_call_answer",
            timeout=timeout,
        )
        for node_id in verified_partner_node_ids:
            returned_roles[node_id] = (
                message_dict[node_id][-1].body["role"] if message_dict else None
            )
        return returned_roles

    def full_role_call(
            self,
            max_attempts: int = 1,
            timeout: Optional[int] = None,
            attempt_timeout: int = 10,
    ) -> dict[str, Optional[str]]:
        """
        Returns a dictionary containing of all roles of all partner nodes. Will individually return None instead of a
        role value, if timeout was reached.
        :return: the role of the node
        """
        return self.partner_role_call(
            node_ids=self.get_participant_ids(),
            max_attempts=max_attempts,
            timeout=timeout,
            attempt_timeout=attempt_timeout,
        )

    def get_self_node_index(self) -> int:
        """
        Returns the index of the executing node id from list containing all analysis node ids sorted alphanumerically.
        :return: the node id index
        """
        return self.get_node_index(self.get_id())

    def get_node_index(self, node_id: str) -> Optional[int]:
        """
        Returns the index of the given node id from list containing all analysis node ids sorted alphanumerically.
        If the given id cannot be found returns None.
        :return: the node id index or None
        """
        id_list = self.get_participant_ids()
        id_list.append(self.get_id())
        if node_id in id_list:
            return sorted(id_list).index(node_id)
        else:
            self.flame_log(
                f"\tSearched node id '{node_id}' not found during indexing attempt",
                log_type=LogTypeLiteral.WARNING.value,
            )
            return None

    def analysis_finished(self) -> bool:
        """
        Sends a signal to all nodes to set their node_finished to True, then sets the node to executed
        :return:
        """
        if self.get_participant_ids():
            self.send_message(
                self.get_participant_ids(),
                "analysis_finished",
                {},
                max_attempts=5,
                attempt_timeout=30,
            )

        return self._node_finished()

    def node_has_data(self) -> bool:
        """
        Returns whether the node has access to data via DataAPI
        :return: bool
        """
        return isinstance(self._data_api, DataAPI)

    def ready_check(
            self,
            nodes: list[str] = "all",
            attempt_interval: int = 30,
            timeout: Optional[int] = None,
    ) -> dict[str, bool]:
        """
        Waits until specified partner nodes in a federated system are ready.

        This function sends repeated "ready check" messages to the provided nodes via the `FlameCoreSDK`
        and waits for acknowledgments indicating readiness. The function continues to retry at the
        specified interval until all nodes respond or the timeout is reached.

        Parameters:
            nodes (list[str]): A list of node identifiers to check for readiness.
            attempt_interval (int, optional): The interval (in seconds) between successive attempts.
                                              Defaults to 30 seconds.
            timeout (int, optional): The maximum time (in seconds) to wait for all nodes to respond.
                                     If `None`, the function waits indefinitely.

        Returns:
            dict[str, bool]: A dictionary mapping each node identifier to a boolean indicating whether
                             the node responded before the timeout.

        Raises:
            ValueError: If the `nodes` list is empty.
            FlameCoreSDKError: If there are issues communicating with the nodes.

        Example:
            ```python
            flame = FlameCoreSDK()
            nodes = get_participant_ids() # ["node1", "node2", "node3"]
            result = wait_until_partners_ready(flame, nodes, attempt_interval=15, timeout=120)
            print(result)  # {"node1": True, "node2": True, "node3": False}
            ```
        """
        if nodes == "all":
            nodes = self.get_participant_ids()

        received = {node: False for node in nodes}

        start_time = datetime.now()

        time_passed = (datetime.now() - start_time).seconds
        nodes = nodes.copy()
        while (not all(received.values())) and (
                (timeout is None) or (time_passed < timeout)
        ):
            acknowledged_list, _ = self.send_message(
                receivers=nodes,
                message_category="ready_check",
                message={},
                timeout=attempt_interval,
            )
            for node in acknowledged_list:
                received[node] = True
                nodes.remove(node)

            time.sleep(1)
            time_passed = (datetime.now() - start_time).seconds

        return received

    def flame_log(
            self,
            msg: Union[str, bytes, Iterable],
            sep: str = "",
            end: str = "",
            log_type: str = LogTypeLiteral.INFO.value,
            append: bool = False,
            halt_submission: bool = False,
            hidden_error_msg: Optional[str] = None,
    ) -> None:
        """
        Prints logs to console and submits them to the hub (as soon as a connection is established, until then they will be queued).
        :param msg:
        :param sep:
        :param end:
        :param log_type:
        :param append:
        :param halt_submission:
        :param hidden_error_msg:
        :return:
        """
        if log_type != LogTypeLiteral.ERROR.value:
            self._flame_logger.new_log(
                msg=msg,
                sep=sep,
                end=end,
                log_type=log_type,
                append=append,
                halt_submission=halt_submission,
                hidden_error_msg=hidden_error_msg,
            )
        else:
            self._flame_logger.raise_error(
                message=msg, hidden_error_msg=hidden_error_msg
            )

    def get_progress(self) -> int:
        """
        Return current progress integer of this analysis
        :return int: current progress integer
        """
        return self._flame_logger.progress

    def set_progress(self, progress: Union[int, float]) -> None:
        """
        Set current progress integer of this analysis (float values will be turned into integer values immediately)
        :param progress: current progress integer (int/float)
        :return:
        """
        self._flame_logger.set_progress(progress)

    def set_checkpoint(
            self, kwargs: dict[str, Any], file_paths: Optional[list[str]] = None
    ) -> None:
        """
        Saves given kwargs into local node storage for future analysis retrieval. raise Warning for incorrect format
        of kwargs

        :param kwargs:
        :return:
        """
        if not isinstance(kwargs, dict):
            self.flame_log(
                msg=f"Expected dictionary object for kwargs in checkpoint save but received {type(kwargs)}."
                    f" Could not save checkpoint",
                log_type=LogTypeLiteral.WARNING.value,
            )
        elif not any(isinstance(key, str) for key in kwargs.keys()):
            self.flame_log(
                msg=f"Expected string object for kwargs keys in checkpoint save but received "
                    f"{[type(k) for k in kwargs.keys()]}. Could not save checkpoint",
                log_type=LogTypeLiteral.WARNING.value,
            )
        else:
            i = len(self.get_local_tags(CHECKPOINT_TAG_PREFIX)) + 1
            self.flame_log(
                msg=f"Saved checkpoint no.{i}", log_type=LogTypeLiteral.INFO.value
            )

            file_system_diff = {}
            list_dir = os.listdir(os.getcwd())
            if file_paths is not None:
                list_dir.extend(file_paths)
            self.flame_log(
                f"to be added: {list_dir}", log_type=LogTypeLiteral.DEBUG.value
            )
            self.flame_log(
                f"locked: {self._file_system_lock}", log_type=LogTypeLiteral.DEBUG.value
            )
            for e in list_dir:
                if e not in self._file_system_lock:
                    self.flame_log(
                        f"found to differ: {e}", log_type=LogTypeLiteral.DEBUG.value
                    )
                    e_path = os.path.join(os.getcwd(), e)
                    for path, subdirs, files in os.walk(e_path):
                        if files:
                            for name in files:
                                file_path = os.path.join(path, name)
                                with open(file_path, "rb") as f:
                                    file_system_diff[file_path] = f.read()
                                self.flame_log(
                                    f"save file: {file_path}",
                                    log_type=LogTypeLiteral.DEBUG.value,
                                )
                        elif (not subdirs) and (not files):
                            file_system_diff[path] = []
                            self.flame_log(
                                f"save empty dir: {path}",
                                log_type=LogTypeLiteral.DEBUG.value,
                            )

            self._storage_api.save_intermediate_data(
                data=(kwargs, file_system_diff),
                location="local",
                tag=f"{CHECKPOINT_TAG_PREFIX}{i}-end",
            )

    def load_checkpoint(self, index: int) -> Optional[dict[str, Any]]:
        """
        Load saved kwargs from previous checkpoint with given index. return None if not found

        :param index:
        :return kwargs:
        """
        checkpoint_name = f"{CHECKPOINT_TAG_PREFIX}{index}-end"
        locally_tagged_saves = self.get_local_tags(checkpoint_name)
        if len(locally_tagged_saves) == 1:
            self.flame_log(
                msg=f"Loading checkpoint no.{index}", log_type=LogTypeLiteral.INFO.value
            )
            kwargs, file_system_diff = self.get_intermediate_data(
                location="local", tag=checkpoint_name
            )[0]
            for k, v in file_system_diff.items():
                is_file = bool(v)
                for i in range(len(k.split("/"))):
                    current_path = os.path.join(os.getcwd(), *k.split("/")[: i + 1])
                    self.flame_log(
                        f'current_path: {current_path}, '
                        f'is_file: {is_file}, '
                        f'exists: {os.path.exists(current_path)}, '
                        f'last element: {i == len(k.split("/")) - 1}',
                        log_type=LogTypeLiteral.DEBUG.value,
                    )
                    if is_file:
                        if (
                                (not os.path.exists(current_path)) and
                                (i < len(k.split("/")) - 1)
                        ):
                            os.mkdir(current_path)
                            self.flame_log(
                                f"create dir: {current_path}",
                                log_type=LogTypeLiteral.DEBUG.value,
                            )
                        elif i == len(k.split("/")) - 1:
                            with open(k, "wb") as f:
                                f.write(v)
                            self.flame_log(
                                f"write file: {k}", log_type=LogTypeLiteral.DEBUG.value
                            )
                    else:
                        if not os.path.exists(current_path):
                            os.mkdir(current_path)
                            self.flame_log(
                                f"create dir: {current_path}",
                                log_type=LogTypeLiteral.DEBUG.value,
                            )
            return kwargs
        elif len(locally_tagged_saves) > 1:
            self.flame_log(
                msg=f"Error: Loading checkpoint no.{index} failed. Multiple saves under same tag found",
                log_type=LogTypeLiteral.ERROR.value,
            )
            return None
        else:
            self.flame_log(
                msg=f"No checkpoint {index} was found. Returning None",
                log_type=LogTypeLiteral.WARNING.value,
            )
            return None

    def fhir_to_csv(
            self,
            fhir_data: dict[str, Any],
            col_key_seq: str,
            value_key_seq: str,
            input_resource: str,
            row_key_seq: Optional[str] = None,
            row_id_filters: Optional[list[str]] = None,
            col_id_filters: Optional[list[str]] = None,
            row_col_name: str = "",
            separator: str = ",",
            output_type: Literal["file", "dict"] = "file",
    ) -> Optional[Union[StringIO, dict[Any, dict[Any, Any]]]]:
        """
        Convert a FHIR Bundle (or other FHIR-formatted dict) to CSV, pivoting on specified keys.

        This method extracts identifier fields for rows and columns from each FHIR entry,
        applies optional filters, and produces either a CSV‐formatted file-like object
        or a nested dictionary representation

        :param fhir_data: FHIR data to convert
        :param col_key_seq:
        :param value_key_seq:
        :param input_resource:
        :param row_key_seq:
        :param row_id_filters:
        :param col_id_filters:
        :param row_col_name:
        :param separator:
        :param output_type:
        :return: CSV formatted data as StringIO or dict
        """
        if type(self._data_api) == DataAPI:
            return fhir_to_csv(
                fhir_data=fhir_data,
                col_key_seq=col_key_seq,
                value_key_seq=value_key_seq,
                input_resource=input_resource,
                flame_logger=self._flame_logger,
                row_key_seq=row_key_seq,
                row_id_filters=row_id_filters,
                col_id_filters=col_id_filters,
                row_col_name=row_col_name,
                separator=separator,
                output_type=output_type,
                data_client=self._data_api,
            )
        else:
            self.flame_log(
                "Data API is not available, cannot convert FHIR to CSV",
                log_type=LogTypeLiteral.WARNING.value,
            )
            return None

    ########################################Message Broker Client####################################
    def send_message(
            self,
            receivers: list[str],
            message_category: str,
            message: dict,
            max_attempts: int = 1,
            timeout: Optional[int] = None,
            attempt_timeout: int = 10,
    ) -> tuple[list[str], list[str]]:
        """
        Send a message to the specified nodes
        :param receivers: list of node ids to send the message to
        :param message_category: a string that specifies the message category
        :param message: the message to send
        :param max_attempts: the maximum number of attempts to send the message
        :param timeout: time in seconds to wait for the message acknowledgement, if None waits indefinitely
        :param attempt_timeout: timeout of each attempt, if timeout is None (the last attempt will be indefinite though)
        :return: a tuple of nodes ids that acknowledged and not acknowledged the message
        """
        return asyncio.run(
            self._message_broker_api.send_message(
                receivers,
                message_category,
                message,
                max_attempts,
                timeout,
                attempt_timeout,
            )
        )

    def await_messages(
            self,
            senders: list[str],
            message_category: str,
            message_id: Optional[str] = None,
            timeout: Optional[int] = None,
    ) -> dict[str, Optional[list[Message]]]:
        """
        Wait for responses from the specified nodes
        :param senders: list of node ids to wait for
        :param message_category: the message category to wait for
        :param message_id: optional message id to wait for
        :param timeout: time in seconds to wait for the message, if None waits indefinitely
        :return:
        """
        return asyncio.run(
            self._message_broker_api.await_messages(
                senders, message_category, message_id, timeout
            )
        )

    def get_messages(
            self, status: Literal["unread", "read"] = "unread"
    ) -> list[Message]:
        """
        Get all messages that have been sent to the node
        :param status: the status of the messages to get
        :return:
        """
        return self._message_broker_api.get_messages(status)

    def delete_messages(self, message_ids: list[str]) -> int:
        """
        Delete messages from the node
        :param message_ids: list of message ids to delete
        :return: the number of messages deleted
        """
        return self._message_broker_api.delete_messages_by_id(message_ids)

    def clear_messages(
            self,
            status: Literal["read", "unread", "all"] = "read",
            min_age: Optional[int] = None,
    ) -> int:
        """
        Deletes all messages by status (default: read messages) and if they are older than the specified min_age. It
        returns the number of deleted messages.
        :param status: the status of the messages to clear
        :param min_age: is set, only the messages with the specified status that are older than the limit in seconds
        are deleted
        :return: the number of messages cleared
        """
        return self._message_broker_api.clear_messages(status, min_age)

    def send_message_and_wait_for_responses(
            self,
            receivers: list[str],
            message_category: str,
            message: dict,
            max_attempts: int = 1,
            timeout: Optional[int] = None,
            attempt_timeout: int = 10,
    ) -> dict[str, Optional[list[Message]]]:
        """
        Sends a message to all specified nodes and waits for responses, (combines send_message and await_responses)
        :param receivers: list of node ids to send the message to
        :param message_category: a string that specifies the message category,
        :param message: the message to send
        :param max_attempts: the maximum number of attempts to send the message
        :param timeout: time in seconds to wait for the message acknowledgement, if None waits indefinitely
        :param attempt_timeout: timeout of each attempt, if timeout is None (the last attempt will be indefinite though)
        :return: the responses
        """
        return self._message_broker_api.send_message_and_wait_for_responses(
            receivers, message_category, message, max_attempts, timeout, attempt_timeout
        )

    ########################################Storage Client###########################################
    def submit_final_result(
            self,
            result: Any,
            output_type: Union[Literal["str", "bytes", "pickle"], list] = "str",
            multiple_results: bool = False,
            filename: Optional[Union[str, list[str]]] = None,
            local_dp: Optional[LocalDifferentialPrivacyParams] = None,
    ) -> Union[dict[str, str], list[dict[str, str]]]:
        """
        sends the final result to the hub. Making it available for analysts to download.
        This method is only available for nodes for which the method `get_role(self)` returns "aggregator".
        :param result: the final result (single object or list of objects). If a list is provided,
                       each element will be submitted separately by calling the endpoint multiple times.
        :param output_type: output type of final results (can be list of type literals if multiple_results=True, default: string)
        :param multiple_results: whether the result is to be split into separate results (per element in tuple) or a single result
        :param filename: optional filename for the result file on the hub. For multiple_results, pass a list of names
                         (one per element) or a single string (auto-indexed as name_1, name_2, …). Defaults to
                         auto-generated name(s) when None.
        :param local_dp: parameters for local differential privacy, only for final floating-point type results
        :return: the request status code (single dict if result is not a list, list of dicts if result is a list)
        """
        return self._storage_api.submit_final_result(
            result, output_type, multiple_results, filename, local_dp
        )

    def save_intermediate_data(
            self,
            data: Any,
            location: Literal["local", "global"],
            remote_node_ids: Optional[list[str]] = None,
            tag: Optional[str] = None,
    ) -> Optional[Union[dict[str, dict[str, str]], dict[str, str]]]:
        """
        Saves intermediate results/data either on the hub (location="global"), or locally (location="local")
        :param data: the result to save
        :param location: the location to save the result, local saves in the node, global saves in central instance of MinIO
        :param remote_node_ids: optional remote node ids (used for accessing remote node's public key for encryption)
        :param tag: optional storage tag
        :return: the request status code{"status":, "url":, "id": }, or dict of said dicts if encrypted mode is used, i.e. remote_node_ids are set
        """
        if (location == "global") and (remote_node_ids is None):
            self.flame_log(
                msg="remote_node_ids must be provided when saving global intermediate data",
                log_type=LogTypeLiteral.ERROR.value,
            )
        elif (tag is not None) and (CHECKPOINT_TAG_PREFIX in tag):
            self.flame_log(
                msg=f"Provided the tag='{tag}' containing '{CHECKPOINT_TAG_PREFIX}' which is a protected flag for "
                    f"checkpoint saves. Data was not saved.",
                log_type=LogTypeLiteral.WARNING.value,
            )
        else:
            return self._storage_api.save_intermediate_data(
                data, location=location, remote_node_ids=remote_node_ids, tag=tag
            )
        return None

    def get_intermediate_data(
            self,
            location: Literal["local", "global"],
            query: Optional[str] = None,
            tag: Optional[str] = None,
            tag_option: Optional[Literal["all", "last", "first"]] = "all",
    ) -> Any:
        """
        returns the intermediate data with the specified id
        :param location: the location to get the result, local gets in the node, global gets in central instance of MinIO
        :param query: the query of the result to get
        :param tag: optional storage tag of targeted local result
        :param tag_option: return mode if multiple tagged data are found
        :return: the result
        """
        return self._storage_api.get_intermediate_data(
            location=location, query=query, tag=tag, tag_option=tag_option
        )

    def send_intermediate_data(
            self,
            receivers: list[str],
            data: Any,
            message_category: str = "intermediate_data",
            max_attempts: int = 1,
            timeout: Optional[int] = None,
            attempt_timeout: int = 10,
    ) -> tuple[list[str], list[str]]:
        """
        Sends intermediate data to specified receivers using the Result Service and Message Broker.

        This function saves the provided data using the Result Service and then sends a message to
        the specified receivers via the Message Broker, notifying them of the availability of the
        intermediate data. The message includes the `result_id` of the saved data.

        Parameters:
            receivers (list[str]): A list of node identifiers to which the intermediate data will be sent.
            data (Any): The intermediate data to be sent. This can be of any serializable type.
            message_category (str, optional): A string specifying the category of the message.
                                              Defaults to "intermediate_data".
            max_attempts (int): the maximum number of attempts to send the message
            timeout (int, optional): time in seconds to wait for the message acknowledgement, if None waits indefinitely
            attempt_timeout (int): timeout of each attempt, if timeout is None (the last attempt will be indefinite though)

        Returns:
            tuple[list[str], list[str]]:
                - A list of node IDs that successfully received the message.
                - A list of node IDs that failed to receive the message.

        Example:
            ```python
            receivers = ["node1", "node2", "node3"]
            data = {"key": "value"}

            successful, failed = send_intermediate_data(receivers, data)

            print("Successful nodes:", successful)  # e.g., ["node1", "node2"]
            print("Failed nodes:", failed)  # e.g., ["node3"]
            ```
        """

        result_id_body = {
            k: v["id"]
            for k, v in self.save_intermediate_data(
                data, "global", remote_node_ids=receivers
            ).items()
        }
        return self.send_message(
            receivers,
            message_category,
            {"result_id": result_id_body},
            max_attempts,
            timeout,
            attempt_timeout,
        )

    def await_intermediate_data(
            self,
            senders: list[str],
            message_category: str = "intermediate_data",
            timeout: Optional[int] = None,
    ) -> dict[str, Any]:
        """
        Waits for messages containing intermediate data ids from specified senders and retrieves the data.

        This function listens for messages of a specified category from the provided senders. Once a
        message is received, it retrieves the intermediate data associated with the `result_id`
        included in the message. The function returns a dictionary mapping each sender to their
        corresponding data or `None` if no data was received within the timeout period.

        Parameters:
            senders (list[str]): A list of sender node identifiers to listen for.
            message_category (str, optional): The category of the message to wait for.
                                              Defaults to "intermediate_data".
            timeout (int, optional): The maximum time (in seconds) to wait for messages.
                                     If `None`, waits indefinitely.

        Returns:
            dict[str, Any]: A dictionary where the keys are sender node IDs and the values are the
                            intermediate data retrieved for each sender. If no data is received from
                            a sender within the timeout period, its value will be `None`.


        Example:
            ```python
            senders = ["node1", "node2"]

            # Wait for intermediate data from the senders
            data = await_intermediate_data(senders, timeout=60)

            # Output the retrieved data
            print(data)
            # Example: {"node1": {"key": "value"}, "node2": None}
            ```
        """
        data_dict = {sender: None for sender in senders}
        message_dict = self.await_messages(senders, message_category, timeout=timeout)
        self.flame_log(
            f"message_dict {dict([(k, str(v)[:20]) for k, v in data_dict.items()])}",
            log_type=LogTypeLiteral.DEBUG.value
        )
        for sender, message_list in message_dict.items():
            if message_list:
                result_id_body = message_list[-1].body["result_id"]
                result_query = result_id_body[self.config.node_id]
                data_dict[sender] = self.get_intermediate_data(
                    location="global", query=result_query
                )
                self.flame_log(
                    f"data_dict {dict([(k, str(v)[:20]) for k, v in data_dict.items()])}",
                    log_type=LogTypeLiteral.DEBUG.value
                )
        return data_dict

    def get_local_tags(self, filter: Optional[str] = None) -> list[str]:
        """
        returns the list of tags used to save local results
        :param filter: filter tags by a substring
        :return: the list of tags
        """
        return self._storage_api.get_local_tags(filter)

    ########################################Data Client#######################################
    def get_data_sources(self) -> Optional[list[dict[str, Any]]]:
        """
        Returns a list of all data sources available for this project.
        :return: the list of data sources
        """
        if self.node_has_data():
            return self._data_api.get_data_sources()
        else:
            self.flame_log(
                "Data API is not available, cannot retrieve data sources",
                log_type=LogTypeLiteral.WARNING.value,
            )
            return None

    def get_data_client(self, data_id: str) -> Optional[AsyncClient]:
        """
        Returns the data client for a specific fhir or S3 store used for this project.
        :param data_id: the id of the data source
        :return: the data client
        """
        if self.node_has_data():
            return self._data_api.get_data_client(data_id)
        else:
            self.flame_log(
                "Data API is not available, cannot retrieve data client",
                log_type=LogTypeLiteral.WARNING.value,
            )
            return None

    def get_fhir_data(
            self, fhir_queries: Optional[list[str]] = []
    ) -> Optional[list[dict[str, Union[str, dict]]]]:
        """
        Returns the data from the FHIR store for each of the specified queries.
        :param fhir_queries: list of queries to get the data
        :return:
        """
        if self.node_has_data():
            return self._data_api.get_fhir_data(fhir_queries)
        else:
            self.flame_log(
                "Data API is not available, cannot retrieve FHIR data",
                log_type=LogTypeLiteral.WARNING.value,
            )
            return None

    def get_s3_data(
            self, s3_keys: Optional[list[str]] = []
    ) -> Optional[list[dict[str, bytes]]]:
        """
        Returns the data from the S3 store associated with the given key.
        :param s3_keys:f
        :return:
        """
        if self.node_has_data():
            return self._data_api.get_s3_data(s3_keys)
        else:
            self.flame_log(
                "Data API is not available, cannot retrieve S3 data",
                log_type=LogTypeLiteral.WARNING.value,
            )
            return None

    ###################################PLUGIN - NextFlow###########################################
    def start_nf_run(
            self,
            pipeline_name: str,
            run_args: list[str],
            s3_keys: Optional[list[tuple[str, bool]]] = None,
            refs: Optional[dict[str, str]] = None
    ) -> None:
        """
        Start a Nextflow run through the NextFlow plugin (only one run at a time). Input files are read from the
        project's S3 data source (or its first data source if none is S3); requires the Data API.
        :param pipeline_name: the pipeline to run, e.g. 'nf-core/sarek'
        :param run_args: command line arguments passed on to Nextflow
        :param s3_keys: input files as (s3_key, is_samplesheet) pairs
        :param refs: reference data as {pipeline_param: location}, appended to run_args as '--pipeline_param location'
        :return:
        """
        plugins = get_plugins()
        if self._check_plugin_connection("nf"):
            data_sources = self.get_data_sources()
            if data_sources is None:
                self.flame_log("Data API is not available, cannot start NF run", log_type=LogTypeLiteral.WARNING.value)
                return

            datastore = ""
            for data_source in data_sources:
                if any(str(p).rstrip("/").endswith("/s3") for p in data_source.get("paths", [])):
                    datastore = data_source["name"]
                    break
            if not datastore:
                datastore = data_sources[0]["name"]

            getattr(self, plugins["nf"]["api"]).start_nf_run(datastore=datastore,
                                                             pipeline_name=pipeline_name,
                                                             run_args=run_args,
                                                             s3_keys=s3_keys,
                                                             refs=refs)

    def stop_nf_run(self, salvaged_paths: list[str] = []) -> None:
        """
        Stop the current Nextflow run of this node.
        :param salvaged_paths: paths of the run's output the launcher should keep
        :return:
        """
        plugins = get_plugins()
        if self._check_plugin_connection("nf"):
            getattr(self, plugins["nf"]["api"]).stop_nf_run(salvaged_paths=salvaged_paths)

    def await_nf_termination(self) -> Optional[dict[str, str]]:
        """
        Block until the current Nextflow run has concluded.
        :return: the run manifest posted by the launcher, or None if no run is in progress or the plugin is not connected
        """
        plugins = get_plugins()
        if self._check_plugin_connection("nf"):
            return getattr(self, plugins["nf"]["api"]).await_termination()
        else:
            return None

    def start_nf_run_and_await_termination(
            self,
            pipeline_name: str,
            run_args: list[str],
            s3_keys: list[tuple[str, bool]] = None,
            refs: dict[str, str] = None
    ) -> Optional[dict[str, str]]:
        """
        Start a Nextflow run and block until it has concluded (see start_nf_run and await_nf_termination).
        :param pipeline_name: the pipeline to run, e.g. 'nf-core/sarek'
        :param run_args: command line arguments passed on to Nextflow
        :param s3_keys: input files as (s3_key, is_samplesheet) pairs
        :param refs: reference data as {pipeline_param: location}
        :return: the run manifest posted by the launcher, or None
        """
        self.start_nf_run(pipeline_name, run_args, s3_keys, refs)
        return self.await_nf_termination()

    def retrieve_nf_run_results(self, data_urls: list[str]) -> list[Any]:
        """
        Retrieve the result files of a concluded Nextflow run from local intermediate data storage.
        :param data_urls: urls of the result files (only the part after the last '/' is used as storage id)
        :return: the retrieved results, in the order of data_urls
        """
        results = []
        for url in data_urls:
            # TODO: fix local data url as local intermediate data storage
            results.append(self.get_intermediate_data('local', url.rsplit('/', 1)[1]))
            pass
        return results

    ########################################Internal###############################################
    def _start_flame_api(self) -> None:
        """
        Start the flame api, this is used for incoming messages from the message broker and health checks
        :return:
        """
        plugins = get_plugins()
        if plugins:
            plugin_clients = {}
            for value in plugins.values():
                api_attribute = getattr(self, value["api"], None)
                plugin_clients[value["client"]] = api_attribute.client if api_attribute is not None else None
        else:
            plugin_clients = None

        self.flame_api = FlameAPI(
            self._message_broker_api.message_broker_client,
            self._data_api.data_client if self.node_has_data() else self._data_api,
            self._storage_api.storage_client,
            self._po_api.po_client,
            self._flame_logger,
            self.config.analysis_token,
            finished_check=self._has_finished,
            finishing_call=self._node_finished,
            status_sync=self._status_sync,
            plugin_clients=plugin_clients
        )

    def _node_finished(self) -> bool:
        """
        Set the node to finished, this will send a signal to stop the container from running.
        Needs to be called when all processing is done.
        :return:
        """
        if self._flame_logger.runstatus != AnalysisStatus.EXECUTED.value:
            self.set_progress(100)
            self._flame_logger.set_runstatus(AnalysisStatus.EXECUTED.value)
            self.flame_log("Node finished successfully")
            self.config.finish_analysis()
        return self.config.finished

    def _has_finished(self) -> bool:
        """
        Check if the node itself has finished processing (used by the flame api)
        :return:
        """
        return self.config.finished

    def _check_plugin_connection(self, plugin_identifier: str) -> bool:
        """
        Check whether a plugin's API was connected at startup, logging a warning if not.
        :param plugin_identifier: key of the plugin in get_plugins(), e.g. 'nf'
        :return: True if the plugin's API is available
        """
        plugins = get_plugins()
        if getattr(self, plugins[plugin_identifier]["api"], None) is None:
            self.flame_log(
                f'{plugins[plugin_identifier]["service_name"]} plugin is not connected to FlameSDK. '
                f'Ignoring attempted access.',
                log_type=LogTypeLiteral.WARNING.value
            )
            return False
        else:
            return True
