"""Per-node configuration read from the container environment."""

import os


_TRUE_ENV_VALUES = ("true", "1", "yes", "on")


class NodeConfig:
    """Identity and credentials of the node this analysis container runs on.

    Everything except the node's role and id comes from environment variables
    injected by the platform. ``node_role``, ``node_type`` and ``node_id`` stay
    ``None`` until the MessageBroker handshake fills them in via
    :meth:`set_role` and :meth:`set_node_id`.
    """

    def __init__(self) -> None:
        """Read the analysis environment variables into the config."""
        # init analysis status
        self.finished = False

        # environment variables
        self.analysis_id = os.getenv("ANALYSIS_ID")
        self.project_id = os.getenv("PROJECT_ID")
        # Support older deployments that still inject KEYCLOAK_TOKEN.
        self.analysis_token = os.getenv("AUTHUP_TOKEN") or os.getenv("KEYCLOAK_TOKEN")
        self.data_source_token = os.getenv("DATA_SOURCE_TOKEN")
        self.nginx_name = f'nginx-{os.getenv("DEPLOYMENT_NAME")}'

        # tbd by MessageBroker
        self.node_role = None
        self.node_type = None
        self.node_id = None

    def set_role(self, role) -> None:
        """Record the role the MessageBroker assigned to this node.

        The first role seen also becomes the node's ``node_type``, which -
        unlike ``node_role`` - is not changed again afterwards.

        :param role: the node role, e.g. ``'aggregator'`` or ``'default'``
        """
        self.node_role = role
        if self.node_type is None:
            self.node_type = role

    def set_node_id(self, node_id) -> None:
        """Record the node id the MessageBroker assigned to this node.

        :param node_id: the id identifying this node within the analysis
        """
        self.node_id = node_id

    def finish_analysis(self) -> None:
        """Mark the analysis as finished, so the node stops accepting work."""
        self.finished = True

    def add_plugin_env(self, plugin_env: str) -> None:
        """Read a plugin's enable flag from the environment into the config.

        The flag is stored as a lower-case boolean attribute named after the
        variable (e.g. ``NF_PLUGIN`` -> ``self.nf_plugin``). It is ``True`` only
        for ``true``, ``1``, ``yes`` or ``on`` (case-insensitive), so an unset
        variable or e.g. ``false`` disables the plugin. An attribute that
        already exists is left untouched.

        :param plugin_env: name of the plugin's environment variable
        """
        if not hasattr(self, plugin_env.lower()):
            env_value = os.getenv(plugin_env, "")
            setattr(self, plugin_env.lower(), env_value.strip().lower() in _TRUE_ENV_VALUES)
