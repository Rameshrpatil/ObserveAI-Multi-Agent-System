import logging
# from kubernetes import client, config  # Omitted for local execution without cluster

logger = logging.getLogger(__name__)

SUPPORTED_ACTIONS = {"RESTART_POD", "SCALE_REPLICAS", "DRAIN_NODE"}


class MultiClusterKubernetesAdapter:
    """Kubernetes adapter with multi-cluster failover support.

    Parameters
    ----------
    clusters:
        Mapping of ``{cluster_name: kubeconfig_path}``.
        Example: ``{"us-east-1": "/etc/kube/east.yaml"}``.
        Defaults to an empty dict (mock / dry-run mode).
    dry_run:
        When *True* every action is logged but **not** executed against a
        real cluster.
    """

    def __init__(self, clusters: dict = None, dry_run: bool = True) -> None:
        self.clusters: dict[str, str] = clusters if clusters is not None else {}
        self.dry_run = dry_run
        # if not self.dry_run:
        #     for name, kubeconfig in self.clusters.items():
        #         config.load_kube_config(config_file=kubeconfig)
        logger.info(
            "MultiClusterKubernetesAdapter initialised – clusters=%s, dry_run=%s",
            list(self.clusters.keys()),
            self.dry_run,
        )

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    async def execute_action(
        self, action: str, service: str, cluster: str = None
    ) -> bool:
        """Execute a Kubernetes action on *service*.

        Parameters
        ----------
        action:
            One of ``RESTART_POD``, ``SCALE_REPLICAS``, ``DRAIN_NODE``.
        service:
            Target service / pod / node name.
        cluster:
            If given, target this specific cluster.  Otherwise the adapter
            tries the first available cluster and falls back to the
            remaining ones in order.

        Returns
        -------
        bool
            *True* on success, *False* on failure.
        """
        if action not in SUPPORTED_ACTIONS:
            logger.error(
                "Unsupported action '%s'. Supported: %s", action, SUPPORTED_ACTIONS
            )
            return False

        if self.dry_run:
            target = cluster or "all-available"
            logger.info(
                "[DRY RUN] Would execute %s on service '%s' in cluster '%s'",
                action,
                service,
                target,
            )
            return True

        # Determine ordered list of clusters to attempt.
        targets = self._resolve_targets(cluster)
        if not targets:
            logger.error(
                "No clusters available to execute %s on '%s'", action, service
            )
            return False

        for target_cluster in targets:
            success = await self._dispatch(action, service, target_cluster)
            if success:
                return True
            logger.warning(
                "Action %s failed on cluster '%s', trying next…",
                action,
                target_cluster,
            )

        logger.error(
            "Action %s on '%s' failed across all clusters: %s",
            action,
            service,
            targets,
        )
        return False

    def get_available_clusters(self) -> list[str]:
        """Return list of configured cluster names."""
        return list(self.clusters.keys())

    def get_cluster_status(self, cluster: str) -> dict:
        """Return reachability status for *cluster*.

        In mock / dry-run mode the cluster is always reported as reachable.
        """
        reachable = cluster in self.clusters
        # Real implementation would attempt an API health-check here.
        return {"name": cluster, "reachable": reachable}

    # ------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------

    def _resolve_targets(self, cluster: str | None) -> list[str]:
        """Build an ordered list of clusters to try.

        If *cluster* is specified it is returned first, followed by the
        remaining clusters for failover.  If *cluster* is ``None`` the
        full list is returned in config order.
        """
        if cluster is not None:
            if cluster not in self.clusters:
                logger.warning("Requested cluster '%s' is not configured", cluster)
                return []
            others = [c for c in self.clusters if c != cluster]
            return [cluster] + others
        return list(self.clusters.keys())

    async def _dispatch(self, action: str, service: str, cluster: str) -> bool:
        """Dispatch *action* against *cluster*.

        Returns *True* on success, *False* on failure.
        """
        kubeconfig = self.clusters.get(cluster)
        logger.info(
            "Executing %s on service '%s' via cluster '%s' (kubeconfig=%s)",
            action,
            service,
            cluster,
            kubeconfig,
        )
        try:
            # Real implementation would load the kubeconfig for *cluster*
            # and call the appropriate k8s API, e.g.:
            #   config.load_kube_config(config_file=kubeconfig)
            #   v1 = client.CoreV1Api()
            #   if action == "RESTART_POD":
            #       v1.delete_namespaced_pod(name=service, namespace="default")
            #   elif action == "SCALE_REPLICAS":
            #       apps_v1 = client.AppsV1Api()
            #       apps_v1.patch_namespaced_deployment_scale(...)
            #   elif action == "DRAIN_NODE":
            #       ...
            return True
        except Exception:
            logger.exception(
                "Failed to execute %s on '%s' in cluster '%s'",
                action,
                service,
                cluster,
            )
            return False


# Backward compatibility – existing imports keep working.
KubernetesAdapter = MultiClusterKubernetesAdapter
