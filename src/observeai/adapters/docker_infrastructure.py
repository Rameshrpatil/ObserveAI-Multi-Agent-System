import logging
import asyncio
import docker
from typing import Optional, List, Dict, Any

logger = logging.getLogger(__name__)

class DockerInfrastructureAdapter:
    def __init__(self):
        """
        Initializes the Docker Infrastructure Adapter.
        Expects access to the local Docker daemon (e.g., via /var/run/docker.sock).
        """
        try:
            self.client = docker.from_env()
            logger.info("DockerInfrastructureAdapter initialized successfully.")
        except Exception as e:
            logger.error(f"Failed to initialize Docker client: {e}")
            self.client = None

    def _find_container(self, service_name: str):
        """Find a Docker container matching the given service name (synchronous).
        
        Handles docker-compose naming conventions like 'project-service-1'.
        Uses tiered matching: exact → compose pattern → label → precise fallback.
        """
        import re as _re
        containers = self.client.containers.list(all=True)
        
        # Normalize service name for matching
        service_key = service_name.lower().replace("_", "-")
        
        # --- Pass 1: Exact name match ---
        for container in containers:
            name = container.name.lower()
            if service_key == name:
                return container

        # --- Pass 2: Docker-compose style ending with -{service_name}-{N} ---
        # Matches patterns like "project-service-name-1", "myapp-payment-service-2"
        compose_pattern = _re.compile(
            rf'^[a-z0-9_-]+-{_re.escape(service_key)}-\d+$'
        )
        for container in containers:
            name = container.name.lower()
            if compose_pattern.match(name):
                return container

        # --- Pass 3: Docker-compose label exact match ---
        for container in containers:
            labels = container.labels or {}
            compose_service = labels.get("com.docker.compose.service", "").lower()
            if compose_service and service_key == compose_service:
                return container

        # --- Pass 4: Precise fallback – service_key must appear as a distinct
        #     segment (bounded by '-' or start/end of string) ---
        segment_pattern = _re.compile(
            rf'(?:^|-){_re.escape(service_key)}(?:-|$)'
        )
        for container in containers:
            name = container.name.lower()
            if segment_pattern.search(name):
                return container
        
        return None

    def _restart_sync(self, service_name: str) -> bool:
        """Synchronous restart logic — called via asyncio.to_thread() to avoid blocking."""
        if not self.client:
            logger.error("Cannot restart service: Docker client not initialized.")
            return False

        try:
            target_container = self._find_container(service_name)
                    
            if not target_container:
                containers = self.client.containers.list(all=True)
                logger.error(
                    f"No Docker container found matching '{service_name}'. "
                    f"Available: {[c.name for c in containers]}"
                )
                return False

            if target_container.status != "running":
                logger.info(f"Container '{target_container.name}' is '{target_container.status}', starting it...")
                target_container.start()
            else:
                logger.info(f"Restarting Docker container '{target_container.name}' (ID: {target_container.short_id})...")
                target_container.restart()
            
            logger.info(f"✅ Docker container '{target_container.name}' remediated successfully.")
            return True
            
        except docker.errors.APIError as e:
            logger.error(f"Docker API Error while restarting {service_name}: {e}")
            return False
        except Exception as e:
            logger.error(f"Unexpected error restarting {service_name} via Docker: {e}")
            return False

    async def restart_service(self, service_name: str) -> bool:
        """Restarts a Docker container matching the given service name.
        
        Runs the blocking Docker API calls in a thread pool to avoid
        blocking the asyncio event loop.
        """
        return await asyncio.to_thread(self._restart_sync, service_name)

    def _get_status_sync(self, service_name: str) -> Optional[str]:
        """Synchronous status check — called via asyncio.to_thread()."""
        if not self.client:
            return None
        try:
            target = self._find_container(service_name)
            if target:
                return target.status
            return "not_found"
        except Exception as e:
            logger.error(f"Error getting Docker status for {service_name}: {e}")
            return None

    async def get_service_status(self, service_name: str) -> Optional[str]:
        """Gets the status of a Docker container matching the given service name."""
        return await asyncio.to_thread(self._get_status_sync, service_name)
