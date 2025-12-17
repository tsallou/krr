from __future__ import annotations

import logging
import os
from typing import Optional

from datadog_api_client import ApiClient, Configuration
from datadog_api_client.v2.api.metrics_api import MetricsApi

from robusta_krr.core.models.config import settings

logger = logging.getLogger("krr")


class DatadogNotConfigured(Exception):
    """Raised when Datadog credentials are not configured."""
    pass


class DatadogConnectionError(Exception):
    """Raised when connection to Datadog fails."""
    pass


class DatadogMetricsService:
    """Service for connecting to and querying Datadog API."""

    def __init__(self) -> None:
        self.api_key = self._get_api_key()
        self.app_key = self._get_app_key()
        self.site = self._get_site()
        self.cluster = settings.datadog_cluster
        self.metric_prefix = settings.datadog_metric_prefix

        if not self.api_key or not self.app_key:
            raise DatadogNotConfigured(
                "Datadog API key and App key are required. "
                "Set via --datadog-api-key/--datadog-app-key flags or DD_API_KEY/DD_APP_KEY env variables."
            )

        self._configuration = self._create_configuration()
        self._detected_prefix: Optional[str] = None

    def _get_api_key(self) -> Optional[str]:
        if settings.datadog_api_key:
            return settings.datadog_api_key.get_secret_value()
        return os.environ.get("DD_API_KEY")

    def _get_app_key(self) -> Optional[str]:
        if settings.datadog_app_key:
            return settings.datadog_app_key.get_secret_value()
        return os.environ.get("DD_APP_KEY")

    def _get_site(self) -> str:
        return settings.datadog_site or os.environ.get("DD_SITE", "datadoghq.com")

    def _create_configuration(self) -> Configuration:
        configuration = Configuration()
        configuration.api_key["apiKeyAuth"] = self.api_key
        configuration.api_key["appKeyAuth"] = self.app_key
        configuration.server_variables["site"] = self.site
        return configuration

    def get_api_client(self) -> ApiClient:
        """Create and return a configured Datadog API client."""
        return ApiClient(self._configuration)

    def check_connection(self) -> bool:
        """Validate API credentials by making a test query."""
        try:
            with self.get_api_client() as client:
                api = MetricsApi(client)
                # List metrics to verify credentials work
                api.list_active_metrics(from_=0)
            logger.info(f"Successfully connected to Datadog ({self.site})")
            return True
        except Exception as e:
            raise DatadogConnectionError(f"Failed to connect to Datadog: {e}") from e

    def get_metric_prefix(self) -> str:
        """Get the metric prefix to use, auto-detecting if necessary."""
        if self.metric_prefix:
            return self.metric_prefix

        if self._detected_prefix:
            return self._detected_prefix

        # Auto-detect: try container.* first, fall back to kubernetes.*
        self._detected_prefix = self._detect_metric_prefix()
        return self._detected_prefix

    def _detect_metric_prefix(self) -> str:
        """Auto-detect which metric prefix is available."""
        try:
            with self.get_api_client() as client:
                api = MetricsApi(client)
                # Try to find container metrics first
                metrics = api.list_active_metrics(from_=0)
                metric_names = [m for m in metrics.get("metrics", [])]

                if any("container.cpu" in m for m in metric_names):
                    logger.info("Auto-detected metric prefix: container")
                    return "container"
                elif any("kubernetes.cpu" in m for m in metric_names):
                    logger.info("Auto-detected metric prefix: kubernetes")
                    return "kubernetes"
                else:
                    logger.warning("Could not auto-detect metric prefix, defaulting to 'container'")
                    return "container"
        except Exception as e:
            logger.warning(f"Failed to auto-detect metric prefix: {e}, defaulting to 'container'")
            return "container"

    @staticmethod
    def name() -> str:
        return "Datadog"
