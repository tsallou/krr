from __future__ import annotations

import datetime
import logging
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING, Optional, Dict, Any

from robusta_krr.core.models.config import settings
from robusta_krr.core.models.objects import K8sObjectData, PodData

from .metrics_service import DatadogMetricsService, DatadogNotConfigured, DatadogConnectionError
from .metrics.cpu import DatadogCPULoader, DatadogPercentileCPULoader, DatadogCPUAmountLoader
from .metrics.memory import DatadogMemoryLoader, DatadogMaxMemoryLoader, DatadogMemoryAmountLoader

if TYPE_CHECKING:
    from robusta_krr.core.abstract.strategies import BaseStrategy, MetricsPodData

logger = logging.getLogger("krr")


# Mapping from Prometheus metric class names to Datadog equivalents
PROMETHEUS_TO_DATADOG_METRICS = {
    "CPULoader": DatadogCPULoader,
    "PercentileCPULoader": DatadogPercentileCPULoader,
    "CPUAmountLoader": DatadogCPUAmountLoader,
    "MemoryLoader": DatadogMemoryLoader,
    "MaxMemoryLoader": DatadogMaxMemoryLoader,
    "MemoryAmountLoader": DatadogMemoryAmountLoader,
}


class DatadogMetricsLoader:
    """
    Main entry point for loading metrics from Datadog.

    Parallel to PrometheusMetricsLoader, this class handles initialization,
    connection management, and metric gathering using Datadog as the source.
    """

    def __init__(self, *, cluster: Optional[str] = None) -> None:
        """
        Initialize the Datadog metrics loader.

        Args:
            cluster: The cluster name (used for filtering, not discovery)
        """
        self.executor = ThreadPoolExecutor(settings.max_workers)
        self.cluster = cluster

        logger.info(f"Initializing Datadog metrics loader for cluster: {cluster or 'default'}")

        try:
            self.service = DatadogMetricsService()
            self.service.check_connection()
        except (DatadogNotConfigured, DatadogConnectionError) as e:
            logger.error(f"Failed to initialize Datadog: {e}")
            raise

        self.metric_prefix = self.service.get_metric_prefix()
        logger.info(f"Datadog connected successfully, using metric prefix: {self.metric_prefix}")

    def _get_datadog_metric_class(self, prometheus_metric_class: type) -> Optional[type]:
        """Map a Prometheus metric class to its Datadog equivalent."""
        class_name = prometheus_metric_class.__name__

        # Handle factory-created classes (e.g., PercentileCPULoader)
        if "PercentileCPULoader" in class_name:
            return DatadogPercentileCPULoader

        if class_name in PROMETHEUS_TO_DATADOG_METRICS:
            return PROMETHEUS_TO_DATADOG_METRICS[class_name]

        logger.warning(f"No Datadog equivalent for {class_name}, skipping")
        return None

    async def load_pods(self, object: K8sObjectData, period: datetime.timedelta) -> list[PodData]:
        """
        Load pods for the object.

        Note: With Datadog, we rely on kubectl for pod discovery (per maintainer guidance).
        This method returns an empty list to signal that the runner should use kubectl.
        """
        return []

    async def get_cluster_summary(self) -> Dict[str, Any]:
        """Get cluster summary (not supported with Datadog)."""
        logger.debug("Cluster summary not supported with Datadog")
        return {}

    async def gather_data(
        self,
        object: K8sObjectData,
        strategy: BaseStrategy,
        period: datetime.timedelta,
        *,
        step: datetime.timedelta = datetime.timedelta(minutes=30),
    ) -> MetricsPodData:
        """
        Gather metric data from Datadog for the given object.

        Args:
            object: The K8s object to gather metrics for
            strategy: The recommendation strategy (defines which metrics to load)
            period: Time period to gather metrics for
            step: Time step between data points

        Returns:
            Dictionary mapping metric names to pod time data
        """
        result = {}

        with self.service.get_api_client() as api_client:
            for prometheus_metric_class in strategy.metrics:
                datadog_metric_class = self._get_datadog_metric_class(prometheus_metric_class)

                if datadog_metric_class is None:
                    continue

                # Handle factory functions (like PercentileCPULoader)
                # The datadog_metric_class from mapping is the factory function
                # We need to extract the percentile from the prometheus_metric_class instance
                if callable(datadog_metric_class) and not isinstance(datadog_metric_class, type):
                    # It's a factory (like DatadogPercentileCPULoader function)
                    # Try to extract percentile from Prometheus class method closure
                    percentile = 95  # Default
                    try:
                        # Create a temporary instance to access get_query method
                        temp_instance = prometheus_metric_class(None, None, None)
                        if hasattr(temp_instance, 'get_query'):
                            method = temp_instance.get_query
                            if hasattr(method, '__closure__') and method.__closure__:
                                # First closure cell should be the percentile
                                percentile = method.__closure__[0].cell_contents
                    except Exception:
                        # If extraction fails, use default
                        pass

                    datadog_metric_class = datadog_metric_class(percentile)

                try:
                    loader = datadog_metric_class(
                        api_client=api_client,
                        cluster=self.service.cluster,
                        metric_prefix=self.metric_prefix,
                        executor=self.executor,
                    )

                    data = await loader.load_data(object, period, step)

                    # Use Prometheus class name as key for compatibility
                    result[prometheus_metric_class.__name__] = data

                    if not data:
                        if loader.warning_on_no_data:
                            logger.warning(
                                f"Datadog returned no {loader.__class__.__name__} metrics for {object}"
                            )
                        if "CPU" in prometheus_metric_class.__name__:
                            object.add_warning("NoDatadogCPUMetrics")
                        elif "Memory" in prometheus_metric_class.__name__:
                            object.add_warning("NoDatadogMemoryMetrics")

                except Exception as e:
                    logger.exception(f"Failed to gather {prometheus_metric_class.__name__} data: {e}")
                    result[prometheus_metric_class.__name__] = {}

        return result
