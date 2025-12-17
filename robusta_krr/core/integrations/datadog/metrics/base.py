from __future__ import annotations

import abc
import asyncio
import datetime
import logging
from concurrent.futures import ThreadPoolExecutor
from functools import reduce
from typing import Any, Optional, TYPE_CHECKING

import numpy as np
from datadog_api_client import ApiClient
from datadog_api_client.v2.api.metrics_api import MetricsApi
from datadog_api_client.v2.model.timeseries_formula_query_request import TimeseriesFormulaQueryRequest
from datadog_api_client.v2.model.timeseries_formula_request import TimeseriesFormulaRequest
from datadog_api_client.v2.model.timeseries_formula_request_attributes import TimeseriesFormulaRequestAttributes
from datadog_api_client.v2.model.timeseries_formula_request_queries import TimeseriesFormulaRequestQueries
from datadog_api_client.v2.model.timeseries_formula_request_type import TimeseriesFormulaRequestType
from datadog_api_client.v2.model.metrics_timeseries_query import MetricsTimeseriesQuery
from datadog_api_client.v2.model.metrics_data_source import MetricsDataSource
from tenacity import retry, stop_after_attempt, wait_random

from robusta_krr.core.abstract.metrics import BaseMetric
from robusta_krr.core.abstract.strategies import PodsTimeData

if TYPE_CHECKING:
    from robusta_krr.core.models.objects import K8sObjectData

logger = logging.getLogger("krr")


class DatadogMetric(BaseMetric):
    """
    Base class for Datadog metric loaders.

    Subclasses should implement `get_query()` to return the Datadog query string.
    """

    pods_batch_size: Optional[int] = 50
    warning_on_no_data: bool = True

    def __init__(
        self,
        api_client: ApiClient,
        cluster: Optional[str] = None,
        metric_prefix: str = "container",
        executor: Optional[ThreadPoolExecutor] = None,
    ) -> None:
        self.api_client = api_client
        self.cluster = cluster
        self.metric_prefix = metric_prefix
        self.executor = executor

        if self.pods_batch_size is not None and self.pods_batch_size <= 0:
            raise ValueError("pods_batch_size must be positive")

    @abc.abstractmethod
    def get_query(self, object: K8sObjectData, duration: str, step: str) -> str:
        """
        Return the Datadog query string for this metric.

        Args:
            object: The K8s object to query metrics for
            duration: Duration string (e.g., "14d")
            step: Step/rollup string (e.g., "30m")

        Returns:
            Datadog query string
        """
        pass

    def _build_filter(self, object: K8sObjectData) -> str:
        """Build Datadog tag filter for the query."""
        pods_selector = " OR ".join(f"pod_name:{pod.name}" for pod in object.pods)

        filters = [
            f"kube_namespace:{object.namespace}",
            f"kube_container_name:{object.container}",
            f"({pods_selector})",
        ]

        if self.cluster:
            filters.insert(0, f"kube_cluster_name:{self.cluster}")

        return "{" + ", ".join(filters) + "}"

    def _step_to_seconds(self, step: datetime.timedelta) -> int:
        """Convert timedelta to seconds."""
        return int(step.total_seconds())

    @retry(wait=wait_random(min=2, max=10), stop=stop_after_attempt(5))
    def _query_datadog_sync(
        self,
        query: str,
        start_time: datetime.datetime,
        end_time: datetime.datetime
    ) -> list[dict[str, Any]]:
        """Execute a Datadog timeseries query synchronously."""
        from_ts = int(start_time.timestamp() * 1000)
        to_ts = int(end_time.timestamp() * 1000)

        body = TimeseriesFormulaQueryRequest(
            data=TimeseriesFormulaRequest(
                attributes=TimeseriesFormulaRequestAttributes(
                    _from=from_ts,
                    to=to_ts,
                    queries=TimeseriesFormulaRequestQueries([
                        MetricsTimeseriesQuery(
                            data_source=MetricsDataSource.METRICS,
                            query=query,
                            name="a",
                        ),
                    ]),
                ),
                type=TimeseriesFormulaRequestType.TIMESERIES_REQUEST,
            ),
        )

        api = MetricsApi(self.api_client)
        response = api.query_timeseries_data(body=body)

        # Parse response into list of series
        result = []
        if hasattr(response, "data") and response.data:
            data = response.data
            if hasattr(data, "attributes") and data.attributes:
                series_list = data.attributes.get("series", [])
                times = data.attributes.get("times", [])
                values_list = data.attributes.get("values", [[]])

                for i, series in enumerate(series_list):
                    group_tags = series.get("group_tags", [])
                    pod_name = None
                    for tag in group_tags:
                        if tag.startswith("pod_name:"):
                            pod_name = tag.split(":", 1)[1]
                            break

                    if pod_name and i < len(values_list):
                        series_values = values_list[i] if values_list else []
                        # Combine times and values into [[timestamp, value], ...]
                        combined = []
                        for j, t in enumerate(times):
                            if j < len(series_values) and series_values[j] is not None:
                                # Convert ms to seconds for timestamp
                                combined.append([t / 1000, series_values[j]])

                        if combined:
                            result.append({
                                "pod": pod_name,
                                "values": combined,
                            })

        return result

    async def query_datadog(
        self,
        query: str,
        start_time: datetime.datetime,
        end_time: datetime.datetime
    ) -> list[dict[str, Any]]:
        """Execute a Datadog query asynchronously."""
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(
            self.executor,
            lambda: self._query_datadog_sync(query, start_time, end_time)
        )

    async def load_data(
        self,
        object: K8sObjectData,
        period: datetime.timedelta,
        step: datetime.timedelta
    ) -> PodsTimeData:
        """Load metric data for the given K8s object."""
        step_str = f"{self._step_to_seconds(step)}s"

        # Calculate duration string
        if period.total_seconds() > 60 * 60 * 24:
            duration_str = f"{int(period.total_seconds()) // (60 * 60 * 24)}d"
        else:
            duration_str = f"{int(period.total_seconds()) // 60}m"

        query = self.get_query(object, duration_str, step_str)
        end_time = datetime.datetime.utcnow().replace(second=0, microsecond=0)
        start_time = end_time - period

        # Handle batching for large pod counts
        if self.pods_batch_size is not None and object.pods_count > self.pods_batch_size:
            results = await asyncio.gather(*[
                self.load_data(splitted_object, period, step)
                for splitted_object in object.split_into_batches(self.pods_batch_size)
            ])
            return self.combine_batches(results)

        result = await self.query_datadog(query, start_time, end_time)

        if not result:
            return {}

        return {
            pod_result["pod"]: np.array(pod_result["values"], dtype=np.float64)
            for pod_result in result
        }

    def combine_batches(self, results: list[PodsTimeData]) -> PodsTimeData:
        """Combine results from multiple batched queries."""
        return reduce(lambda x, y: x | y, results, {})
