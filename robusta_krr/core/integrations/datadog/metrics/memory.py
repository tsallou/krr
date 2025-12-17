from __future__ import annotations

from typing import TYPE_CHECKING

from .base import DatadogMetric

if TYPE_CHECKING:
    from robusta_krr.core.models.objects import K8sObjectData


class DatadogMemoryLoader(DatadogMetric):
    """Load memory usage metrics from Datadog."""

    def get_query(self, object: K8sObjectData, duration: str, step: str) -> str:
        filter_tags = self._build_filter(object)
        if self.metric_prefix == "kubernetes":
            metric = "kubernetes.memory.usage"
        else:
            metric = "container.memory.usage"

        return f"avg:{metric}{filter_tags} by {{pod_name}}.rollup(avg, {step})"


class DatadogMaxMemoryLoader(DatadogMetric):
    """Load max memory usage metrics from Datadog."""

    def get_query(self, object: K8sObjectData, duration: str, step: str) -> str:
        filter_tags = self._build_filter(object)
        if self.metric_prefix == "kubernetes":
            metric = "kubernetes.memory.usage"
        else:
            metric = "container.memory.usage"

        return f"max:{metric}{filter_tags} by {{pod_name}}.rollup(max, {step})"


class DatadogMemoryAmountLoader(DatadogMetric):
    """Load memory data point count from Datadog."""

    warning_on_no_data: bool = False

    def get_query(self, object: K8sObjectData, duration: str, step: str) -> str:
        filter_tags = self._build_filter(object)
        if self.metric_prefix == "kubernetes":
            metric = "kubernetes.memory.usage"
        else:
            metric = "container.memory.usage"

        return f"count:{metric}{filter_tags} by {{pod_name}}.rollup(count, {step})"
