from __future__ import annotations

from typing import TYPE_CHECKING

from .base import DatadogMetric

if TYPE_CHECKING:
    from robusta_krr.core.models.objects import K8sObjectData


class DatadogCPULoader(DatadogMetric):
    """Load CPU usage metrics from Datadog."""

    def get_query(self, object: K8sObjectData, duration: str, step: str) -> str:
        filter_tags = self._build_filter(object)
        # Using container.cpu.usage for container metrics or kubernetes.cpu.usage.total
        if self.metric_prefix == "kubernetes":
            metric = "kubernetes.cpu.usage.total"
        else:
            metric = "container.cpu.usage"

        return f"avg:{metric}{filter_tags} by {{pod_name}}.rollup(avg, {step})"


def DatadogPercentileCPULoader(percentile: float):
    """Factory for creating percentile CPU loaders."""

    if not 0 <= percentile <= 100:
        raise ValueError("percentile must be between 0 and 100")

    class _DatadogPercentileCPULoader(DatadogMetric):
        """Load percentile CPU usage metrics from Datadog."""

        def get_query(self, object: K8sObjectData, duration: str, step: str) -> str:
            filter_tags = self._build_filter(object)
            if self.metric_prefix == "kubernetes":
                metric = "kubernetes.cpu.usage.total"
            else:
                metric = "container.cpu.usage"

            # Datadog uses p50, p75, p90, p95, p99 for percentiles
            pct = int(percentile)
            return f"p{pct}:{metric}{filter_tags} by {{pod_name}}.rollup(avg, {step})"

    return _DatadogPercentileCPULoader


class DatadogCPUAmountLoader(DatadogMetric):
    """Load CPU data point count from Datadog."""

    warning_on_no_data: bool = False

    def get_query(self, object: K8sObjectData, duration: str, step: str) -> str:
        filter_tags = self._build_filter(object)
        if self.metric_prefix == "kubernetes":
            metric = "kubernetes.cpu.usage.total"
        else:
            metric = "container.cpu.usage"

        return f"count:{metric}{filter_tags} by {{pod_name}}.rollup(count, {step})"
