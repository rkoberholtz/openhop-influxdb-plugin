from __future__ import annotations

from ..lineprotocol import Point, now_ns
from ..vendor.prometheus_collectors import CollectorConfig, MetricSample, RepeaterCollector
from .base import PollingWorker, StreamContext


def sample_to_point(sample: MetricSample, time_ns: int) -> Point:
    """One measurement per metric family, labels as tags, a single ``value`` field."""
    return Point(
        measurement=sample.name,
        tags=dict(sample.labels),
        fields={"value": float(sample.value)},
        time_ns=time_ns,
    )


class MetricsStream(PollingWorker):
    """Polls /api/stats and the mesh analytics endpoints via the vendored collector."""

    stream_name = "metrics"

    def __init__(self, ctx: StreamContext):
        super().__init__(ctx)
        cfg = ctx.config
        self.interval_seconds = cfg.metrics_interval_seconds
        self.collector = RepeaterCollector(
            CollectorConfig(
                repeater_base_url=cfg.repeater_url,
                repeater_api_token=cfg.repeater_api_token,
                repeater_verify_tls=cfg.repeater_verify_tls,
                collection_timeout_seconds=min(
                    cfg.request_timeout_seconds, cfg.metrics_interval_seconds * 0.8
                ),
            )
        )

    def poll(self) -> int:
        ts = now_ns()
        result = self.collector.collect_safe()
        samples = result.metrics if result.ok else result.failure_metrics
        if not self.ctx.config.include_locations:
            samples = [s for s in samples if "latitude" not in s.name and "longitude" not in s.name]
        count = self.ctx.writer.submit(sample_to_point(s, ts) for s in samples)
        if not result.ok:
            raise RuntimeError(result.error or "metrics collection failed")
        return count
