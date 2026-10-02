"""Repeater API collectors vendored from openhop-dev/openhop-prometheus-plugin.

Source revision b8780fa9fac31e8a6d773f7858442bfdf59db7d5 (MIT, see LICENSE in
this directory). Local changes are listed in PROVENANCE.md.
"""

from .compat import CollectorConfig
from .model import CollectorResult, MetricSample
from .repeater import RepeaterCollector

__all__ = ["CollectorConfig", "CollectorResult", "MetricSample", "RepeaterCollector"]
