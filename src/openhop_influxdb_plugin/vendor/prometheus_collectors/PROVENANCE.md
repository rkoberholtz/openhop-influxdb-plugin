# Provenance

Copied from https://github.com/openhop-dev/openhop-prometheus-plugin at
`b8780fa9fac31e8a6d773f7858442bfdf59db7d5` (MIT licence, see `LICENSE`):

| File | Upstream path |
| --- | --- |
| `repeater.py` | `src/openhop_prometheus_plugin/collectors/repeater.py` |
| `base.py` | `src/openhop_prometheus_plugin/collectors/base.py` |
| `model.py` | `src/openhop_prometheus_plugin/model.py` |

Local changes, kept minimal so upstream fixes can be re-applied:

- Imports point at this package; `PluginConfig` is replaced by `compat.CollectorConfig`.
- `RepeaterCollector._repeater_base_url()` returns `config.repeater_base_url`.
- The `User-Agent` header is `openhop-influxdb`.
- Requests to the Repeater do not follow redirects (`allow_redirects=False`, and a
  3xx counts as a failure): `requests` keeps a custom `X-API-Key` header on a
  redirect to another host. Upstream has the same issue; to be reported there.
