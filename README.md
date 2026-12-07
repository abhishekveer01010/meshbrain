# MeshBrain

A coordinator-led fabric that runs multi-stage AI workflows (for example OCR, then LLM summary) across mismatched devices: a Windows PC and Android phones running Termux.

- Typed capability discovery and live resource telemetry
- JSON DAG workflows with parallel stages
- Capability-aware scheduler with explainable placement
- Durable execution: attempts, leases, fencing and resume (at-least-once semantics)
- Bounded admission control and a local operator dashboard

> **Status:** v0.1 (final-year major project, prototype). The channel is unencrypted HTTP with a shared token, so use it on a trusted LAN only. A packaged install, a no-hardware simulator demo and a security layer are in progress.

## Run the tests

```bash
pip install flask requests zeroconf psutil pillow numpy
python -m unittest discover -s tests -t .
```

## Roadmap

See `docs/` as it grows. Short version: installable package, simulator + hosted demo, fault-injection campaign, benchmarks, pairing and TLS.

## Licence

MIT. See `LICENSE`.
