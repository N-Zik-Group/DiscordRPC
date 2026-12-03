# Code and compatibility

- Preserve the public API consumed by N-Zik and the release keep rules in `consumer-rules.pro`. For gateway or reconnect changes, use the existing targeted tests and include a reproducible example when needed. Keep credentials and session secrets out of logs and fixtures.
