# DFFmpeg Common

Shared library used by the other DFFmpeg packages (`dffmpeg-coordinator`, `dffmpeg-worker`, and `dffmpeg-client`). It is
pulled in automatically as a dependency and is not normally installed on its own.

## Contents

*   **Request signing** (`dffmpeg.common.auth`): HMAC request signing and verification.
*   **Encryption** (`dffmpeg.common.crypto`): Pluggable encryption backends (Fernet by default).
*   **Models and configuration** (`dffmpeg.common.models`, `config_utils`): Shared Pydantic models and config loading.
*   **Transports** (`dffmpeg.common.transports`): Client-side transport implementations (HTTP polling, MQTT, RabbitMQ).
*   **Utilities**: HTTP client, path mapping, formatting, and CLI helpers.

## Documentation

See the [main repository](https://github.com/brwyatt/dffmpeg) for the full documentation, including the
[Architecture](https://github.com/brwyatt/dffmpeg/blob/main/docs/architecture.md) and
[Transports](https://github.com/brwyatt/dffmpeg/blob/main/docs/transports.md) guides.
