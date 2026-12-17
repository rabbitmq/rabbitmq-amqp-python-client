<h1 align="center">🐇 RabbitMQ AMQP 1.0 Python Client 2.x</h1>

<p align="center">
  A fully native, pure-Python client for <b>RabbitMQ 4.x</b> built on the <b>AMQP 1.0</b> protocol.
</p>

<p align="center">
  <a href="https://pypi.org/project/rabbitmq-amqp-python-client/"><img src="https://img.shields.io/pypi/v/rabbitmq-amqp-python-client?include_prereleases" alt="PyPI"></a>
  <img src="https://img.shields.io/badge/RabbitMQ-4.x-FF6600?logo=rabbitmq&logoColor=white" alt="RabbitMQ 4.x">
</p>

The client is tested and validated against RabbitMQ 4.3.0.

---

## ⚠️ Why version 2.x instead of 1.x?

Version 2.x is **a rewrite from scratch**, not an incremental upgrade of 1.x.

- **No more `qpid-proton`.** Version 1.x wrapped the `qpid-proton` C library. That
  native dependency made installation harder (compilers, platform wheels,
  container images) and tied the client to the release cycle of a library we do
  not control. Version 2.x implements the AMQP 1.0 protocol natively in Python
  (type codec, frames, performatives, messages, SASL), so it installs with a plain
  `pip install` and nothing else. Full rationale in the
  [discussion](https://github.com/rabbitmq/rabbitmq-amqp-python-client/discussions/123).
- **Same behavior across ecosystems.** The new design is inspired by the Java,
  .NET and Go AMQP 1.0 clients, aiming at the same behavior and user experience in
  every language.

> [!WARNING]
> Version 2.x is **not compatible** with 1.x. The public API has changed, so read
> the documentation and the [examples](docs/examples/README.md) before upgrading.

## ✨ Features

- 📤 **Publish** — publishers with broker outcome handling
- 📥 **Consume** — explicit and presettled consumers
- 🌊 **Streams** — initial offsets and filtering
- 🔁 **RPC** — direct reply-to
- 🛠️ **Topology management** — declare and manage queues and exchanges
- 🔌 **Resilience** — automatic reconnection
- 🔐 **Secure** — TLS and certificate-based authentication
- 🧵 **Thread-friendly** — one `Connection` can be shared by all threads

## 🚀 Quick Start

```bash
pip install rabbitmq-amqp-python-client==2.0.0rc1
```

Then run the first example against a local broker:

```sh
PYTHONPATH=. .venv/bin/python docs/examples/basic_connection.py
```

## 📚 Examples

[`docs/examples/README.md`](docs/examples/README.md) catalogues thirteen runnable
scripts, in reading order — from `basic_connection.py` through publishing and
consuming to auto-reconnection, presettled consumers, direct reply-to,
rejection reasons, single-active-consumer notifications, stream filtering and
TLS/certificate-based authentication.

### 🧵 Threading

A single `Connection` can be shared by all threads in a process: it guards its
state and socket writes with internal locks. Create one `Publisher` and one
`Consumer` per thread rather than sharing them. They are safe to share, but
they serialise calls, so sharing gains no throughput. Consumer handlers run on
the client's own delivery threads, so protect any state they share with your
code. See [`docs/examples/multithreaded_example.py`](docs/examples/multithreaded_example.py).

## 🔨 Build from Source

```sh
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

## 🧪 Development

```sh
make install          # create .venv and install the package with its dev extras
make format           # ruff format, then ruff check --fix
make lint             # ruff check and ruff format --check
make typecheck        # mypy rabbitmq_amqp_python_client, in strict mode
make test-unit        # the unit suite; no broker needed
make test-integration # the integration suite; needs a broker on localhost:5672
make test             # both suites
```

The example scripts are type-checked too:

```sh
MYPYPATH=. .venv/bin/python -m mypy docs/examples/*.py
```

## 📦 Project Layout

| Path | Purpose |
|------|---------|
| `rabbitmq_amqp_python_client/wire/` | Protocol layer (type codec, frames, performatives, messages, SASL); knows nothing above itself |
| `connection.py`, `session.py`, `link.py`, `management.py`, `publisher.py`, `consumer.py`, `reconnection.py` | Public API built on top of the wire layer |
| `tests/unit` | Covers each module against an in-process fake broker; no network needed |
| `tests/integration` | Runs the same surface against a real broker; marked `integration` |
| `docs/examples/` | The runnable scripts the specifications ask for |
