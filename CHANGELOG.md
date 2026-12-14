# Changelog

All notable changes to the 2.x line of the RabbitMQ AMQP 1.0 Python client are documented in this file.
Release notes are taken from the [GitHub releases](https://github.com/rabbitmq/rabbitmq-amqp-python-client/releases).

> 🚨 Version 2.0 is **not compatible** with 1.x. Be careful before upgrading the library.
> See the [2.0 discussion](https://github.com/rabbitmq/rabbitmq-amqp-python-client/discussions/123)
> and the documentation in the [`v2_main` branch](https://github.com/rabbitmq/rabbitmq-amqp-python-client/tree/v2_main).

## [2.0.0-rc.2] - 2026-12-14

### Added
- `Context.defer` / `Context.defer_at` (`x-opt-deferral-token` with `x-opt-delivery-time`) to requeue a message under a deferral token, allowed only on RabbitMQ 4.4+ and quorum queues ([#169](https://github.com/rabbitmq/rabbitmq-amqp-python-client/pull/169), port of [rabbitmq-amqp-dotnet-client#197](https://github.com/rabbitmq/rabbitmq-amqp-dotnet-client/pull/197))
- `StreamSpecification.initial_offset` (`x-stream-initial-offset`), allowed only on RabbitMQ 4.4+ ([#135](https://github.com/rabbitmq/rabbitmq-amqp-python-client/issues/135), [#168](https://github.com/rabbitmq/rabbitmq-amqp-python-client/pull/168))

## [2.0.0-rc.1] - 2026-11-16

First release candidate of version 2.0.

### Added
- Consumer priority, allowed only on RabbitMQ 4.3+ ([#146](https://github.com/rabbitmq/rabbitmq-amqp-python-client/pull/146))
- `Message.delivery_after` and quorum delayed-message example ([#151](https://github.com/rabbitmq/rabbitmq-amqp-python-client/pull/151))

### Changed
- Reject NUL bytes in SASL PLAIN credentials ([#158](https://github.com/rabbitmq/rabbitmq-amqp-python-client/pull/158))

### New Contributors
- @Pierpaolo1223 contributed in [#158](https://github.com/rabbitmq/rabbitmq-amqp-python-client/pull/158)

## [2.0.0-beta.2] - 2026-10-19

### Added
- Fuzzy tests ([#145](https://github.com/rabbitmq/rabbitmq-amqp-python-client/pull/145))

### Fixed
- Session window violation caused by conflating delivery-id with transfer-id ([#142](https://github.com/rabbitmq/rabbitmq-amqp-python-client/pull/142))
- `test_undecodable_deliveries_do_not_stall_the_consumer` test failure ([#144](https://github.com/rabbitmq/rabbitmq-amqp-python-client/pull/144))

## [2.0.0-beta.1] - 2026-09-24

First beta of version 2.0.

### Added
- Dockerfile for `console_application.py` with externalized parameters ([#138](https://github.com/rabbitmq/rabbitmq-amqp-python-client/pull/138))

### Changed
- Hand credit back when a message handler raises ([#139](https://github.com/rabbitmq/rabbitmq-amqp-python-client/pull/139))
- Reject undecodable deliveries and hand their credit back ([#140](https://github.com/rabbitmq/rabbitmq-amqp-python-client/pull/140))

### Fixed
- `initial_credits` not bounding unsettled deliveries ([#136](https://github.com/rabbitmq/rabbitmq-amqp-python-client/issues/136), [#137](https://github.com/rabbitmq/rabbitmq-amqp-python-client/pull/137))

### New Contributors
- @pasmontesinos made their first contribution in [#139](https://github.com/rabbitmq/rabbitmq-amqp-python-client/pull/139)

## [2.0.0-alpha.3] - 2026-09-08

Alpha release of version 2.0. No functional changes listed in the release notes.

## [2.0.0-alpha.2] - 2026-08-31

Alpha release of version 2.0. No functional changes listed in the release notes.

[2.0.0-rc.2]: https://github.com/rabbitmq/rabbitmq-amqp-python-client/compare/v2.0.0-rc.1...v2.0.0-rc.2
[2.0.0-rc.1]: https://github.com/rabbitmq/rabbitmq-amqp-python-client/compare/v2.0.0-beta.2...v2.0.0-rc.1
[2.0.0-beta.2]: https://github.com/rabbitmq/rabbitmq-amqp-python-client/compare/v2.0.0-beta.1...v2.0.0-beta.2
[2.0.0-beta.1]: https://github.com/rabbitmq/rabbitmq-amqp-python-client/compare/v2.0.0-alpha.3...v2.0.0-beta.1
[2.0.0-alpha.3]: https://github.com/rabbitmq/rabbitmq-amqp-python-client/compare/v2.0.0-alpha.2...v2.0.0-alpha.3
[2.0.0-alpha.2]: https://github.com/rabbitmq/rabbitmq-amqp-python-client/releases/tag/v2.0.0-alpha.2
