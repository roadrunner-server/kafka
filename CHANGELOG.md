# Changelog

## [6.2.2](https://github.com/roadrunner-server/kafka/compare/v6.2.1...v6.2.2) (2026-12-23)


### Bug Fixes

* **tests:** migrate durability tests to moby/moby/client ([d68a70b](https://github.com/roadrunner-server/kafka/commit/d68a70bf769a84061df5788df28a47b3ca890e06))
* **tests:** migrate durability tests to moby/moby/client ([d68a70b](https://github.com/roadrunner-server/kafka/commit/d68a70bf769a84061df5788df28a47b3ca890e06))
* **tests:** migrate durability tests to moby/moby/client ([707b393](https://github.com/roadrunner-server/kafka/commit/707b3938191e8d869e41e6cfde96e8b7e29a38f1))

## 6.2.1 (2026-12-23)

### 🎯 Core

- 📦 **Dependencies**: Update `github.com/twmb/franz-go` to `v1.22.5`, `github.com/pierrec/lz4/v4` to `v4.2.0`, `github.com/klauspost/compress` to `v1.21.0`, `github.com/aws/aws-sdk-go-v2` to `v1.51.2`, `github.com/aws/aws-sdk-go-v2/config` to `v1.34.3`, `github.com/aws/smithy-go` to `v1.32.0`, and test dependencies.

## 6.2.0 (2026-12-11)

### 🎯 Core

- ✨ **Consumer-group options, poll metrics, and health check**: Add `group_options.session_timeout`, `rebalance_timeout`, `heartbeat_interval`, `balancers`, and `consumer_options.max_poll_interval`, export consumer poll and partition Prometheus metrics, commit marked offsets on partition revoke, and add an opt-in consumer poll health check. See [PR #663](https://github.com/roadrunner-server/kafka/pull/663) and [roadrunner#2476](https://github.com/roadrunner-server/roadrunner/issues/2476).
- 🐛 **OpenTelemetry trace headers**: Propagate Kafka job trace headers case-insensitively, guard injection with `IsRecording()`, and replace the SDK tracer fallback with `noop.NewTracerProvider()`. See [PR #670](https://github.com/roadrunner-server/kafka/pull/670) and [roadrunner#2491](https://github.com/roadrunner-server/roadrunner/issues/2491).
- 📦 **Dependencies**: Add `github.com/prometheus/client_golang` `v1.25.0` and `github.com/prometheus/client_model` `v0.6.3`, update `github.com/twmb/franz-go` to `v1.22.4`, `github.com/aws/aws-sdk-go-v2/config` to `v1.33.28`, OpenTelemetry packages to `v1.48.0`, test dependencies, and the Go toolchain in `go.mod`, `tests/go.mod`, and `go.work` to `go1.27.5`.

## [6.1.2](https://github.com/roadrunner-server/kafka/compare/v6.1.1...v6.1.2) (2026-12-01)


### Bug Fixes

* **kafka:** replace invalid UTF-8 bytes in job context JSON ([#661](https://github.com/roadrunner-server/kafka/issues/661)) ([8168f35](https://github.com/roadrunner-server/kafka/commit/8168f35e12083afd48b2d722e7b8c0d8a7426087))

## 6.1.1 (2026-12-01)

### 🎯 Core

- ✨ **JSON v2**: Migrate JSON encoding and decoding to `encoding/json/v2`. See [PR #643](https://github.com/roadrunner-server/kafka/pull/643).
- 📦 **Dependencies**: Update `github.com/aws/aws-sdk-go-v2/config` to `v1.33.24`, `github.com/roadrunner-server/endure/v2` to `v2.7.2`, `github.com/twmb/franz-go` to `v1.22.3`, `github.com/twmb/franz-go/pkg/kadm` to `v1.20.0` ([PR #646](https://github.com/roadrunner-server/kafka/pull/646)), `google.golang.org/genproto` to `v0.0.0-20261130183617-828f6ef09496`, test dependencies (`goridge/v4` to `v4.0.1`, `jobs/v6` to `v6.1.2`, `pool/v2` to `v2.0.1`, `rpc/v6` to `v6.0.1`, `config/v6` to `v6.0.1`, `logger/v6` to `v6.0.1`), and the Go toolchain in `go.mod`, `tests/go.mod`, and `go.work` to `go1.27.4`.

## [6.1.0](https://github.com/roadrunner-server/kafka/compare/v6.0.0...v6.1.0) (2026-10-14)


### Features

* **kafka:** add consumer_options.pipelining_strategy ([6455267](https://github.com/roadrunner-server/kafka/commit/64552676afe6f327abdaf9a4788025ee536de3b2))
* **kafka:** add pipelining_strategy: Serial for partition ordering ([4a656b0](https://github.com/roadrunner-server/kafka/commit/4a656b09b1c7fd088d3a7d76431ee99def482d56))
* **kafka:** keep one record per partition in flight with pipelining_strategy: Serial ([f13a57d](https://github.com/roadrunner-server/kafka/commit/f13a57d60778fe82f15f12fb688244565d49f4f8))
* **kafka:** open the serial gate on a settling worker reply ([f6accaa](https://github.com/roadrunner-server/kafka/commit/f6accaa7e5b511c19967d19f0bdec476ba3498f7))


### Bug Fixes

* **kafka:** start one listener per pipeline across pause and resume ([07936f9](https://github.com/roadrunner-server/kafka/commit/07936f95c5833818a2c8498c65b27c8f793bd89e))
