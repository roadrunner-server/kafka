# Changelog

## [6.3.0](https://github.com/roadrunner-server/kafka/compare/v6.2.2...v6.3.0) (2026-12-24)


### Features

* **kafka:** add bounded retry_on_fail and partition-revocation lease guard ([f9853ec](https://github.com/roadrunner-server/kafka/commit/f9853ecb130b5f36a0372b25e7647d22f6c87a2c))
* **kafka:** add bounded retry_on_fail and partition-revocation lease guard ([f9853ec](https://github.com/roadrunner-server/kafka/commit/f9853ecb130b5f36a0372b25e7647d22f6c87a2c))
* **kafka:** add retry_on_fail consumer configuration and schema ([3d5c608](https://github.com/roadrunner-server/kafka/commit/3d5c6083c6d3eae837a62240a85c8e97e2f7f3ca))
* **kafka:** cancel item retries and commits on partition revocation ([7092f6f](https://github.com/roadrunner-server/kafka/commit/7092f6f7dae5dc7aaff98c26ddf11cba2ad5caee))
* **kafka:** expose nack requeue and drop Prometheus metrics ([be7e527](https://github.com/roadrunner-server/kafka/commit/be7e5275000f3c15c5ccc9bc9842d5d3d0f4a0c8))
* **kafka:** retry failed records on Nack up to configured limit ([8e86de0](https://github.com/roadrunner-server/kafka/commit/8e86de0e0d7257c6af71af21f37d59407e0c02b2))


### Bug Fixes

* **kafka:** close lease-binding, commit, settlement, and blocked-insert races ([84967de](https://github.com/roadrunner-server/kafka/commit/84967de0c16b518bf3f3562d51362a0db4bebe5b))
* **kafka:** preserve active FanOut partitions, guard settled Ack, and simplify commit path ([0042eb7](https://github.com/roadrunner-server/kafka/commit/0042eb7373bfcf8cc22e81a9d7a97926dacf7a92))

## 6.2.2 (2026-12-23)

### 🎯 Core

- 🔧 **Tests**: Replace the deprecated `github.com/docker/docker` module in `tests/durability_test.go` and `tests/go.mod` with `github.com/moby/moby/client` `v0.6.4` and `github.com/moby/moby/api` `v1.57.1`. See [PR #676](https://github.com/roadrunner-server/kafka/pull/676).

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
