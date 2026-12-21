# relay

A multi-channel OTP (one-time password) delivery and verification platform written in Go.

> Personal demonstration project. Message providers are fakes that log instead of sending; everything runs locally against emulators.

## The problem

Sending a login code looks trivial until it has to be reliable:

- the API must answer immediately even when a provider is slow, so delivery has to be asynchronous;
- a queue delivers messages *at least once*, yet a user must never receive two codes for one request;
- codes are low-entropy secrets (10^6 values): they must not be readable from the database, must expire, must be single use, and guessing must be capped;
- several API and worker instances run at once, so every rule has to hold under concurrency.

relay solves this with a small hexagonal core, conditional writes in DynamoDB and an SQS-backed worker.

## Architecture

```mermaid
flowchart LR
    client([Client])

    subgraph inbound[Inbound adapters]
        rest[REST gateway]
        grpc[gRPC server]
        consumer[Queue consumer]
    end

    subgraph core[Core - no external dependency]
        send[SendOTP]
        verify[VerifyOTP]
        deliver[DeliverOTP]
        domain[[Domain: OTP, Channel, DeliveryAttempt]]
    end

    subgraph outbound[Outbound adapters]
        store[(DynamoDB<br/>OTPStore)]
        queue[[SQS<br/>MessageQueue]]
        sender[Fake senders<br/>ChannelSender]
    end

    client -->|HTTP/JSON| rest --> grpc
    client -->|gRPC| grpc
    grpc --> send & verify
    send --> store
    send --> queue
    verify --> store
    queue -.->|at least once| consumer --> deliver
    deliver --> store
    deliver --> sender
    send & verify & deliver --- domain
```

Two binaries share the same core:

| Binary | Role |
| --- | --- |
| `cmd/api` | gRPC server (`:9090`) and REST gateway (`:8080`). Runs `SendOTP` and `VerifyOTP`. |
| `cmd/worker` | Consumes the queue and runs `DeliverOTP`. |

```
api/proto/            gRPC contract and REST mapping (buf)
api/gen/              generated code (committed)
cmd/api, cmd/worker   composition roots
internal/domain/      entities and pure business rules, standard library only
internal/app/         use cases and the ports they depend on
internal/adapters/    one package per technology implementing a port
```

### Request flow

**Send.** `SendOTP` validates the phone number (E.164), draws a 6-digit code from `crypto/rand`, stores an HMAC of the code with a 10-minute TTL, publishes a delivery message and returns the `request_id`. It never waits for the delivery.

**Deliver.** The worker receives the message, *claims* the delivery with a conditional write, sends the code through the channel's sender, records the attempt, marks the OTP as sent, and only then deletes the message.

**Verify.** `VerifyOTP` loads the OTP, checks expiry, consumes one attempt with a conditional increment, compares the code in constant time, then flags the OTP as used with a second conditional write. The response is one of `ok`, `expired`, `invalid`, `too_many_attempts`.

## API

| RPC | REST | Request | Response |
| --- | --- | --- | --- |
| `relay.v1.OTPService/SendOTP` | `POST /v1/otp/send` | `phone`, `channel_preference`, `client_id` | `request_id` |
| `relay.v1.OTPService/VerifyOTP` | `POST /v1/otp/verify` | `request_id`, `code` | `result` |

```sh
curl -X POST localhost:8780/v1/otp/send \
  -d '{"phone":"+14155550100","channel_preference":"CHANNEL_SMS","client_id":"demo-client"}'
# {"requestId":"..."}
curl -X POST localhost:8780/v1/otp/verify -d '{"request_id":"...","code":"123456"}'
# {"result":"VERIFY_RESULT_OK"}
```

Verification outcomes are business results carried in the response body with a successful status. Malformed input returns `INVALID_ARGUMENT` / HTTP 400.

## DynamoDB data model

The table was designed from the access patterns, not from the entities.

### 1. Access patterns

| # | Access pattern | Used by | Operation |
| --- | --- | --- | --- |
| 1 | Create an OTP, failing if the id exists | `SendOTP` | `PutItem` + `attribute_not_exists(pk)` |
| 2 | Read an OTP by request id | `VerifyOTP`, `DeliverOTP` | `GetItem` (strongly consistent) |
| 3 | Consume one verification attempt, at most 5 | `VerifyOTP` | `UpdateItem` + `attempts < :max` |
| 4 | Mark an OTP as used, once | `VerifyOTP` | `UpdateItem` + `used = false` |
| 5 | Claim a delivery for one worker | `DeliverOTP` | `UpdateItem` + `status = queued OR lease expired` |
| 6 | Record the delivery outcome | `DeliverOTP` | `UpdateItem` |
| 7 | Append a delivery attempt to the history | `DeliverOTP` | `PutItem` |
| 8 | List the delivery attempts of a request, in order | support / debugging | `Query` on `pk` + `begins_with(sk, "ATTEMPT#")` |
| 9 | Forget everything after expiry | privacy, cost | TTL |

Every pattern is addressed by request id: there is no need for a scan or a secondary index.

### 2. Key design

Single table, composite primary key:

| Item | `pk` (partition) | `sk` (sort) | Main attributes |
| --- | --- | --- | --- |
| OTP | `OTP#<request_id>` | `META` | `client_id`, `phone`, `channel`, `code_hash`, `attempts`, `used`, `created_at`, `delivery_status`, `lease_until`, `delivered_via`, `delivered_at`, `ttl` |
| Delivery attempt | `OTP#<request_id>` | `ATTEMPT#<unix_nanos>` | `channel`, `provider`, `success`, `error`, `ttl` |

- **Partition key.** Request ids are random UUIDs, so load spreads evenly and no partition gets hot.
- **Sort key.** It groups an OTP with its delivery history in one item collection. Pattern 8 is a single `Query`, and the timestamp in the sort key returns attempts in chronological order for free.
- **TTL.** `ttl` holds the expiry as epoch seconds; DynamoDB deletes expired items on its own. Deletion is asynchronous (it can lag well behind the expiry), so the use cases never rely on it and check the expiry themselves. Attempts share the TTL of their OTP.
- **Conditional writes instead of locks.** Patterns 3, 4 and 5 are read-modify-write races if done naively. Each one is a single `UpdateItem` with a `ConditionExpression`, so correctness holds with any number of API and worker instances.
- **Prefixed keys** (`OTP#`) leave room for other entity types in the same table, such as the rate-limiter buckets planned in the roadmap.

## Design choices

**Hexagonal architecture.** The domain has no dependency outside the standard library. Use cases depend on five ports (`OTPStore`, `MessageQueue`, `ChannelSender`, `Clock`, `CodeGenerator`, plus a small `IDGenerator`). Swapping SQS for another broker, or the worker binary for a serverless function, means writing an adapter; the core does not change. Unit tests run the real use cases against in-memory fakes of the ports, with no mocking framework.

**Only a keyed hash of the code is stored.** A plain SHA-256 of a 6-digit code can be reversed in a million tries, so the stored value is `HMAC-SHA256(key, request_id || code)` with a server-side secret. A leaked table is useless without the key, and binding the hash to the request id prevents replaying a hash on another request. Comparison uses `hmac.Equal` (constant time).

**The attempt is counted before the comparison.** `VerifyOTP` first consumes an attempt with a conditional increment, then compares. Fifty concurrent guesses therefore get exactly five comparisons; the opposite order would let a burst of parallel requests bypass the limit.

**Idempotent delivery over an at-least-once queue.** The worker claims a delivery by moving `delivery_status` from `queued` to `sending` under a condition, with a 30-second lease. A duplicate message finds the OTP either `sent` (acknowledged, nothing sent) or claimed (left in the queue). If a worker dies mid-delivery, the lease expires and another worker takes over. The request id is passed to the provider as an idempotency key to cover the remaining window, where a code was sent but the worker died before recording it.

**The message is deleted only after success.** A failed or crashed delivery reappears after the SQS visibility timeout. On shutdown the consumer stops receiving but finishes the messages it already holds.

**The code travels in the queue message.** The worker must know the code to send it, and the database only has a hash, so the message is the one place where the code exists in clear, for a few seconds. On real AWS the queue must use server-side encryption and a restrictive access policy. The code is never written to application logs (the fake senders log it on purpose: that *is* their delivery).

**No error detail leaks.** Unknown, used and wrong codes all return `invalid`. Internal errors are logged with their cause and returned as an opaque `INTERNAL`. Phone numbers are masked in application logs.

**REST without proto annotations.** The HTTP mapping lives in a gateway configuration file next to the proto, so the contract has no third-party proto dependency.

**Emulators: DynamoDB Local and ElasticMQ.** The all-in-one emulator commonly used for this now requires an account and an auth token even for local use, and its free plan is limited to non-commercial use. relay uses the DynamoDB Local image published by AWS and ElasticMQ (Apache-2.0), neither of which needs an account or a token to run. The code only uses the official `aws-sdk-go-v2` and the standard `AWS_ENDPOINT_URL_*` variables: unset them and the same binaries talk to real AWS. Note that DynamoDB Local is distributed under its own AWS licence agreement, not an open-source licence.

## Running it

Requirements: Go 1.26, Docker with Compose, `make`, `curl`, `jq`, `openssl`.

```sh
make tools              # install the pinned tools into ./bin (once)
make up                 # build and start api, worker, DynamoDB Local, ElasticMQ
make demo               # send an OTP over REST, read the code from the logs, verify it
make test               # unit tests
make test-integration   # integration tests against the emulators
make lint               # go vet, golangci-lint, govulncheck
make down               # stop and wipe
```

`make run-api` and `make run-worker` run the binaries on the host against the emulators. `make help` lists every target.

`make up` generates `var/dev.env` with a random `OTP_HASH_KEY` (ignored by git). The AWS credentials in `docker-compose.yml` are placeholders the SDK requires; the emulators accept any value. See `.env.example` for all variables.

Local ports (bound to 127.0.0.1, overridable): REST `8780`, gRPC `8790`, worker health `8781`, DynamoDB `8700`, SQS `8724`.

### Demo output

```
1. SendOTP    POST http://localhost:8780/v1/otp/send
   response:  {"requestId":"0e006393-b22c-4823-b404-ab4db518fcda"}
2. Waiting for the worker to deliver (reading the fake sender logs)
   code read from logs: 327938
3. VerifyOTP with a wrong code (327939)
   response:  {"result":"VERIFY_RESULT_INVALID"}
4. VerifyOTP with the right code
   response:  {"result":"VERIFY_RESULT_OK"}
5. VerifyOTP again with the same code (single use)
   response:  {"result":"VERIFY_RESULT_INVALID"}
DEMO OK
```

## Tests

- **Unit** (`make test`): domain rules and the three use cases against in-memory fakes, including concurrency cases (fifty parallel guesses, duplicated deliveries) under the race detector.
- **Integration** (`make test-integration`, build tag `integration`): the DynamoDB and SQS adapters against the emulators (conditional writes under concurrency, lease takeover, TTL deletion, redelivery after a failed handler, poison messages) and a full send / deliver twice / verify flow.

## Pinned versions

Every dependency, tool and image is pinned to an exact version.

| Component | Version | Licence |
| --- | --- | --- |
| Go toolchain | 1.26.11 | BSD-3-Clause |
| `github.com/aws/aws-sdk-go-v2` (+ `config`, `service/dynamodb`, `service/sqs`) | 1.49.0 (1.33.27, 1.74.4, 1.53.3) | Apache-2.0 |
| `google.golang.org/grpc` | 1.85.0 | Apache-2.0 |
| `google.golang.org/protobuf` (+ `protoc-gen-go`) | 1.36.12 | BSD-3-Clause |
| `github.com/grpc-ecosystem/grpc-gateway/v2` (+ `protoc-gen-grpc-gateway`) | 2.34.0 | BSD-3-Clause |
| `protoc-gen-go-grpc` | 1.6.2 | Apache-2.0 |
| `buf` | 1.76.0 | Apache-2.0 |
| `golangci-lint` | 2.15.0 | GPL-3.0 (tool only) |
| `govulncheck` | 1.10.0 | BSD-3-Clause |
| `amazon/dynamodb-local` | 3.3.2 | AWS DynamoDB Local licence agreement |
| `softwaremill/elasticmq-native` | 1.7.1 | Apache-2.0 |
| `golang` (build image) | 1.26.11-alpine3.24 | BSD-3-Clause |
| `alpine` (runtime image) | 3.24.4 | MIT and others |

## Roadmap

- **Resilience.** Configurable faulty providers, retries with exponential backoff and jitter, a circuit breaker per provider with fallback across channels (SMS, WhatsApp, email), a token-bucket rate limiter per client and per phone number backed by DynamoDB conditional writes, graceful shutdown, Prometheus metrics, Grafana dashboards and alerts, and a measured chaos scenario.
- **Multi-cloud and infrastructure.** A Google Cloud Pub/Sub adapter for the `MessageQueue` port selected by configuration, the worker as an SQS-triggered Lambda function reusing the same use case, Terraform modules with a locked remote state, and CI pipelines.
- **Security and fraud detection.** OIDC authentication of API clients (JWT validation against a JWKS endpoint), and a fraud-scoring port in front of `SendOTP` with a heuristic adapter and an optional LLM adapter.
