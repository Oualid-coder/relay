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
| 10 | Take a token from a client's or a phone number's bucket | `SendOTP` (rate limiter) | `GetItem` then `PutItem` + "unchanged since read" condition |

Every pattern is addressed by request id: there is no need for a scan or a secondary index.

### 2. Key design

Single table, composite primary key:

| Item | `pk` (partition) | `sk` (sort) | Main attributes |
| --- | --- | --- | --- |
| OTP | `OTP#<request_id>` | `META` | `client_id`, `phone`, `channel`, `code_hash`, `attempts`, `used`, `created_at`, `delivery_status`, `lease_until`, `delivered_via`, `delivered_at`, `ttl` |
| Delivery attempt | `OTP#<request_id>` | `ATTEMPT#<unix_nanos>` | `channel`, `provider`, `success`, `error`, `ttl` |
| Rate-limit bucket | `RL#<scope>#<id>` | `BUCKET` | `tokens`, `updated_at`, `ttl` |

- **Partition key.** Request ids are random UUIDs, so load spreads evenly and no partition gets hot.
- **Sort key.** It groups an OTP with its delivery history in one item collection. Pattern 8 is a single `Query`, and the timestamp in the sort key returns attempts in chronological order for free.
- **TTL.** `ttl` holds the expiry as epoch seconds; DynamoDB deletes expired items on its own. Deletion is asynchronous (it can lag well behind the expiry), so the use cases never rely on it and check the expiry themselves. Attempts share the TTL of their OTP.
- **Conditional writes instead of locks.** Patterns 3, 4 and 5 are read-modify-write races if done naively. Each one is a single `UpdateItem` with a `ConditionExpression`, so correctness holds with any number of API and worker instances.
- **Prefixed keys** (`OTP#`, `RL#`) let unrelated entity types share the table: rate-limit buckets live next to the OTPs.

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

## Resilience

Providers fail. The worker is built so that a failing provider costs latency, never a lost or duplicated code.

| Mechanism | Behaviour | Where |
| --- | --- | --- |
| Retries | Transient errors and timeouts are retried up to 3 calls per provider, with capped exponential backoff and jitter (delay drawn in `[ceiling/2, ceiling)`, ceiling doubling from 100 ms to 2 s). Permanent errors (the provider's 4xx) are never retried. | `internal/resilience/backoff.go`, `internal/app/dispatch.go` |
| Circuit breaker | One per provider, in-house and dependency-free. Closed, then open after 5 consecutive failures, then half-open after a 10 s cooldown with a single probe: success closes it, failure reopens it. A permanent error counts as a healthy answer. | `internal/resilience/breaker.go` |
| Fallback | When a channel is exhausted or its breaker is open, the next channel takes over (`sms -> whatsapp -> email`, starting at the preferred channel and wrapping around). Each switch is logged and counted. | `internal/domain/channel.go`, `internal/app/dispatch.go` |
| Queue-level retry | If every channel fails, the claim is released and the message stays in the queue until the visibility timeout. | `internal/app/deliver.go` |
| Rate limiting | Token buckets per `client_id` (burst 60, 5/s) and per phone number (burst 3, one more every 20 s). Rejections are `RESOURCE_EXHAUSTED` / HTTP 429. The limiter fails closed. | `internal/resilience/tokenbucket.go` |
| Graceful shutdown | On SIGTERM the API stops accepting and drains in-flight requests. The worker stops receiving, lets in-flight deliveries finish for a grace period (10 s), then cancels the stragglers, releases their claim and makes their messages visible again at once. | `internal/adapters/sqs/queue.go`, `cmd/*/main.go` |

**Distributed rate limiter.** The limiter is a port with two adapters. The in-memory one serves tests. The DynamoDB one stores each bucket as an item (`pk = RL#<scope>#<id>`, `sk = BUCKET`, tokens in thousandths, last update, TTL) and takes a token optimistically: read the bucket, compute the refill with a pure function, write it back with a `ConditionExpression` asserting nobody changed it in between, and replay on conflict. The integration test fires 40 concurrent calls from 4 limiter instances at a bucket of 5: exactly 5 pass. Buckets expire through TTL once they would be full again.

**What is not distributed.** Circuit breakers live in each worker's memory: every worker discovers an outage by itself (5 failed calls each). That is a deliberate trade-off against a shared store on the hot path.

### Fault injection

The fake providers can misbehave, per channel, from the environment (`FAKE_SMS_ERROR_RATE`, `FAKE_SMS_LATENCY`, `FAKE_SMS_TIMEOUT_RATE`, `FAKE_SMS_PERMANENT_ERROR_RATE`, `FAKE_SMS_DOWN`, same for `WHATSAPP` and `EMAIL`) or at runtime through the worker's admin endpoint:

```sh
curl -X PUT localhost:8781/admin/faults/sms -d '{"down":true}'   # outage
curl -X PUT localhost:8781/admin/faults/sms -d '{}'              # repaired
```

### Measured chaos scenario

`make chaos` sends 1,000 OTPs at 25/s, takes the SMS provider down for the middle 40% of the run, and reports what happened. Delivery counts are read from DynamoDB, resilience counts from the worker's metrics. Output of an actual run on a laptop (figures vary slightly from run to run, the random 2% baseline error rate included):

```
Scenario: 1000 OTPs at 25/s over 20 clients, preferred channel SMS.
Baseline faults: SMS 20ms + 2% errors, WhatsApp 30ms + 2% errors, email 50ms.
SMS provider DOWN from request 301 to request 700.

[  12.0s] SMS provider is DOWN
[  28.0s] SMS provider is BACK
[  40.3s] all requests sent, waiting for the queue to drain

RESULTS
  requests sent              1000
  accepted by the API        1000
  rejected (rate limit)      0
  API errors                 0
  delivered                  1000
    via sms                  495
    via whatsapp             505
    via email                0
  lost (accepted, never delivered)   0
  delivered twice                    0

  outage duration            16.0s
  channel fallbacks          505 (sms>whatsapp 505, whatsapp>email 0)
  provider calls             1029 (29 failed)
  retries                    28
  SMS breaker opened         2 time(s)
  SMS calls short-circuited  504
  messages requeued (all channels failed)  0

  request-to-delivery latency   p50 37ms   p95 124ms   p99 177ms   max 303ms
  send phase 40.3s, drain 2.3s
```

Reading the run: the breaker opened after 5 consecutive failed calls and short-circuited the SMS provider for the rest of the outage, so 504 messages went straight to WhatsApp without waiting on a dead provider. A probe at the 10-second mark failed and reopened the breaker (hence "opened 2 times"); SMS traffic resumed with the first successful probe after the repair. The remaining failed calls are the 2% baseline errors, absorbed by retries. No request was lost and none was delivered twice.

### Observability

`make up` also starts Prometheus (`localhost:8791`) and Grafana (`localhost:8730`, anonymous read-only, dashboard "relay - OTP delivery" provisioned from `deploy/grafana`).

| Metric | Meaning |
| --- | --- |
| `relay_otp_requests_total{channel}` | accepted requests |
| `relay_rate_limited_total{scope}` | rate-limiter rejections |
| `relay_otp_verifications_total{result}` | verification outcomes |
| `relay_send_attempts_total{provider,outcome}`, `relay_send_duration_seconds` | calls to providers and their duration |
| `relay_send_retries_total{provider}` | retries |
| `relay_channel_fallbacks_total{from,to}` | channel switches |
| `relay_breaker_state{provider}`, `relay_breaker_transitions_total`, `relay_breaker_rejections_total` | breaker state (0 closed, 1 open, 2 half-open), transitions, short-circuited calls |
| `relay_otp_delivered_total{channel}`, `relay_delivery_latency_seconds` | deliveries and request-to-delivery latency |
| `relay_delivery_failures_total` | messages for which every channel failed |

Alert rules (`deploy/prometheus/alerts.yml`): breaker open for 30 s, more than 20% of calls to a provider failing, deliveries failing on every channel, sustained rate-limit rejections.

## Multi-cloud: SQS or Pub/Sub

The queue is a port (`app.MessageQueue`: `Publish` and `Consume`) with two adapters: `internal/adapters/sqs` and `internal/adapters/pubsub` (official Google Cloud client). The choice is configuration only, no code path in the domain or the use cases knows which one runs:

```sh
QUEUE_BACKEND=sqs      # default: AWS SQS (ElasticMQ locally)
QUEUE_BACKEND=pubsub   # Google Cloud Pub/Sub (official emulator locally)
```

`make demo-pubsub` restarts the same images with `QUEUE_BACKEND=pubsub` and runs the same end-to-end demo; the API logs `queue_backend=pubsub` at startup. The single place that switches is `internal/wire/wire.go`.

Both adapters give the use case the same contract: at-least-once delivery, a message is acknowledged only after the handler succeeds, and on shutdown in-flight messages are finished or handed back. What differs stays inside the adapters (visibility timeout and `DeleteMessage` on one side, ack deadline and ack/nack on the other). The store stays DynamoDB in both cases: only the queue is multi-cloud here.

## Worker as a Lambda function

`cmd/lambda` packages the worker as an SQS-triggered Lambda function. It is a second inbound adapter (`internal/adapters/lambda`) in front of the very same `DeliverOTP` use case as `cmd/worker`, built by the same `wire.Deliverer` function: Lambda polls the queue, so the adapter only translates a batch into calls.

- **Partial batch failures.** The handler returns the ids of the records that failed (`batchItemFailures`) and never fails the invocation. With `ReportBatchItemFailures` on the event source mapping (set in the Terraform module), only those records go back to the queue. Without it, one failure would redeliver the whole batch, successes included.
- **Malformed records** are logged and reported as handled, so they are not retried forever.
- **Tests.** Handler tests use an SQS event written in the shape Lambda sends (`testdata/sqs-batch.json`). An integration test invokes the real function image through the AWS Lambda Runtime Interface Emulator, which ships in the official `public.ecr.aws/lambda/provided` base image (`docker compose` service `lambda`), and checks both DynamoDB and the partial batch response.

What the emulator does not cover: the event source mapping itself (nothing polls SQS for the function locally) and Lambda's scaling behaviour. Circuit breakers are in memory, so in Lambda they live per execution environment.

## Infrastructure as code

`infra/terraform` holds reusable modules and two environments:

| Module | What it creates |
| --- | --- |
| `modules/queue` | The delivery queue and its dead-letter queue (redrive after 5 receives, encryption at rest) |
| `modules/otp_table` | The DynamoDB table: `pk`/`sk`, on-demand, TTL on `ttl`, point-in-time recovery |
| `modules/worker_role` | The worker's IAM role: `GetItem`/`UpdateItem`/`PutItem` on that table, `ReceiveMessage`/`DeleteMessage`/`GetQueueAttributes` on that queue, log writes to its own log group. Nothing else |
| `modules/lambda_worker` | The function, its log group and the SQS event source mapping with `ReportBatchItemFailures` |
| `modules/stack` | The four above wired together; what an environment instantiates |

`envs/aws` targets real AWS. It is validated in CI but **has never been applied**: this project only runs on emulators. `envs/local` applies the same stack to [Moto](https://github.com/getmoto/moto), an AWS API emulator, because DynamoDB Local and ElasticMQ emulate the data plane well but not the management calls Terraform makes (tagging, TTL description, queue attributes), and neither knows IAM or Lambda. So locally the services run on DynamoDB Local and ElasticMQ, and Terraform proves the modules against Moto. One cosmetic difference remains: Moto re-serialises the redrive policy JSON, so a second `plan` shows a whitespace-only change on the queue.

```sh
make tf-plan     # terraform plan against the local emulators
make tf-apply    # terraform apply (8 resources)
make tf-destroy
make tf-lint     # terraform fmt, validate (local and aws), tflint
```

Terraform (1.17.3) runs in its official container, attached to the compose network.

### Remote state and locking

The state is remote: an S3 backend, served locally by an S3-compatible emulator ([Versity Gateway](https://github.com/versity/versitygw), whose root credentials are random and generated by `make up` into `var/s3.env`).

Two ways exist to lock an S3 state:

- **A DynamoDB lock table** (`dynamodb_table = ...`): Terraform writes a lock item with a conditional `PutItem`. It is the historical mechanism; it needs a second resource to create, pay for and grant access to, and the Terraform 1.17 documentation marks it as deprecated ("will be removed in a future minor version").
- **S3-native locking** (`use_lockfile = true`): Terraform creates `<key>.tflock` next to the state with a conditional write (`If-None-Match: *`), which S3 rejects with `412 Precondition Failed` when the object already exists. No extra infrastructure; it only needs `s3:GetObject`, `s3:PutObject` and `s3:DeleteObject` on the lock file.

This project uses the second one, the non-deprecated mechanism of the pinned Terraform version. Two `terraform apply` started 12 seconds apart on the same state; the second one is refused (real output):

```
Error: Error acquiring the state lock

Error message: operation error S3: PutObject, https response error
StatusCode: 412, [...]
api error PreconditionFailed: At least one of the pre-conditions you
specified did not hold
Lock Info:
  ID:        53d33977-7f5e-2a39-9a06-349350c0982a
  Path:      relay-tfstate/local/terraform.tfstate
  Operation: OperationTypeApply
  Version:   1.17.3
  Created:   2026-12-21 23:33:04.483783595 +0000 UTC
```

While the first apply runs, the bucket holds `terraform.tfstate` and `terraform.tfstate.tflock`; the lock file is gone when it finishes.

## Continuous integration

Two equivalent pipelines, with the same stages: `lint`, `test`, `test-integration` (emulators as containers), `security` (govulncheck and a Trivy scan of the runtime image), `build`, `terraform-validate`.

- `.github/workflows/ci.yml` calls the Makefile targets; third-party actions are pinned to a commit.
- `.gitlab-ci.yml` runs the emulators as job services and pins every image. It has not run on a GitLab instance: `make ci-validate` checks it locally with `gitlab-ci-local` (parsing and GitLab's JSON schema), and the scripts of its lint, test and Terraform jobs were run in the same images.

## Running it

Requirements: Go 1.26, Docker with Compose, `make`, `curl`, `jq`, `openssl`.

```sh
make tools              # install the pinned tools into ./bin (once)
make up                 # build and start api, worker, DynamoDB Local, ElasticMQ
make demo               # send an OTP over REST, read the code from the logs, verify it
make test               # unit tests
make test-integration   # integration tests against the emulators
make chaos              # measured failure scenario (SMS outage mid-run)
make demo-pubsub        # the same demo on Google Cloud Pub/Sub
make lint               # gofmt, go vet, golangci-lint, govulncheck
make scan-image         # Trivy scan of the runtime image
make tf-plan            # terraform plan against the local emulators
make tf-apply           # terraform apply
make tf-lint            # terraform fmt, validate, tflint
make ci-validate        # validate .gitlab-ci.yml
make down               # stop and wipe
```

`make run-api` and `make run-worker` run the binaries on the host against the emulators. `make help` lists every target.

`make up` generates `var/dev.env` with a random `OTP_HASH_KEY` and `var/s3.env` with random credentials for the S3 emulator (both ignored by git). The AWS credentials in `docker-compose.yml` are placeholders the SDK requires; the emulators accept any value. See `.env.example` for all variables.

Local ports (bound to 127.0.0.1, overridable): REST `8780`, gRPC `8790`, worker `8781`, DynamoDB `8700`, SQS `8724`, Pub/Sub `8785`, Lambda emulator `8786`, S3 `8733`, Moto `8750`, Prometheus `8791`, Grafana `8730`.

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
- **Integration** (`make test-integration`, build tag `integration`): the DynamoDB and SQS adapters against the emulators (conditional writes under concurrency, lease takeover, TTL deletion, redelivery after a failed handler, poison messages), the Pub/Sub adapter against Google's emulator, the Lambda function through the Runtime Interface Emulator, and a full send / deliver twice / verify flow.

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
| `github.com/prometheus/client_golang` | 1.25.0 | Apache-2.0 |
| `prom/prometheus` | v3.16.0 | Apache-2.0 |
| `grafana/grafana` | 13.3.2 | AGPL-3.0 (used unmodified, as a tool) |
| `amazon/dynamodb-local` | 3.3.2 | AWS DynamoDB Local licence agreement |
| `softwaremill/elasticmq-native` | 1.7.1 | Apache-2.0 |
| `golang` (build image) | 1.26.11-alpine3.24 | BSD-3-Clause |
| `alpine` (runtime image) | 3.24.4 | MIT and others |
| `cloud.google.com/go/pubsub/v2` | 2.9.0 | Apache-2.0 |
| `github.com/aws/aws-lambda-go` | 1.55.1 | Apache-2.0 |
| `gcr.io/google.com/cloudsdktool/google-cloud-cli` (Pub/Sub emulator) | 594.0.1-emulators | Apache-2.0 (SDK), Google Cloud terms |
| `public.ecr.aws/lambda/provided` (Lambda base image and emulator) | al2023.2026.12.05.12 | AWS base image, emulator Apache-2.0 |
| `hashicorp/terraform` | 1.17.3 | BUSL-1.1 (tool only) |
| `hashicorp/aws` Terraform provider | 6.74.0 | MPL-2.0 |
| `tflint` (+ `tflint-ruleset-aws`) | 0.66.0 (0.50.0) | MPL-2.0 |
| `versity/versitygw` (S3 emulator for the state) | v1.11.0 | Apache-2.0 |
| `motoserver/moto` (AWS API emulator for Terraform) | 5.2.6 | Apache-2.0 |
| `aquasec/trivy` | 0.77.0 (pinned by digest) | Apache-2.0 |
| `gitlab-ci-local` (in `node:24.23.0-alpine3.24`) | 4.77.1 | MIT |
| `actions/checkout`, `actions/setup-go` | v7.0.1, v7.1.0 (pinned by commit) | MIT |

## Roadmap

- **Security and fraud detection.** OIDC authentication of API clients (JWT validation against a JWKS endpoint), and a fraud-scoring port in front of `SendOTP` with a heuristic adapter and an optional LLM adapter.
