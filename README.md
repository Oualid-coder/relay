# relay

A multi-channel OTP (one-time password) delivery and verification platform written in Go.

> Personal demonstration project. Message providers are fakes that log instead of sending; everything runs locally against emulators.

## The problem

Sending a login code looks trivial until it has to be reliable:

- the API must answer immediately even when a provider is slow, so delivery has to be asynchronous;
- a queue delivers messages *at least once*, yet a user must never receive two codes for one request;
- codes are low-entropy secrets (10^6 values): they must not be readable from the database, must expire, must be single use, and guessing must be capped;
- several API and worker instances run at once, so every rule has to hold under concurrency.

And once it is exposed, it attracts abuse: every OTP costs money, so the API must know who is calling, cap what each caller can do, and refuse traffic that looks like SMS pumping.

relay solves this with a small hexagonal core, conditional writes in DynamoDB, a queue-backed worker (SQS or Pub/Sub, as a binary or as a Lambda function), per-provider circuit breakers with channel fallback, OIDC authentication and a fraud check in front of every send.

**What is in the repository**

| Topic | Where to look |
| --- | --- |
| DynamoDB single-table design, conditional writes, TTL | [DynamoDB data model](#dynamodb-data-model), `internal/adapters/dynamodb` |
| Asynchronous messaging, idempotent consumers | `internal/app/deliver.go`, `internal/adapters/sqs`, `internal/adapters/pubsub` |
| gRPC and REST from one contract | `api/proto`, `internal/adapters/grpc` |
| Hexagonal, multi-cloud core | [Multi-cloud](#multi-cloud-sqs-or-pubsub), `internal/app/ports.go`, `internal/wire` |
| Serverless worker | [Worker as a Lambda function](#worker-as-a-lambda-function), `cmd/lambda` |
| Retries, circuit breaker, rate limiter, chaos test | [Resilience](#resilience), `internal/resilience`, `cmd/chaos` |
| Terraform with a locked remote state | [Infrastructure as code](#infrastructure-as-code), `infra/terraform` |
| GitLab CI and GitHub Actions | [Continuous integration](#continuous-integration) |
| OIDC / Keycloak | [Security: OIDC authentication](#security-oidc-authentication), `internal/adapters/oidc` |
| LLM integration with a deterministic fallback | [Fraud detection](#fraud-detection), `internal/adapters/fraud` |

## Architecture

```mermaid
flowchart LR
    client([Client])
    idp[Keycloak<br/>OIDC provider]

    subgraph inbound[Inbound adapters]
        rest[REST gateway<br/>auth middleware]
        grpc[gRPC server<br/>auth interceptor]
        consumer[Queue consumer<br/>cmd/worker]
        lambda[Lambda handler<br/>cmd/lambda]
    end

    subgraph core[Core - no external dependency]
        send[SendOTP]
        verify[VerifyOTP]
        deliver[DeliverOTP<br/>retries, breakers, fallback]
        domain[[Domain: OTP, Channel, DeliveryAttempt]]
    end

    subgraph outbound[Outbound adapters]
        limiter[(DynamoDB<br/>RateLimiter)]
        fraud[Heuristics, optional LLM<br/>FraudScorer]
        store[(DynamoDB<br/>OTPStore)]
        queue[[SQS or Pub/Sub<br/>MessageQueue]]
        sender[Fake SMS, WhatsApp, email<br/>ChannelSender]
    end

    client -. client_credentials .-> idp
    client -->|HTTP/JSON + JWT| rest
    client -->|gRPC + JWT| grpc
    rest & grpc -. JWKS .-> idp
    rest & grpc --> send & verify
    send --> limiter
    send --> fraud
    send --> store
    send --> queue
    verify --> store
    queue -.->|at least once| consumer & lambda
    consumer & lambda --> deliver
    deliver --> store
    deliver -->|sms, then whatsapp, then email| sender
    send & verify & deliver --- domain
```

Three binaries share the same core:

| Binary | Role |
| --- | --- |
| `cmd/api` | gRPC server (`:9090`) and REST gateway (`:8080`). Authenticates, then runs `SendOTP` and `VerifyOTP`. |
| `cmd/worker` | Consumes the queue (SQS or Pub/Sub) and runs `DeliverOTP`. |
| `cmd/lambda` | The same `DeliverOTP` as an SQS-triggered Lambda function. |

```
api/proto/            gRPC contract and REST mapping (buf)
api/gen/              generated code (committed)
cmd/api, cmd/worker, cmd/lambda   composition roots
cmd/chaos             measured failure scenario
internal/domain/      entities and pure business rules, standard library only
internal/app/         use cases and the ports they depend on
internal/resilience/  backoff, circuit breaker, token bucket (pure, no dependency)
internal/adapters/    one package per technology implementing a port
internal/wire/        composition shared by the binaries
infra/terraform/      modules and environments
deploy/               Prometheus, Grafana and Keycloak configuration
```

### Request flow

**Send.** The caller is authenticated from its access token. `SendOTP` validates the phone number (E.164), takes a token from the client's and the phone number's rate-limit buckets, asks the fraud scorer, then draws a 6-digit code from `crypto/rand`, stores an HMAC of the code with a 10-minute TTL, publishes a delivery message and returns the `request_id`. It never waits for the delivery.

**Deliver.** The worker receives the message, *claims* the delivery with a conditional write, sends the code through the channel's sender, records the attempt, marks the OTP as sent, and only then deletes the message.

**Verify.** `VerifyOTP` loads the OTP, checks expiry, consumes one attempt with a conditional increment, compares the code in constant time, then flags the OTP as used with a second conditional write. The response is one of `ok`, `expired`, `invalid`, `too_many_attempts`.

## API

| RPC | REST | Request | Response |
| --- | --- | --- | --- |
| `relay.v1.OTPService/SendOTP` | `POST /v1/otp/send` | `phone`, `channel_preference` | `request_id` |
| `relay.v1.OTPService/VerifyOTP` | `POST /v1/otp/verify` | `request_id`, `code` | `result` |

Both calls need an access token (`Authorization: Bearer ...`), see [Security](#security-oidc-authentication). The client is the one the token was issued to; the `client_id` field of the request is only read when authentication is disabled.

```sh
curl -X POST localhost:8780/v1/otp/send -H "Authorization: Bearer $TOKEN" \
  -d '{"phone":"+14155550100","channel_preference":"CHANNEL_SMS"}'
# {"requestId":"..."}
curl -X POST localhost:8780/v1/otp/verify -H "Authorization: Bearer $TOKEN" \
  -d '{"request_id":"...","code":"123456"}'
# {"result":"VERIFY_RESULT_OK"}
```

Verification outcomes are business results carried in the response body with a successful status.

| Situation | gRPC | HTTP |
| --- | --- | --- |
| Missing, expired or invalid token | `UNAUTHENTICATED` | 401 |
| Malformed input | `INVALID_ARGUMENT` | 400 |
| Rate limit hit | `RESOURCE_EXHAUSTED` | 429 |
| Fraud check asks for an extra proof | `FAILED_PRECONDITION` | 400 |
| Fraud check blocks | `PERMISSION_DENIED` | 403 |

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

**Hexagonal architecture.** The domain has no dependency outside the standard library. Use cases depend on ports (`OTPStore`, `MessageQueue`, `ChannelSender`, `RateLimiter`, `FraudScorer`, `Clock`, `CodeGenerator`, `IDGenerator`). Swapping SQS for Pub/Sub, or the worker binary for a Lambda function, meant writing an adapter each time; the core did not change. Unit tests run the real use cases against in-memory fakes of the ports, with no mocking framework.

**Only a keyed hash of the code is stored.** A plain SHA-256 of a 6-digit code can be reversed in a million tries, so the stored value is `HMAC-SHA256(key, request_id || code)` with a server-side secret. A leaked table is useless without the key, and binding the hash to the request id prevents replaying a hash on another request. Comparison uses `hmac.Equal` (constant time).

**The attempt is counted before the comparison.** `VerifyOTP` first consumes an attempt with a conditional increment, then compares. Fifty concurrent guesses therefore get exactly five comparisons; the opposite order would let a burst of parallel requests bypass the limit.

**Idempotent delivery over an at-least-once queue.** The worker claims a delivery by moving `delivery_status` from `queued` to `sending` under a condition, with a 30-second lease. A duplicate message finds the OTP either `sent` (acknowledged, nothing sent) or claimed (left in the queue). If a worker dies mid-delivery, the lease expires and another worker takes over. The request id is passed to the provider as an idempotency key to cover the remaining window, where a code was sent but the worker died before recording it.

**The message is deleted only after success.** A failed or crashed delivery reappears after the SQS visibility timeout. On shutdown the consumer stops receiving but finishes the messages it already holds.

**The code travels in the queue message.** The worker must know the code to send it, and the database only has a hash, so the message is the one place where the code exists in clear, for a few seconds. On real AWS the queue must use server-side encryption and a restrictive access policy. The code is never written to application logs (the fake senders log it on purpose: that *is* their delivery).

**A runtime image with nothing to patch.** The binaries are static, so the image is `scratch` plus the CA certificates: no shell, no package manager, no OS package for a scanner to flag. The container health check is the binary itself (`api healthcheck`).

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
Scenario: 1000 OTPs at 25/s over 5 authenticated clients, preferred channel SMS.
Baseline faults: SMS 20ms + 2% errors, WhatsApp 30ms + 2% errors, email 50ms.
SMS provider DOWN from request 301 to request 700.

[  12.0s] SMS provider is DOWN
[  28.1s] SMS provider is BACK
[  40.0s] all requests sent, waiting for the queue to drain

RESULTS
  requests sent              1000
  accepted by the API        1000
  rejected (rate limit)      0
  API errors                 0
  delivered                  1000
    via sms                  492
    via whatsapp             508
    via email                0
  lost (accepted, never delivered)   0
  delivered twice                    0

  outage duration            16.0s
  channel fallbacks          508 (sms>whatsapp 508, whatsapp>email 0)
  provider calls             1029 (29 failed)
  retries                    28
  SMS breaker opened         2 time(s)
  SMS calls short-circuited  507
  messages requeued (all channels failed)  0

  request-to-delivery latency   p50 36ms   p95 122ms   p99 175ms   max 331ms
  send phase 40.0s, drain 2.2s
```

Reading the run: the breaker opened after 5 consecutive failed calls and short-circuited the SMS provider for the rest of the outage, so 507 calls never reached the dead provider and the messages went straight to WhatsApp. A probe at the 10-second mark failed and reopened the breaker (hence "opened 2 times"); SMS traffic resumed with the first successful probe after the repair. The other failed calls are the 2% baseline errors, absorbed by retries. No request was lost and none was delivered twice. The requests are authenticated (five test clients, one token each) and go through the rate limiter and the fraud check like any other.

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

## Security: OIDC authentication

Each business client of the platform is an OAuth 2.0 client. It gets an access token from the identity provider with the `client_credentials` grant and sends it on every call. Locally the provider is Keycloak, started by `make up` with a **test realm** imported at startup (`deploy/keycloak/relay-realm.template.json`): five confidential clients, `tenant-alpha` to `tenant-echo`.

The API validates every token:

| Check | How |
| --- | --- |
| Signature | Against the provider's JWKS, fetched lazily, cached, and refreshed when an unknown key id appears (key rotation). RS256 and ES256 only. |
| Issuer | `iss` must equal `OIDC_ISSUER`. |
| Audience | `aud` must contain `OIDC_AUDIENCE` (`relay-api`), so a token minted for another API of the same realm is refused. |
| Expiry | `exp` in the future. Tokens live five minutes. |

The same verifier (`internal/adapters/oidc`, built on `coreos/go-oidc`) is plugged in twice: as a **gRPC interceptor** and as a **REST middleware**. Both are needed because the REST gateway calls the service in process, without going through the gRPC interceptor chain. The health check stays open.

What the identity is used for:

- **Rate limiting.** The client id comes from the token (`azp`, or `client_id`), not from the request body: a caller cannot spend another client's quota by naming it.
- **Isolation.** `VerifyOTP` treats a request id that belongs to another client as unknown, without consuming one of the owner's five attempts.
- **Fraud scoring.** The per-client history below is keyed by the authenticated client.

The API refuses to start without `OIDC_ISSUER` unless `AUTH_DISABLED=true` is set explicitly: it never runs open by accident. A rejected token is logged with its reason and answered with a generic 401.

**About the test credentials.** Nothing in the repository is a credential. The realm template holds placeholders; `make up` generates a random secret per test client and a random Keycloak admin password into `var/keycloak.env`, and renders the realm file into `var/` (both ignored by git). They are local test values with no use anywhere else. Keycloak runs in development mode over plain HTTP on 127.0.0.1: fine for a demo, not a production setup.

```sh
. var/keycloak.env
TOKEN=$(curl -s -X POST localhost:8740/realms/relay/protocol/openid-connect/token \
  -d grant_type=client_credentials -d client_id=tenant-alpha \
  --data-urlencode "client_secret=$TEST_SECRET_TENANT_ALPHA" | jq -r .access_token)
```

Tests: a valid token, an expired one, a wrong audience, a wrong issuer, a signature from another key, a token without client claim, and an unreachable JWKS endpoint, on both the interceptor and the middleware, against a JWKS served by the test itself. An integration test validates a real Keycloak token.

## Fraud detection

SMS pumping (artificially inflated traffic) is the fraud specific to OTP platforms: an attacker triggers codes towards numbers he earns money on, usually by walking through a range of high-cost numbers. The platform pays for every message.

`SendOTP` asks a `FraudScorer` port before anything is stored or sent. The decision is `allow`, `challenge` (the client must prove a human is there, with a CAPTCHA for instance, before asking again) or `block`. Every decision is logged with its score and reasons, and counted in `relay_fraud_decisions_total{decision,scorer}`. The caller only gets a generic message: the reasons would help an attacker tune his traffic.

**Heuristic adapter (default, no network).** Three signals whose weights add up, capped at 1:

| Signal | Weight | Default threshold |
| --- | --- | --- |
| Risky destination prefix | 0.5 | `+881`, `+882`, `+883`, `+979` (satellite, international networks, premium rate: non-geographic ranges, not countries) |
| Burst towards neighbouring numbers | 0.6, then 0.9 | 3 other numbers within 100 of this one, by the same client, in 10 minutes; 0.9 from 9 neighbours |
| Abnormal volume per client | 0.5 | more than 1,000 requests in 10 minutes |

A score of 0.5 or more is a challenge, 0.8 or more a block. One signal alone challenges; two together block. Every threshold and the prefix list are configurable (`FRAUD_*`, see `.env.example`). Observed on the local stack for one client walking through a risky range (responses abridged, reasons taken from the API logs):

```
POST +881 12345678   -> 400 additional verification required   (risky_prefix, score 0.5)
POST +881 10000000   -> 400 additional verification required
POST +881 10000001   -> 400 additional verification required
POST +881 10000002   -> 400 additional verification required
POST +881 10000003   -> 403 request blocked                    (risky_prefix + sequential_numbers, score 1)
```

**LLM adapter (optional).** When `ANTHROPIC_API_KEY` is set, a Claude model (official Anthropic Go SDK, `claude-opus-5-6` by default, `FRAUD_LLM_MODEL` to change it) gives a second opinion, with these rules:

- It is consulted **only for requests the heuristics find suspicious**. Traffic with no signal is allowed without a model call, so normal requests pay neither latency nor tokens.
- It receives the signals and the first digits of the number, **never the full phone number**.
- The answer is constrained by a JSON schema (structured outputs), then validated again in Go: known decision, score between 0 and 1, bounded reasons.
- **Short timeout (3 s), no retry, automatic fallback**: on a timeout, an API error, a refusal, a truncated or invalid answer, the heuristic decision applies. The model can never take the API down or slow it beyond the timeout.

Unit tests replace the SDK's message service with a fake: no network call. They cover the model's decision being applied, a false positive being cleared, and twelve fallback cases. An integration test calls the real API and is skipped without a key. **It has not been run for this project** (no key was used), so the model's actual judgement on this prompt is unmeasured; only the plumbing around it is tested. The default model needs an Anthropic organization with 30-day data retention.

Limits: the history is in memory, per API instance and lost on restart (a shared store would be the next step); `challenge` only returns a status, the proof-of-human flow itself is out of scope.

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

Requirements: Go 1.26, Docker with Compose, `make`, `curl`, `jq`, `openssl`. No cloud account, nothing paid: everything runs locally.

```sh
make tools              # install the pinned tools into ./bin (once)
make up                 # build and start everything: api, worker, emulators, Keycloak, Prometheus, Grafana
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

`make up` generates, under `var/` (ignored by git), a random `OTP_HASH_KEY`, random credentials for the S3 emulator, and random secrets for the Keycloak test clients. The AWS credentials in `docker-compose.yml` are placeholders the SDK requires; the emulators accept any value. See `.env.example` for all variables.

Local ports (bound to 127.0.0.1, overridable): REST `8780`, gRPC `8790`, worker `8781`, DynamoDB `8700`, SQS `8724`, Pub/Sub `8785`, Lambda emulator `8786`, S3 `8733`, Moto `8750`, Keycloak `8740`, Prometheus `8791`, Grafana `8730`.

### Demo output

```
0. Access token for the TEST client tenant-alpha (client_credentials)
   token received (expires in 300s)
   the same API without a token answers HTTP 401
1. SendOTP    POST http://localhost:8780/v1/otp/send
   response:  {"requestId":"df1c9ea5-035f-4a21-aba5-f70c82c83888"}
2. Waiting for the worker to deliver (reading the fake sender logs)
   code read from logs: 235177
3. VerifyOTP with a wrong code (235178)
   response:  {"result":"VERIFY_RESULT_INVALID"}
4. VerifyOTP with the right code
   response:  {"result":"VERIFY_RESULT_OK"}
5. VerifyOTP again with the same code (single use)
   response:  {"result":"VERIFY_RESULT_INVALID"}
DEMO OK
```

## Tests

- **Unit** (`make test`): domain rules and the three use cases against in-memory fakes, including concurrency cases (fifty parallel guesses, duplicated deliveries) under the race detector; token validation against a JWKS served by the test; the fraud scorers, the LLM one against a fake of the SDK. No network, no Docker.
- **Integration** (`make test-integration`, build tag `integration`): the DynamoDB and SQS adapters against the emulators (conditional writes under concurrency, lease takeover, TTL deletion, redelivery after a failed handler, poison messages), the Pub/Sub adapter against Google's emulator, the Lambda function through the Runtime Interface Emulator, a real Keycloak token, and a full send / deliver twice / verify flow.

## Pinned versions

Every dependency, tool and image is pinned to an exact version.

| Component | Version | Licence |
| --- | --- | --- |
| Go toolchain | 1.26.12 (pinned in `go.mod`) | BSD-3-Clause |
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
| `golang` (build image) | 1.26.11-alpine3.24, which fetches the `go.mod` toolchain | BSD-3-Clause |
| runtime image | `scratch` + the CA certificates of the build image | - |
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
| `quay.io/keycloak/keycloak` | 26.8.1 | Apache-2.0 |
| `github.com/coreos/go-oidc/v3` (+ `go-jose/v4` in tests) | 3.22.0 (4.1.8) | Apache-2.0 |
| `github.com/anthropics/anthropic-sdk-go/v2` | 2.19.0 | Apache-2.0 |

## Known limits

- **Personal demonstration project.** It has only ever run on a laptop against emulators. `infra/terraform/envs/aws` is validated but was never applied to a real account; the GitLab pipeline was validated locally but never ran on a GitLab instance.
- **Providers are fakes.** No real SMS, WhatsApp or email provider is integrated; the `ChannelSender` port is where one would plug in.
- **Circuit breakers and the fraud history are in memory**, per instance (per execution environment in Lambda).
- **Only the queue is multi-cloud.** The store is DynamoDB in every configuration.
- **The LLM scorer was never exercised against the real API** in this project; its fallback paths are tested, its judgement is not measured.
- **`challenge` is a status code**, not a full proof-of-human flow.
- **Keycloak runs in development mode** (HTTP, embedded database).
- **The chaos figures are one run on one machine**, with fake providers: they show the mechanisms working, not production capacity.
- The Lambda emulator covers the function, not the event source mapping or scaling.
