# NATS JetStream Broker

Use the NATS JetStream Broker when producers need durable event storage and
Trigger subscribers should consume events from NATS JetStream.

## Overview

The NATS JetStream Broker is a Knative Eventing Broker implementation backed by NATS JetStream. It provides:

- **Durable message storage** - Events are persisted in JetStream streams
- **At-least-once delivery** - Events are redelivered until acknowledged
- **Trigger filtering** - Filter events using CloudEvents attributes
- **Dead letter sink support** - Failed events can be sent to a dead letter sink
- **Configurable retry policies** - Configure backoff and retry behavior

## Components

The NATS JetStream Broker has three components:

### Broker controller

The `natsjetstream-broker-controller` Deployment reconciles `Broker` resources
that use the `NatsJetStreamBroker` class and creates JetStream streams for event
storage.
When autoscaling is enabled, it also manages a KEDA ScaledObject for the
filter Deployment.

### Filter

For each Broker that has at least one Trigger, the controller creates a
`<broker-name>-broker-filter` Deployment. The filter:

- Consumes events from JetStream streams
- Applies trigger filters to events
- Dispatches matching events to subscriber endpoints
- Handles retries and dead letter sinks

### Ingress

The shared `nats-broker-ingress` Deployment receives events over HTTP and
publishes them to JetStream streams for all NATS JetStream Brokers in the
cluster.
The shared ingress uses a HorizontalPodAutoscaler and requires the Kubernetes
resource metrics API.

## Install the NATS JetStream Broker

Before you install the NATS JetStream Broker, you must have:

- Knative Eventing installed
- [`ko`](https://ko.build/install/) installed

From the root directory of this repository:

1. Install NATS JetStream by running the command:

   ```bash
   kubectl apply -f ./config/mtbroker/natsjsm.yaml
   ```

1. Install the Broker controller and data plane by running the command:

   ```bash
   ko apply -f ./config/broker
   ```

## Usage

### Creating a Broker

```yaml
apiVersion: eventing.knative.dev/v1
kind: Broker
metadata:
  name: my-broker
  namespace: default
  annotations:
    eventing.knative.dev/broker.class: NatsJetStreamBroker
spec:
  delivery:
    retry: 3
    backoffPolicy: exponential
    backoffDelay: PT1S
```

### Creating Triggers

Triggers subscribe to events from the broker and deliver them to subscribers.

#### Basic Trigger (no filter - receives all events)

```yaml
apiVersion: eventing.knative.dev/v1
kind: Trigger
metadata:
  name: my-trigger
  namespace: default
spec:
  broker: my-broker
  subscriber:
    ref:
      apiVersion: v1
      kind: Service
      name: my-service
```

#### Trigger with Legacy Attributes Filter

The legacy filter uses the `filter.attributes` field to match CloudEvents attributes:

```yaml
apiVersion: eventing.knative.dev/v1
kind: Trigger
metadata:
  name: order-created-trigger
  namespace: default
spec:
  broker: my-broker
  filter:
    attributes:
      type: com.example.order.created
      source: /orders
  subscriber:
    ref:
      apiVersion: v1
      kind: Service
      name: order-processor
```

#### Trigger with New Subscriptions API Filters

The new `filters` field (plural) supports more advanced filtering using the CloudEvents Subscriptions API:

**Exact Match:**

```yaml
apiVersion: eventing.knative.dev/v1
kind: Trigger
metadata:
  name: exact-filter-trigger
spec:
  broker: my-broker
  filters:
    - exact:
        type: com.example.order.created
  subscriber:
    ref:
      apiVersion: v1
      kind: Service
      name: order-processor
```

### Dead Letter Sink

Configure a dead letter sink to receive events that fail delivery after all retries, or that the subscriber rejects with a non-retriable response (see [Retry Behavior](#retry-behavior)):

```yaml
apiVersion: eventing.knative.dev/v1
kind: Trigger
metadata:
  name: trigger-with-dls
spec:
  broker: my-broker
  subscriber:
    ref:
      apiVersion: v1
      kind: Service
      name: my-service
  delivery:
    deadLetterSink:
      ref:
        apiVersion: v1
        kind: Service
        name: dead-letter-service
    retry: 6
    backoffPolicy: exponential
    backoffDelay: PT1S
    backoffMax: PT4S
    retryAfterMax: PT6S
```

### Delivery retry limits

The Trigger owner uses these fields to keep retry delays bounded when
`my-service` is unavailable. With the example above, the normal exponential
delays calculated by the Broker filter are `1s`, `2s`, `4s`, `4s`, `4s`, and
`4s`.

| Field           | Delay it limits                                                   | When it applies            | Example result                                     |
| --------------- | ----------------------------------------------------------------- | -------------------------- | -------------------------------------------------- |
| `backoffMax`    | The delay calculated from `backoffDelay` and `backoffPolicy`      | Every normal retry         | `PT4S` stops the exponential sequence at 4 seconds |
| `retryAfterMax` | A delay requested by a subscriber's `Retry-After` response header | HTTP 429 and 503 responses | `PT6S` reduces `Retry-After: 10` to 6 seconds      |

For a 429 or 503 response, the Broker uses the larger of the normal backoff and
the capped `Retry-After` value. These fields limit the delay requested from
JetStream; scheduling and processing load can cause the next delivery to occur
later.

Cluster operators must enable both experimental fields in the Knative Eventing
`config-features` ConfigMap before Trigger or Broker owners use this example:

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: config-features
  namespace: knative-eventing
data:
  delivery-backoff-max: enabled
  delivery-retryafter: enabled
```

### Authenticated Subscribers and Dead Letter Sinks

Trigger subscribers and dead letter sinks support the full Knative
`Destination` contract, including `CACerts` and `audience`. When an audience is
resolved from the referenced Addressable or set explicitly, the filter sends a
Bearer token issued for that exact audience. Explicit destination values take
precedence over values reported by the referenced Addressable.

```yaml
spec:
  broker: my-broker
  subscriber:
    ref:
      apiVersion: v1
      kind: Service
      name: protected-service
    audience: https://protected-service.example
  delivery:
    deadLetterSink:
      ref:
        apiVersion: v1
        kind: Service
        name: protected-dead-letter-service
      audience: https://dead-letter.example
```

Authenticated deliveries in one namespace share the reserved
`natsjs-broker-oidc` ServiceAccount identity. The operator does not bind that
identity to workload, data, RBAC, or TokenRequest permissions. Cluster-wide
grants to `system:authenticated` or `system:serviceaccounts`, and grants added
by a cluster administrator, still apply; namespace administrators must not add
privileges to this reserved identity. Because the subject is namespace-wide,
receivers cannot use it to distinguish Brokers or Triggers in the same
namespace.

Each operational filter ServiceAccount may request a token only for that exact
reserved name in its own namespace. The filter uses context-bounded
TokenRequests, requests a one-hour lifetime, and refreshes cached tokens before
the API server's returned expiration. These tokens are intentionally unbound:
a Pod-bound TokenRequest is invalid when the requested ServiceAccount differs
from the Pod's operational ServiceAccount. Kubernetes TokenReview rejects a
token after the delivery ServiceAccount is deleted or recreated; an external
offline JWT verifier can continue accepting it until its expiration. Kubernetes
1.34 or newer with the default-enabled
`TokenRequestServiceAccountUIDValidation` feature gate is required so the UID
supplied with each TokenRequest is enforced by the API server. Recreating the
delivery ServiceAccount also rolls filter Pods to clear their caches. Disabling
that feature gate is outside the supported security configuration.

A Broker may resolve at most 32 distinct non-empty audiences, each at most 4096
bytes. Exceeding either limit marks the Broker filter configuration failed and
pauses filter fetching. If the TokenRequest API is unavailable or returns an
empty token, the filter fails closed: it sends no
unauthenticated request, stops fetching for the affected Trigger, reports Not
Ready, and lets JetStream redeliver the unacknowledged event after token
issuance recovers. If subscriber delivery has already happened when dead-letter
authentication fails, the eventual redelivery can repeat the subscriber
request. Authorization received from a subscriber is never forwarded to the
Broker ingress with a reply event.

## Configuration

Generated filter Pods run as non-root with a read-only root filesystem,
RuntimeDefault seccomp, no privilege escalation, and all Linux capabilities
dropped. Unless a non-empty `filter.resources` template is supplied, each
filter container requests `100m` CPU and `64Mi` memory and is limited to `500m`
CPU and `256Mi` memory. A non-empty partial resources template is honored
exactly; omitted fields are not backfilled.

### Configure NATS authentication and TLS

The Broker controller, Trigger controller, ingress, and generated filters use
the `eventing-nats` entry in `knative-eventing/config-nats-broker`. Filters
receive the controller's startup snapshot of this configuration and resolve
referenced Secrets only from `knative-eventing`; Secret data is never copied to
a Pod environment variable or into a user namespace.

The shared connection settings support NATS credential files, client mTLS, and
a custom root CA. For example:

```yaml
data:
  eventing-nats: |
    url: tls://nats.nats-io.svc.cluster.local:4222
    auth:
      credentialFile:
        secret:
          name: nats-credentials
          key: nats.creds
      tls:
        secret:
          name: nats-client-tls
    tls:
      secret:
        name: nats-root-ca
```

The TLS Secret uses `tls.crt` and `tls.key`; the root CA Secret uses `ca.crt`.
An inline base64-encoded CA can be supplied as `tls.caBundle` instead. Invalid
or missing referenced credentials fail closed; filters do not fall back to the
URL-only connection when a full snapshot is present.

Connection configuration and credentials are loaded at process startup. After
changing the ConfigMap, restart the Broker controller and ingress; the restarted
controller updates generated filter Pods with the same snapshot. After rotating
a referenced Secret, restart those two system Deployments and every generated
filter Deployment so all NATS clients move to the new credential revision
together.

Each Broker filter runs as a dedicated ServiceAccount. Its user-namespace
RoleBinding grants only Broker and Trigger reads in that namespace. Separate
RoleBindings in `knative-eventing` grant ConfigMap reads required by Knative's
runtime and `get` access only to the Secret names referenced by the NATS
configuration; filters cannot list Secrets or read Secrets in other namespaces.
Deleting the last Trigger or the Broker revokes those bindings. A periodic
sweep also removes system-namespace bindings orphaned by force deletion.

The legacy `natsjetstream-broker-dataplane` ClusterRole is intentionally kept
with no rules. This tombstone makes ClusterRoleBindings left by older releases
harmless and the role name must not be reused. For a disruption-free upgrade,
roll out the new controller and per-Broker identities before applying the
legacy-role tombstone; applying all manifests at once instead favors immediate
credential revocation and may briefly restart existing filters.

### Scale a Broker Filter to Zero with KEDA

Cluster operators can install KEDA to stop filter Pods while every Trigger on a
Broker is idle. The scale target is the Broker's shared filter Deployment, not
an individual Trigger. For example, `shop/orders` owns the Deployment and
ScaledObject named `orders-broker-filter`. Every Trigger on `shop/orders` has a
separate JetStream Consumer, and the ScaledObject checks all of those Consumers.

| Who configures it | Resource | Example | Required condition |
|---|---|---|---|
| Cluster operator | `config-nats-broker` in `knative-eventing` | `nats.nats-io.svc.cluster.local:8222` | KEDA can reach the NATS monitoring port |
| Broker owner | Broker annotation | `autoscaling.eventing.knative.dev/class: keda.autoscaling.knative.dev` | KEDA CRDs and operator are installed |
| Trigger owner | Optional Trigger lag annotations | `lag-threshold: "10"` | Trigger references the autoscaled Broker |

KEDA is optional and is not installed by the eventing-natss release manifests.
Install KEDA 2.19 or newer first, then expose the NATS monitoring port to the
KEDA operator. KEDA 2.19 added native fallback while scaling from zero; CI tests
this integration with KEDA 2.20.2. The generated trigger metadata follows the
[KEDA NATS JetStream scaler](https://keda.sh/docs/2.20/scalers/nats-jetstream/).
Configure that endpoint in `config-nats-broker`:

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: config-nats-broker
  namespace: knative-eventing
data:
  eventing-nats: |
    url: nats://nats.nats-io.svc.cluster.local:4222
    autoscaler:
      monitoringEndpoint: nats.nats-io.svc.cluster.local:8222
      account: "$G"
      useHttps: false
```

`monitoringEndpoint` is `host:port` without `http://` or `https://`. Restart the
Broker controller after changing this ConfigMap, as with the NATS connection
settings.

Opt one Broker in explicitly:

```yaml
apiVersion: eventing.knative.dev/v1
kind: Broker
metadata:
  name: orders
  namespace: shop
  annotations:
    eventing.knative.dev/broker.class: NatsJetStreamBroker
    autoscaling.eventing.knative.dev/class: keda.autoscaling.knative.dev
    autoscaling.eventing.knative.dev/min-scale: "0"
    autoscaling.eventing.knative.dev/max-scale: "20"
    autoscaling.eventing.knative.dev/polling-interval: "10"
    autoscaling.eventing.knative.dev/cooldown-period: "30"
    autoscaling.eventing.knative.dev/lag-threshold: "100"
```

| Annotation | Where to set it | Default | Decision it controls |
|---|---|---:|---|
| `autoscaling.eventing.knative.dev/class` | Broker | unset | The exact value `keda.autoscaling.knative.dev` enables KEDA |
| `autoscaling.eventing.knative.dev/min-scale` | Broker | `0` | Minimum filter replicas |
| `autoscaling.eventing.knative.dev/max-scale` | Broker | `50` | Maximum filter replicas |
| `autoscaling.eventing.knative.dev/polling-interval` | Broker | `10` | Seconds between KEDA lag checks |
| `autoscaling.eventing.knative.dev/cooldown-period` | Broker | `30` | Idle seconds before scaling to zero |
| `autoscaling.eventing.knative.dev/lag-threshold` | Broker or Trigger | `100` | Pending messages per desired replica |
| `autoscaling.eventing.knative.dev/activation-lag-threshold` | Broker or Trigger | `0` | Pending messages required to wake from zero |

For the two lag annotations, a value on the Trigger overrides the Broker value.
The other annotations are Broker-wide because all of its Triggers share the
same Deployment. When several Consumers have backlog, KEDA uses the largest
replica request rather than adding the requests together.

Every generated ScaledObject also includes this safety fallback:

```yaml
spec:
  fallback:
    failureThreshold: 3
    replicas: max(1, min-scale)
    behavior: static
```

The fallback keeps at least one filter Pod running after the NATS scaler
repeatedly fails, including when the filter was already at zero replicas. It
never reduces the Deployment below `min-scale`, and does not replace the
normal `max-scale` or lag settings.

The annotation names and defaults match the Kafka Broker autoscaler, but the
resource mapping does not:

| Question | Kafka Broker | NATS JetStream Broker |
|---|---|---|
| What opts in? | Cluster-wide feature flag, with per-resource overrides | Exact KEDA class annotation on each Broker |
| What does KEDA scale? | A Trigger's internal ConsumerGroup scale target | The Broker's `<broker>-broker-filter` Deployment |
| How many ScaledObjects? | One for each autoscaled ConsumerGroup | One for each opted-in Broker |
| Where is lag configured? | On the Trigger or other Kafka resource | Broker default, optionally overridden by each Trigger |

While idle, this is expected:

```shell
kubectl -n shop get deployment orders-broker-filter
# READY   UP-TO-DATE   AVAILABLE
# 0/0     0            0

kubectl -n shop get scaledobject orders-broker-filter
kubectl -n shop get broker orders
# The Broker remains Ready; its Filter condition reason is ScaledToZero.
```

The recovery path depends on what failed:

| Failure | Who restores delivery | Result |
|---|---|---|
| NATS monitoring endpoint or scaler request fails | KEDA native fallback | The ScaledObject and HPA remain installed and KEDA requests `max(1, min-scale)` replicas |
| KEDA operator or metrics API stops while the filter is at zero | NATS Broker controller | Every 30 seconds it reads each JetStream Consumer over the NATS data connection; backlog above `activation-lag-threshold` causes a scale to `max(1, min-scale)` and an `AutoscalerSafetyWakeup` event |
| KEDA CRD, permissions, or autoscaling configuration is unavailable | NATS Broker controller static fallback | It removes the ScaledObject when possible and repeatedly enforces `max(1, min-scale)` replicas until cleanup succeeds |

For example, if `orders-broker-filter` is at zero and the KEDA operator stops,
publishing an event for `shop/orders` leaves it in JetStream until the Broker
controller observes that Consumer's backlog and starts one filter Pod. The
ScaledObject is preserved so KEDA resumes normal scaling after recovery. If
both KEDA and the NATS Broker controller are stopped, neither component can
wake a zero-replica filter.

Removing the class annotation deletes the ScaledObject and restores the
configured static `filter.replicas` value.

### Filter Environment Variables

These variables set the **broker-wide defaults** for the filter deployment. All triggers in the same broker share these defaults unless they override them with per-trigger annotations (see below).

Deployment template labels and environment variables are additive. The
controller-owned Broker, role, namespace, stream, NATS, metrics, logging,
leader-election, Pod, and container identity values take precedence when a
template uses the same key or environment variable name.

| Variable                    | Description                                                                               | Default                              |
| --------------------------- | ----------------------------------------------------------------------------------------- | ------------------------------------ |
| `NATS_CONFIG`               | NATS connection configuration that takes precedence over `NATS_URL`                       | Set on generated filters             |
| `NATS_URL`                  | Legacy URL-only connection fallback for manually managed filters                          | Required when `NATS_CONFIG` is unset |
| `OIDC_SERVICE_ACCOUNT`      | Reserved namespace delivery identity; empty when no destination requests OIDC             | Set on generated filters             |
| `OIDC_SERVICE_ACCOUNT_UID`  | Expected UID used to reject token requests for a recreated identity and bust token caches | Set on generated filters             |
| `POD_NAME`                  | Pod name for identification                                                               | Required                             |
| `CONTAINER_NAME`            | Container name for identification                                                         | Required                             |
| `BROKER_NAME`               | Broker served by this filter process                                                      | Required                             |
| `BROKER_NAMESPACE`          | Namespace containing that Broker and its Triggers                                         | Required                             |
| `STREAM_NAME`               | JetStream stream owned by that Broker                                                     | Required                             |
| `CONSUMER_FETCH_BATCH_SIZE` | Number of messages to fetch per batch                                                     | `10`                                 |
| `CONSUMER_FETCH_TIMEOUT`    | How long a fetch waits for messages before returning empty                                | `200ms`                              |
| `CONSUMER_MAX_CONCURRENCY`  | Maximum concurrent in-flight HTTP dispatches per trigger                                  | `20`                                 |

### Configuring a Broker with a NatsJetStreamBrokerConfig

To configure a Broker, create a `NatsJetStreamBrokerConfig` resource and
reference it from the Broker's `spec.config`.
Its `spec` covers the JetStream `stream` settings and the `filter` deployment,
whose `env` entries become environment variables on the filter.

```yaml
apiVersion: eventing.knative.dev/v1alpha1
kind: NatsJetStreamBrokerConfig
metadata:
  name: my-broker-config
  namespace: default
spec:
  filter:
    replicas: 2
    env:
      - name: CONSUMER_FETCH_BATCH_SIZE
        value: "50"
      - name: CONSUMER_FETCH_TIMEOUT
        value: "1s"
      - name: CONSUMER_MAX_CONCURRENCY
        value: "40"
  stream:
    replicas: 3
---
apiVersion: eventing.knative.dev/v1
kind: Broker
metadata:
  name: my-broker
  namespace: default
  annotations:
    eventing.knative.dev/broker.class: NatsJetStreamBroker
spec:
  config:
    apiVersion: eventing.knative.dev/v1alpha1
    kind: NatsJetStreamBrokerConfig
    name: my-broker-config
```

`spec.config.namespace` defaults to the Broker's namespace. Knative Eventing
prevents changing `spec.config` after the Broker is created; the referenced
`NatsJetStreamBrokerConfig` itself can be updated.

`filter.labels` and `filter.podLabels` can add custom labels to the Deployment
and Pods. The required `eventing.knative.dev/broker` and
`eventing.knative.dev/role` labels take precedence over conflicting custom
labels so that the Deployment and Service selectors continue to match the Pods.

The controller applies `stream` settings when it creates the JetStream stream
and updates an existing stream in place, instead of recreating it, when they
change. Lowering a limit such as `maxBytes`, `maxMsgs`, or `maxAge` discards the
stored messages beyond the new limit. If JetStream rejects a change, such as a
different `storage` type, the Broker's ingress is marked not ready with the
error.

### Namespace and Cluster Defaults

Cluster operators can share a `NatsJetStreamBrokerConfig` across Brokers and
select a different resource for a particular namespace. The stream and filter
settings live in these CRs, where the same Kubernetes validation applies as for
an explicitly referenced configuration:

```yaml
apiVersion: eventing.knative.dev/v1alpha1
kind: NatsJetStreamBrokerConfig
metadata:
  name: natsjetstream-default
  namespace: knative-eventing
spec:
  stream:
    replicas: 3
  filter:
    replicas: 2
---
apiVersion: eventing.knative.dev/v1alpha1
kind: NatsJetStreamBrokerConfig
metadata:
  name: natsjetstream-default
  namespace: orders
spec:
  stream:
    replicas: 1
  filter:
    replicas: 1
```

Knative Eventing's `knative-eventing/config-br-defaults` ConfigMap selects the
CR references through `brokerClasses.NatsJetStreamBroker`. Its
`default-br-config` key holds the following. `MTChannelBasedBroker` stays the
default class here; keep your existing entries and add the NATS ones next to
them.

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: config-br-defaults
  namespace: knative-eventing
data:
  default-br-config: |
    clusterDefault:
      brokerClass: MTChannelBasedBroker
      apiVersion: v1
      kind: ConfigMap
      name: config-br-default-channel
      namespace: knative-eventing
      brokerClasses:
        NatsJetStreamBroker:
          apiVersion: eventing.knative.dev/v1alpha1
          kind: NatsJetStreamBrokerConfig
          name: natsjetstream-default
          namespace: knative-eventing
    namespaceDefaults:
      orders:
        brokerClasses:
          NatsJetStreamBroker:
            apiVersion: eventing.knative.dev/v1alpha1
            kind: NatsJetStreamBrokerConfig
            name: natsjetstream-default
            namespace: orders
```

A Broker with `eventing.knative.dev/broker.class: NatsJetStreamBroker` can
omit `spec.config`. Knative's webhook fills it from these defaults when the
Broker is created:

| Broker                                                           | Selected configuration                             |
| ---------------------------------------------------------------- | -------------------------------------------------- |
| NATS Broker in `orders`, with no explicit `spec.config`          | `orders/natsjetstream-default`                     |
| NATS Broker in another namespace, with no explicit `spec.config` | `knative-eventing/natsjetstream-default`           |
| NATS Broker with an explicit `spec.config`                       | The explicitly referenced CR                       |
| `MTChannelBasedBroker`, with no explicit `spec.config`           | Its existing `config-br-default-channel` reference |

Changing `config-br-defaults` selects a different reference for new Brokers.
Existing Brokers keep their selected reference. Updating a referenced CR
reconciles the Brokers that use it; deleting it reports `ConfigLoadFailed`
until that CR exists again. Cross-namespace references require
`disallowDifferentNamespaceConfig` to be unset or `false` at both the namespace
and cluster levels.

### Legacy Configuration Compatibility

Existing Brokers can continue using the inline JSON annotation
`natsjetstream.eventing.knative.dev/config` and the
`natsjetstream-broker-config` defaults ConfigMap in the Broker's namespace.
Both formats are deprecated. The controller emits `LegacyConfigDeprecated`
for a non-empty annotation and `LegacyDefaultsConfigDeprecated` when it
successfully reads a non-empty legacy defaults ConfigMap. New configurations
use the CR references described above.

| Broker configuration                                                                                  | Configuration used                                                                                                                          |
| ----------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------- |
| `spec.config` references a `NatsJetStreamBrokerConfig`, explicitly or through Knative defaults        | That resource's entire `spec`; defaults and the legacy annotation are not merged into it                                                    |
| `spec.config` is omitted or references a `v1/ConfigMap`, and the legacy annotation is non-empty       | The annotation's entire JSON configuration; defaults are not merged into it                                                                 |
| `spec.config` is omitted or references a `v1/ConfigMap`, and the legacy annotation is absent or empty | The Broker namespace's `natsjetstream-broker-config` ConfigMap: matching `namespaceDefaults`, then `clusterDefault`, then built-in defaults |
| `spec.config` references another kind or API version                                                  | `ConfigLoadFailed`                                                                                                                          |
| The referenced `NatsJetStreamBrokerConfig` does not exist                                             | `ConfigLoadFailed`                                                                                                                          |
| The legacy annotation contains invalid JSON and no new CR is referenced                               | `ConfigLoadFailed`                                                                                                                          |

Knative's webhook can supply a `v1/ConfigMap` reference even for a
`NatsJetStreamBroker`. The controller does not read NATS settings from that
reference. When it uses broker defaults instead, it emits a
`ConfigMapReferenceIgnored` warning naming the ignored reference and the
`natsjetstream-broker-config` ConfigMap it uses for defaults. This applies to
explicit ConfigMap references as well as webhook defaults.

### Per-Trigger Configuration

Each trigger can override the broker-wide defaults via annotations. This lets individual triggers with different throughput or latency requirements coexist in the same broker without affecting each other.

| Annotation                                            | Description                                                                   | Default                     |
| ----------------------------------------------------- | ----------------------------------------------------------------------------- | --------------------------- |
| `natsjetstream.eventing.knative.dev/fetch-batch-size` | Messages fetched per pull request                                             | `CONSUMER_FETCH_BATCH_SIZE` |
| `natsjetstream.eventing.knative.dev/fetch-timeout`    | Wait time per fetch when no messages arrive (Go duration, e.g. `200ms`, `1s`) | `CONSUMER_FETCH_TIMEOUT`    |
| `natsjetstream.eventing.knative.dev/max-concurrency`  | Maximum concurrent in-flight HTTP dispatches for this trigger                 | `CONSUMER_MAX_CONCURRENCY`  |

```yaml
apiVersion: eventing.knative.dev/v1
kind: Trigger
metadata:
  name: high-throughput-trigger
  annotations:
    natsjetstream.eventing.knative.dev/fetch-batch-size: "100"
    natsjetstream.eventing.knative.dev/fetch-timeout: "1s"
    natsjetstream.eventing.knative.dev/max-concurrency: "50"
spec:
  broker: my-broker
  subscriber:
    ref:
      apiVersion: v1
      kind: Service
      name: analytics-service
```

### Backpressure and Concurrency Model

The filter dispatches messages concurrently using a per-trigger counting semaphore controlled by `max-concurrency`. The semaphore is acquired **before** fetching each message's dispatch goroutine, so when all slots are occupied the fetch loop stalls and new messages remain in the JetStream stream with their AckWait clocks not yet running. This prevents unbounded goroutine growth and avoids the AckWait expiry / duplicate-delivery problem that arises when messages are fetched faster than they can be processed.

Each subscriber request uses `spec.delivery.timeout`, or 30 seconds when unset. A request that times out counts as a retriable failure. The consumer's `AckWait` is the request timeout plus 10 seconds, leaving time to settle the message before JetStream redelivers it. AckWait provides a fallback when the filter stops before acknowledging or rejecting a message. Before forwarding a reply or sending to a dead letter sink, the filter extends AckWait to allow that request to finish.

Slow triggers affect only their own semaphore — they cannot starve or delay other triggers sharing the same filter pod.

### Tuning Guidelines

| Scenario           | Batch Size | Fetch Timeout | Max Concurrency | Use Case                             |
| ------------------ | ---------- | ------------- | --------------- | ------------------------------------ |
| High Throughput    | 50–100     | 1–2s          | 50–100          | Batch processing, analytics          |
| Low Latency        | 1–5        | 100ms         | 10–20           | Real-time notifications              |
| Slow Subscriber    | 5–10       | 200ms         | 2–5             | Rate-limited or expensive downstream |
| Balanced (default) | 10         | 200ms         | 20              | General purpose                      |

The fetch loop caps each pull request to the number of free semaphore slots, so a batch is never larger than the available dispatch capacity. This means `max-concurrency` and `fetch-batch-size` can be tuned independently — there is no requirement for one to be larger than the other.

## Architecture

```
                                    ┌─────────────────────┐
                                    │   Event Producer    │
                                    └──────────┬──────────┘
                                               │
                                               ▼
┌──────────────────────────────────────────────────────────────────────────┐
│                            Broker                                         │
│  ┌─────────────────┐    ┌─────────────────┐    ┌─────────────────────┐   │
│  │     Ingress     │───▶│ JetStream Stream │◀───│       Filter        │   │
│  │  (HTTP Server)  │    │   (Persistence)  │    │ (Consumer Manager)  │   │
│  └─────────────────┘    └─────────────────┘    └─────────┬───────────┘   │
└──────────────────────────────────────────────────────────┼───────────────┘
                                                           │
                         ┌─────────────────────────────────┼─────────────────┐
                         │                                 │                 │
                         ▼                                 ▼                 ▼
              ┌─────────────────┐             ┌─────────────────┐   ┌───────────────┐
              │   Trigger A     │             │   Trigger B     │   │   Trigger C   │
              │ (type=created)  │             │ (type=updated)  │   │ (no filter)   │
              └────────┬────────┘             └────────┬────────┘   └───────┬───────┘
                       │                               │                    │
                       ▼                               ▼                    ▼
              ┌─────────────────┐             ┌─────────────────┐   ┌───────────────┐
              │   Subscriber A  │             │   Subscriber B  │   │  Subscriber C │
              └─────────────────┘             └─────────────────┘   └───────────────┘
```

## Retry Behavior

A subscriber request that exceeds `spec.delivery.timeout` follows the same retry count and backoff as a retriable HTTP error. Its final failed attempt is sent to the dead letter sink if configured, then acknowledged. When `retry` is unset, a timed-out request is not retried, matching other retriable failures.

When a subscriber returns an error or times out:

1. **5xx errors, 404, 408, 409, 429**: Message is redelivered with backoff, as the [Knative Eventing data plane specification](https://github.com/knative/specs/blob/main/specs/eventing/data-plane.md#event-acknowledgement-and-delivery-retry) defines
2. **Other non-2xx responses, such as 400, 403, and 413**: Message is terminated without retrying; if a dead letter sink is configured, the event is sent there first
3. **Network errors**: Message is redelivered with backoff

After all retries are exhausted, if a dead letter sink is configured, the event is sent there before being acknowledged.

## Troubleshooting

### Events not being delivered

1. Check that the trigger filter matches the event attributes
2. Verify the subscriber service is running and accessible
3. Check the filter Pod logs by running the command:

   ```bash
   kubectl logs -l eventing.knative.dev/role=filter -n <namespace>
   ```

### High latency or low throughput

1. Increase `CONSUMER_FETCH_BATCH_SIZE` (or the trigger annotation) to fetch more messages per round-trip
2. Increase `CONSUMER_MAX_CONCURRENCY` (or the trigger annotation) to allow more concurrent dispatches
3. Check NATS server health and connection

### Duplicate message delivery

Delivery is at least once: a subscriber can receive an event again if the filter stops after sending it but before acknowledging it. A timed-out subscriber request may also have been processed before the connection was closed. Subscribers should handle duplicate event IDs safely. If requests frequently time out, review `spec.delivery.timeout` and subscriber latency.

### Events going to dead letter sink

1. Check subscriber logs and response codes: non-retriable responses (see [Retry Behavior](#retry-behavior)) are dead-lettered on the delivery that receives them, without waiting for the remaining retries
2. Verify subscriber endpoint is correct
3. Review retry configuration
