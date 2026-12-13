# Kubernetes manifests

A kustomize base for `payd` and `pspgw`: for each a Deployment with two instances, a Service, a ConfigMap and a PodDisruptionBudget.

```
kubectl kustomize deploy/k8s        # render
make k8s-validate                   # render and check against the API schemas
```

**These manifests have not run on a cluster.** They are checked against the Kubernetes API schemas, nothing more.

## What the cluster must already provide

- **Kafka**, reachable as `kafka:9092` (change `PAYD_KAFKA_BROKERS` and `PSPGW_KAFKA_BROKERS` in the two `.env` files), with the topics `psp.events.v1`, `psp.events.v1.dlt` and `payments.events.v1`. No service creates a topic.
- **PostgreSQL**, with an empty database and a user that may create schemas in it. `payd` applies its own migrations at start.
- **The two Secrets** `payd-secrets` and `pspgw-secrets` in the namespace `payments`. `secrets.example.yaml` lists their keys. It is a template with placeholders and is not part of the base; real values come from a secret store.
- **Images.** The manifests name the images Compose builds (`payments-stack-payd:dev`, `payments-stack-pspgw:dev`). An overlay sets the registry and the version; `kustomization.yaml` shows how.
- **A way in.** There is no Ingress here. Clients must reach `payd:8080`, and each provider must reach `pspgw:8081/webhooks/<provider>` over TLS.
- **Provider addresses.** `PSPGW_ALPHA_URL` and `PSPGW_BRAVO_URL` in `pspgw.env` are placeholders. `pspsim`, the fake providers, is a test tool and has no manifest.

## What the manifests decide

- Pods run as user 65532, with a read-only root filesystem, no capabilities, no privilege escalation and the default seccomp profile. Neither service writes a file.
- Liveness is `/healthz` (the process alone). Readiness is `/readyz` (the dependencies). A dependency that is down takes a pod out of its Service and does not restart it.
- `terminationGracePeriodSeconds` is longer than each service's shutdown timeout, so a call to a provider that is in flight can finish.
- A rolling update starts a new pod before it stops an old one, and a node drain may take one pod of each service at a time.
- A changed setting in `payd.env` or `pspgw.env` changes the name of the generated ConfigMap, and that rolls the pods.
- The pods carry `prometheus.io/*` annotations. They work with a Prometheus that discovers pods by annotation; with the Prometheus Operator, add a PodMonitor instead.

## Known weak point

The gateway's readiness checks Kafka, and one Service carries both of its ports. While Kafka is down every gateway pod is unready, so the Service has no endpoints for the gRPC port either, although starting a payment at a provider needs no Kafka. `payd` then cannot reach the gateway and, after a few tries, fails the payments that are started with `provider_unavailable`. No money moves, but payments fail that need not. A second Service for the gRPC port with `publishNotReadyAddresses: true` would avoid it; it is left out because nothing here has run on a cluster to show that it behaves.
