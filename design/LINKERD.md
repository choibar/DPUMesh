# Linkerd control plane

How the proxy on the DPU gets the cluster's policy. It uses Linkerd's own three services,
identity, destination and policy, and needs no change to them.

A sidecar knows one Pod: its own. This proxy stands in for every Pod of the node, so the
source and the destination differ from flow to flow. The rest of this page is about that
difference.

## What comes from where

| What | Linkerd's side | The proxy's side |
|---|---|---|
| the proxy's certificate | `linkerd-identity`: ServiceAccount token and CSR | unchanged (`LINKERD2_PROXY_IDENTITY_*`); used for mTLS to the control plane |
| outbound policy | policy controller: the destination `<ClusterIP>:<port>` | unchanged outbound stack: HTTPRoute and GRPCRoute, retries, timeouts, circuit breaking, splits, header filters |
| endpoints | `linkerd-dst`: a Service's `<Pod IP>:<port>` | an address that a host process serves is reached over DMA |
| inbound policy | policy controller: the destination **Pod** as `(workload, port)` | asked for each destination, see below |

## Who the source is

There is no handshake between a Pod and the proxy of its own node. The source identity comes
with the flow, and the proxy treats it like the client id of an established TLS connection
(`DmeshTarget`, `linkerd/app/src/dmesh.rs`).

- By default it is the string of `DPUMESH_WORKLOAD`,
  `<service account>.<namespace>.serviceaccount.identity.linkerd.cluster.local`, at most
  63 bytes.
- With `DMESH_PEER_REGISTRATION=1` the proxy builds it from the ServiceAccount and namespace
  that the control plane has verified for the Pod, and ignores what the process claims.

## The destination Pod's policy

A client connects to a Service address. Outbound policy and load balancing pick a Pod, and
that Pod's inbound policy then decides on the request, before it reaches the backend.

- **HTTP: every request** (`linkerd/app/src/dmesh/endpoint_policy.rs`). The policy is that of
  the Pod the request was routed to: route, authorization, filters and the local rate limit.
  A refusal is the inbound proxy's own answer: 403 or gRPC 7, 404 or 5 without a route, 429
  or 8 over the rate. A connection keeps what it found for an endpoint, so the lookup is made
  once per connection and endpoint; whether the client is allowed is checked for every request.
- **Not HTTP: the connection.** It is authorized once, against the Pod behind its destination
  address.
- **Finding the Pod** (`destination_policy.rs`). Routing already names the Pod. For a
  connection, `linkerd-dst` gives the namespace, name and `targetPort` behind the address, and
  the answer follows the Service's endpoints. A destination that cannot be learned is refused;
  one outside the mesh has no inbound policy.
- **Overrides.** `DMESH_INBOUND_WORKLOADS` names an optional file with one
  `<destination IPv4> <policy workload>` per line, used in place of the Pod that was found. It
  is read once, at start.
- **Access log.** One line per request at the same place (`LINKERD2_PROXY_ACCESS_LOG`).

## What Pods and Services need

- The Pod label `linkerd.io/control-plane-ns: linkerd`. The policy controller knows only Pods
  that carry it, including the Pod named in `LINKERD2_PROXY_POLICY_WORKLOAD`.
- The Pod annotation `config.linkerd.io/skip-inbound-ports: <port>`, so that discovery does not
  announce a proxy inside the Pod on that port.
- The server serves `<Pod IP>:<port>`. With `DPUMESH_PORT` the host library finds the Pod IP
  itself.
- The source identity is what a `MeshTLSAuthentication` matches.

## Limits

- A server whose protocol is detected (a `Server` without `proxyProtocol`) lets a connection
  that is not HTTP pass if an HTTP route would allow the client. Give such a server a TCP
  authorization as well.
- The proxy must reach the control plane's Services. How is up to the deployment.
