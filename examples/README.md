# Examples

Each program uses the host library over a running DPUMesh proxy. Services are
named by `<host>:<port>` targets that resolve through DNS
([naming](../design/API.md#naming)); a server process sets `DPUMESH_SERVICE`
to its target, a client leaves it unset. `.env.example` at the repository
root lists every variable; see [configuration](../design/HOST.md#configuration).

## Native C

`native/hello_dpumesh_server.c` accepts one stream at a time and echoes it;
`native/hello_dpumesh.c` sends one message and prints the reply.

```sh
make examples
DPUMESH_SERVICE=hello-dpumesh:9095 build/bin/hello_dpumesh_server
build/bin/hello_dpumesh hello-dpumesh:9095 hello      # another configured process
```

## POSIX preload

Under `LD_PRELOAD` the shim carries an ordinary socket program's connections to
the targets in `DPUMESH_TARGETS` over the transport; a server also sets
`DPUMESH_PORT` to its listening port. The proxy opens connections to a server
for HTTP/2 only, so both ends speak it:

```sh
LD_PRELOAD=build/lib/libdpumesh_preload.so DPUMESH_SERVICE=hello-dpumesh:9095 DPUMESH_PORT=9095 nghttpd --no-tls 9095
LD_PRELOAD=build/lib/libdpumesh_preload.so DPUMESH_TARGETS=hello-dpumesh:9095 h2load -n1000 http://<service-ip>:9095/
```

`preload/tcp_client.c` is plain TCP and compares every reply. Its server is
`preload/tcp_echo.c` over kernel TCP, and over the transport the DPU's echo program (`DMESH_MODE=echo dpumesh_dpu`,
[bench/dma_bench](../bench/dma_bench)):

```sh
printf 'RUN 100 64 1\nQUIT\n' | LD_PRELOAD=build/lib/libdpumesh_preload.so DPUMESH_TARGETS=hello-dpumesh:9095 build/bin/tcp_client <service-ip> 9095
```

## C++ gRPC

`grpc/hello_grpc_server.cc` attaches an ordinary generated service to the
runtime; `grpc/hello_grpc_client.cc` calls it. Both build with the
[C++ adapter](../integrations/grpc/cpp/README.md) and run from `build/grpc/examples/grpc`.

## Go gRPC

`integrations/grpc/go/cmd/echo-server` and `cmd/echo-client` run the gRPC
health RPC over `net.Conn`. The server serves its `DPUMESH_SERVICE` target;
the client dials `DPUMESH_SERVICE_IP:DPUMESH_SERVICE_PORT`. See the
[Go adapter](../integrations/grpc/go/README.md).
