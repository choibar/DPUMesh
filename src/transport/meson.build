project('dpumesh-transport', 'c',
  version : '1.0.0',
  license : 'BSD-3',
  default_options : ['buildtype=debugoptimized', 'c_std=gnu11', 'warning_level=2'],
  meson_version : '>=0.61.2'
)

# The DPU side of the DOCA transport, as three static archives. The Rust proxy
# (linkerd2-proxy/linkerd/doca), apps/dma_bench and apps/dmesh-router-cpp link
# them, whole: dpu and peer use each other.
#
#   libdmesh_dpu.a         sessions, dispatcher, workers and their copies (dpu/),
#                          identity, topology and registrations (control/)
#   peer/libdmesh_peer.a   the flows between nodes (peer/)
#   device/dpa_kernel.a    the DPA kernels (device/, peer/device/), from dpacc
#
# The host side (host/) is part of the host library: see the root Makefile.
add_project_arguments('-DDOCA_ALLOW_EXPERIMENTAL_API', language : 'c')

# Sources include headers of every directory by their bare name.
inc_dirs = include_directories('/opt/mellanox/doca/include/', 'common', 'control', 'dpu', 'peer')

deps = [
  dependency('threads'),
  dependency('doca-common'),
  dependency('doca-comch'),
  dependency('doca-dpa'),
  dependency('libflexio'),
  dependency('libcrypto'),
  dependency('libssl'),
]

subdir('device')
subdir('peer')

dmesh_dpu = static_library('dmesh_dpu',
  'common/doca_util.c',
  'control/local_control_session.c',
  'control/peer_authority.c',
  'control/peer_identity.c',
  'control/peer_topology.c',
  'dpu/dispatcher.c',
  'dpu/dpa_runtime.c',
  'dpu/dpa_thread.c',
  'dpu/flow_balance.c',
  'dpu/forward.c',
  'dpu/forward_pod.c',
  'dpu/listeners.c',
  'dpu/mailbox.c',
  'dpu/placement.c',
  'dpu/reverse.c',
  'dpu/session.c',
  'dpu/worker.c',
  dependencies : deps,
  include_directories : inc_dirs,
  c_args : '-D_GNU_SOURCE',
)
