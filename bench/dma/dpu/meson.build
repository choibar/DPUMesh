transport = meson.project_source_root() / '../../src/transport'

# Linked whole: the archives refer to each other, and the DPA kernels register
# themselves.
transport_link_args = ['-Wl,--whole-archive']
foreach archive : ['libdmesh_dpu.a', 'peer/libdmesh_peer.a', 'device/dpa_kernel.a']
  transport_link_args += transport / 'build' / archive
endforeach
transport_link_args += '-Wl,--no-whole-archive'

executable('dpumesh_dpu', 'dpumesh_dpu.c',
  dependencies : [
    dependency('threads'),
    dependency('doca-common'),
    dependency('doca-comch'),
    dependency('doca-dpa'),
    dependency('libflexio'),
    dependency('doca-rdma'),
    dependency('doca-verbs'),
    dependency('libibverbs'),
    dependency('librdmacm'),
    dependency('libcrypto'),
    dependency('libssl'),
  ],
  include_directories : include_directories('/opt/mellanox/doca/include/',
                                            '../../../src/transport/common',
                                            '../../../src/transport/dpu'),
  c_args : ['-DDOCA_ALLOW_EXPERIMENTAL_API', '-D_GNU_SOURCE'],
  link_args : transport_link_args,
)
