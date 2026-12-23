# dpacc compiles the kernels and generates the stub that registers them as the
# DPA application DPU_mesh_dpa_app.
custom_target('dpa_kernel',
  input : ['forward_kernel.c', 'reverse_kernel.c',
           '../peer/device/peer_runtime.c', '../peer/device/peer_write_imm_dpa.c'],
  output : 'dpa_kernel.a',
  depend_files : files('../common/shared_memory.h',
                       '../dpu/dpa_abi.h',
                       '../peer/peer_dpa_abi.h',
                       '../peer/peer_config.h',
                       '../peer/peer_write_imm_dpa.h',
                       '../peer/peer_write_protocol.h',
                       '../peer/device/peer_write_imm_dpa_internal.h'),
  command : [meson.project_source_root() / 'build-dpacc.sh', '@OUTPUT@',
             dependency('doca-dpa').get_variable(pkgconfig : 'libdir'), '@INPUT@'],
  build_by_default : true,
)
