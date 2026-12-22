project('dma-bench', 'c',
  version : '1.0.0',
  license : 'BSD-3',
  default_options : ['buildtype=debugoptimized'],
  meson_version : '>=0.61.2'
)

# The DMA benchmark's two programs. The building machine's CPU picks one
# (aarch64 = the DPU) unless -Dside=host|dpu says otherwise:
#   dpumesh_host  over the host library, which `make lib` at the root builds
#   dpumesh_dpu   over the DPU library, which `ninja -C src/transport/build` builds
side = get_option('side')
if side == 'auto'
  side = host_machine.cpu_family() == 'aarch64' ? 'dpu' : 'host'
endif

if side == 'dpu'
  subdir('dpu')
else
  subdir('host')
endif
