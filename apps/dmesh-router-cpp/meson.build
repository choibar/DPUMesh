project('dmesh-router-cpp', 'c', 'cpp',
  version : '1.0.0',
  license : 'BSD-3',
  default_options : ['buildtype=release', 'cpp_std=c++17', 'warning_level=2'],
  meson_version : '>=0.61.2'
)

cc = meson.get_compiler('c')
fs = import('fs')

add_project_arguments('-DDOCA_ALLOW_EXPERIMENTAL_API', language: ['c', 'cpp'])

transport = meson.project_source_root() / '../../src/transport'
inc_dirs = [include_directories('/opt/mellanox/doca/include/', '../../src/transport/common',
                                '../../src/transport/dpu')]
deps = [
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
]

# `ninja -C src/transport/build` makes these. Linked whole, as they refer to each
# other and the DPA kernels register themselves.
transport_link_args = ['-Wl,--whole-archive']
foreach archive : ['libdmesh_dpu.a', 'peer/libdmesh_peer.a', 'device/dpa_kernel.a']
  transport_link_args += transport / 'build' / archive
endforeach
transport_link_args += '-Wl,--no-whole-archive'

# libnghttp2: the testbed ships the runtime library but no -dev package, so
# fall back to the headers vendored under hpack-h2-bench/c and link the
# versioned SONAME directly (same approach as hpack-h2-bench/c/build.sh and
# linkerd/http/nghttp2/build.rs).
nghttp2_dep = dependency('libnghttp2', required : false)
nghttp2_link_args = []
if nghttp2_dep.found()
  deps += nghttp2_dep
else
  vendored_headers = meson.project_source_root() / '..' / 'hpack-h2-bench' / 'c'
  nghttp2_so = ''
  foreach cand : ['/lib/aarch64-linux-gnu/libnghttp2.so.14',
                  '/usr/lib/aarch64-linux-gnu/libnghttp2.so.14',
                  '/lib/x86_64-linux-gnu/libnghttp2.so.14',
                  '/usr/lib/x86_64-linux-gnu/libnghttp2.so.14']
    if nghttp2_so == '' and fs.exists(cand)
      nghttp2_so = cand
    endif
  endforeach
  if nghttp2_so == '' or not fs.exists(vendored_headers / 'nghttp2' / 'nghttp2.h')
    error('libnghttp2 not found: no pkg-config, no libnghttp2.so.14, or missing vendored headers')
  endif
  message('using vendored nghttp2 headers + ' + nghttp2_so)
  inc_dirs += include_directories('../hpack-h2-bench/c')
  nghttp2_link_args += nghttp2_so
endif

# jemalloc: the profile showed ~28% of cycles in glibc malloc/free from the
# per-request allocation churn. Interpose jemalloc (like the Rust proxy/router
# do via tikv-jemallocator) when present. Disable with -Duse_jemalloc=false.
# --no-as-needed keeps it linked though the program never references its symbols
# directly (it interposes malloc/free); listing it before the implicit libc lets
# its allocator win symbol resolution.
if get_option('use_jemalloc')
  jemalloc_so = ''
  foreach cand : ['/lib/aarch64-linux-gnu/libjemalloc.so.2',
                  '/usr/lib/aarch64-linux-gnu/libjemalloc.so.2',
                  '/lib/x86_64-linux-gnu/libjemalloc.so.2',
                  '/usr/lib/x86_64-linux-gnu/libjemalloc.so.2']
    if jemalloc_so == '' and fs.exists(cand)
      jemalloc_so = cand
    endif
  endforeach
  if jemalloc_so == ''
    warning('use_jemalloc set but libjemalloc.so.2 not found; using system malloc')
  else
    message('interposing jemalloc: ' + jemalloc_so)
    nghttp2_link_args += ['-Wl,--no-as-needed', jemalloc_so, '-Wl,--as-needed']
  endif
endif

executable('dmesh-router-cpp',
  'src/main.cpp',
  'src/router.cpp',
  'src/relay.cpp',
  'src/relay3.cpp',
  dependencies : deps,
  include_directories : inc_dirs,
  link_args : transport_link_args + nghttp2_link_args,
)
