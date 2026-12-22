library_dir = meson.project_source_root() / '../../build/lib'

executable('dpumesh_host', 'dpumesh_host.c',
  dependencies : [
    dependency('threads'),
    meson.get_compiler('c').find_library('dpumesh', dirs : library_dir),
  ],
  include_directories : include_directories('../../../include'),
  c_args : '-D_GNU_SOURCE',
  build_rpath : library_dir,
)
