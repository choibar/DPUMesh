#ifndef DPUMESH_STREAM_BINDING_H
#define DPUMESH_STREAM_BINDING_H

// What the C++ bindings of other runtimes share: the stream C ABI, opened with
// dlopen so that a process needs no DPUMesh library until it uses DPUMesh, and
// a stream handle that several threads use.

#include <dlfcn.h>

#include <cstdlib>
#include <mutex>
#include <string>
#include <utility>

#include "dpumesh_stream.h"

namespace dpumesh {

// Every dms_* function; each member is that function without the prefix.
#define DPUMESH_STREAM_FUNCTIONS(X) \
  X(abi_version)                    \
  X(runtime_open)                   \
  X(runtime_close)                  \
  X(runtime_post_max)               \
  X(connect)                        \
  X(listen)                         \
  X(stream_bind)                    \
  X(stream_write)                   \
  X(stream_post)                    \
  X(stream_resume)                  \
  X(stream_close)                   \
  X(stream_abort)

struct StreamApi {
#define DPUMESH_DECLARE(name) decltype(&dms_##name) name = nullptr;
  DPUMESH_STREAM_FUNCTIONS(DPUMESH_DECLARE)
#undef DPUMESH_DECLARE

  // Loads the library DPUMESH_STREAM_LIBRARY names, such as the in-process
  // loopback the tests use, or libdpumesh_stream.so, unless it is loaded. On
  // failure returns false and writes a message to `error`.
  bool Load(std::string* error) {
    if (abi_version != nullptr) return true;
    const char* path = std::getenv("DPUMESH_STREAM_LIBRARY");
    if (path == nullptr || *path == '\0') path = "libdpumesh_stream.so";
    void* const library = dlopen(path, RTLD_NOW | RTLD_LOCAL);
    if (library == nullptr) {
      *error = "cannot load the DPUMesh stream library: ";
      *error += dlerror();
      return false;
    }
    StreamApi api;
#define DPUMESH_RESOLVE(name)                                             \
  api.name =                                                              \
      reinterpret_cast<decltype(api.name)>(dlsym(library, "dms_" #name)); \
  if (api.name == nullptr) {                                              \
    *error = "the DPUMesh stream library lacks dms_" #name;               \
    return false;                                                         \
  }
    DPUMESH_STREAM_FUNCTIONS(DPUMESH_RESOLVE)
#undef DPUMESH_RESOLVE
    if (api.abi_version() != DMS_ABI_VERSION) {
      *error = "the DPUMesh stream library has another ABI version";
      return false;
    }
    *this = api;
    return true;
  }
};

#undef DPUMESH_STREAM_FUNCTIONS

// A stream's handle. Any thread may end the stream; only the first one does.
class SharedStream {
 public:
  explicit SharedStream(dms_stream* handle) : handle_(handle) {}

  // Calls `use` with the handle unless the stream has ended.
  template <typename Use>
  void With(Use use) {
    std::lock_guard<std::mutex> lock(mu_);
    if (handle_ != nullptr) use(handle_);
  }

  // Ends the stream with StreamApi's stream_close or stream_abort.
  void End(void (*end)(dms_stream*)) {
    dms_stream* handle;
    {
      std::lock_guard<std::mutex> lock(mu_);
      handle = std::exchange(handle_, nullptr);
    }
    if (handle != nullptr) end(handle);
  }

 private:
  std::mutex mu_;
  dms_stream* handle_;
};

}  // namespace dpumesh

#endif  // DPUMESH_STREAM_BINDING_H
