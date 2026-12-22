// dms_runtime_open() over the native library, apart from dmesh_stream.cc so
// tests can link the stream ABI against other operations.
#include "dmesh_stream_internal.h"

extern "C" dms_runtime* dms_runtime_open(char* err, size_t err_len) {
  return dpumesh::grpc::OpenStreamRuntime(
      dpumesh::grpc::MakeNativeDmeshApiOps(), err, err_len);
}
