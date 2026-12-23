#ifndef DPUMESH_GRPC_DMESH_STREAM_INTERNAL_H
#define DPUMESH_GRPC_DMESH_STREAM_INTERNAL_H

#include <cstddef>
#include <memory>

#include "dmesh_api_ops.h"
#include "dpumesh_stream.h"

namespace dpumesh::grpc {

// dms_runtime_open() over the caller's native operations.
dms_runtime* OpenStreamRuntime(std::unique_ptr<DmeshApiOps> ops, char* err,
                               size_t err_len);

}  // namespace dpumesh::grpc

#endif  // DPUMESH_GRPC_DMESH_STREAM_INTERNAL_H
