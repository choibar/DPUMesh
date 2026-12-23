'use strict';
// The package over libdpumesh_stream_loopback.so, which routes the process's
// streams to its own listener. Build the loopback first: integrations/grpc/cpp
// into build/grpc.
const fs = require('node:fs');
const path = require('node:path');

function findLoopback() {
  for (let dir = __dirname; dir !== path.dirname(dir); dir = path.dirname(dir)) {
    const candidate = path.join(dir, 'build', 'grpc', 'libdpumesh_stream_loopback.so');
    if (fs.existsSync(candidate)) return candidate;
  }
  throw new Error('libdpumesh_stream_loopback.so not found');
}
process.env.DPUMESH_STREAM_LIBRARY ||= findLoopback();

module.exports = require('..');
