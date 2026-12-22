'use strict';
// A grpc-js server over the loopback. grpc-js has no client transport hook, so
// the client speaks gRPC over node:http2 on a DPUMesh socket.
const assert = require('node:assert/strict');
const crypto = require('node:crypto');
const http2 = require('node:http2');
const path = require('node:path');
const { test, before, after } = require('node:test');

const grpc = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');
const dpumesh = require('./loopback');

const definition = protoLoader.loadSync(path.join(__dirname, '../../testing/echo.proto'), {
  longs: Number, defaults: true,
});
const echo = definition['dpumesh.test.Echo'];

let server;
let serving;

before(() => {
  server = new grpc.Server({
    'grpc.max_receive_message_length': -1,
    'grpc.max_send_message_length': -1,
  });
  server.addService(echo, {
    Unary: (call, callback) => callback(null, call.request),
    Source: (call) => {
      for (let i = 0; i < call.request.count; i += 1) {
        call.write({ data: call.request.data, count: i });
      }
      call.end();
    },
    Sleep: (call, callback) => {
      const timer = setTimeout(() => callback(null, call.request), call.request.delayMs);
      call.on('cancelled', () => clearTimeout(timer));
    },
  });
  serving = dpumesh.serve(server, grpc.ServerCredentials.createInsecure());
});

after(() => {
  serving.close();
  server.forceShutdown();
});

// One HTTP/2 session over one DPUMesh stream.
async function session() {
  const socket = await dpumesh.connect('echo.test:50051');
  return http2.connect('http://echo.test:50051', { createConnection: () => socket });
}

function frame(message) {
  const header = Buffer.alloc(5);
  header.writeUInt32BE(message.length, 1);
  return Buffer.concat([header, message]);
}

// Sends one request message and collects the response messages and status.
function call(client, method, request, headers = {}) {
  const spec = echo[method];
  return new Promise((resolve, reject) => {
    const stream = client.request({
      ':method': 'POST',
      ':path': spec.path,
      'content-type': 'application/grpc',
      te: 'trailers',
      ...headers,
    });
    const chunks = [];
    let status = null;
    // A trailers-only response carries its status in the headers.
    stream.on('response', (response) => {
      if ('grpc-status' in response) status = Number(response['grpc-status']);
    });
    stream.on('trailers', (trailers) => { status = Number(trailers['grpc-status']); });
    stream.on('data', (chunk) => chunks.push(chunk));
    stream.on('error', reject);
    stream.on('end', () => {
      const body = Buffer.concat(chunks);
      const messages = [];
      for (let offset = 0; offset < body.length;) {
        const start = offset + 5;
        offset = start + body.readUInt32BE(offset + 1);
        messages.push(spec.responseDeserialize(body.subarray(start, offset)));
      }
      resolve({ status, messages });
    });
    stream.end(frame(spec.requestSerialize(request)));
  });
}

test('unary echoes across sizes', async () => {
  const client = await session();
  for (const size of [0, 1, 8063, 8064, 8065, 65536, 1 << 20, 4 << 20]) {
    const data = crypto.randomBytes(size);
    const { status, messages } = await call(client, 'Unary', { data });
    assert.equal(status, 0);
    assert.equal(messages.length, 1);
    assert.ok(data.equals(messages[0].data), `size ${size}`);
  }
  client.close();
});

test('server streaming delivers 16 MiB in order', async () => {
  const client = await session();
  const data = crypto.randomBytes(256 * 1024);
  const { status, messages } = await call(client, 'Source', { data, count: 64 });
  assert.equal(status, 0);
  assert.equal(messages.length, 64);
  messages.forEach((message, i) => {
    assert.equal(message.count, i);
    assert.ok(data.equals(message.data));
  });
  client.close();
});

test('concurrent calls share one connection', async () => {
  const client = await session();
  await Promise.all(Array.from({ length: 64 }, async (_, i) => {
    for (let j = 0; j < 20; j += 1) {
      const data = crypto.randomBytes(64 + i);
      const { status, messages } = await call(client, 'Unary', { data });
      assert.equal(status, 0);
      assert.ok(data.equals(messages[0].data));
    }
  }));
  client.close();
});

test('deadline ends the call and the connection stays usable', async () => {
  const client = await session();
  const late = await call(client, 'Sleep', { delayMs: 5000 }, { 'grpc-timeout': '100m' });
  assert.equal(late.status, grpc.status.DEADLINE_EXCEEDED);
  const data = crypto.randomBytes(100);
  const { status, messages } = await call(client, 'Unary', { data });
  assert.equal(status, 0);
  assert.ok(data.equals(messages[0].data));
  client.close();
});

test('many connections open and close', async () => {
  for (let i = 0; i < 20; i += 1) {
    const client = await session();
    const data = crypto.randomBytes(1000);
    const { status, messages } = await call(client, 'Unary', { data });
    assert.equal(status, 0);
    assert.ok(data.equals(messages[0].data));
    await new Promise((resolve) => client.close(resolve));
  }
});
