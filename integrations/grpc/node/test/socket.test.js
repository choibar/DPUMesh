'use strict';
// DpumeshSocket pairs over the loopback, below HTTP/2: HTTP/2 flow control
// keeps a gRPC connection's input drained, so only a paused raw reader drives
// the receive credit hold and its resume.
const assert = require('node:assert/strict');
const { spawnSync } = require('node:child_process');
const crypto = require('node:crypto');
const { test } = require('node:test');

const dpumesh = require('./loopback');

async function pair() {
  let accepted;
  const arrived = new Promise((resolve) => { accepted = resolve; });
  const listener = dpumesh.listen((socket) => accepted(socket));
  try {
    const client = await dpumesh.connect('raw.test:1');
    const server = await arrived;
    return { client, server };
  } finally {
    listener.close();
  }
}

function readAll(socket) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    socket.on('data', (chunk) => chunks.push(chunk));
    socket.on('end', () => resolve(Buffer.concat(chunks)));
    socket.on('error', reject);
  });
}

test('a paused reader holds credit, then receives every byte', async () => {
  const { client, server } = await pair();
  const payload = crypto.randomBytes(8 << 20);
  server.pause();
  let written = false;
  client.end(payload, () => { written = true; });
  await new Promise((resolve) => setTimeout(resolve, 300));
  assert.equal(written, false, 'the writer finished although the reader held its credit');
  const received = readAll(server);
  server.resume();
  assert.ok(payload.equals(await received));
  server.destroy();
});

test('end discards the bytes still arriving', async () => {
  const { client, server } = await pair();
  const serverRead = readAll(server);
  client.once('data', () => {
    client.pause();
    client.end();
  });
  server.end(crypto.randomBytes(3 << 20));
  await serverRead;
  const clientRead = readAll(client);
  client.resume();
  assert.ok((await clientRead).length < 3 << 20);
});

test('destroy resets the local side and ends the peer', async () => {
  const { client, server } = await pair();
  const ended = readAll(server);
  client.destroy(new Error('reset'));
  await assert.rejects(new Promise((resolve, reject) => {
    client.on('error', reject);
    client.on('close', () => reject(new Error('closed')));
  }));
  assert.equal((await ended).length, 0);
  server.destroy();
});

test('unreferenced sockets let the process exit', () => {
  // The pair stays open with its listener closed; only unref() lets the
  // event loop drain.
  const script = `
    const dpumesh = require(${JSON.stringify(require.resolve('./loopback'))});
    let accepted;
    const arrived = new Promise((resolve) => { accepted = resolve; });
    const listener = dpumesh.listen((socket) => accepted(socket));
    dpumesh.connect('raw.test:1').then(async (client) => {
      const server = await arrived;
      listener.close();
      client.unref();
      server.unref();
    });`;
  const child = spawnSync(process.execPath, ['-e', script], { env: process.env, timeout: 10000 });
  assert.equal(child.error, undefined, 'the process did not exit');
  assert.equal(child.status, 0, child.stderr.toString());
});
