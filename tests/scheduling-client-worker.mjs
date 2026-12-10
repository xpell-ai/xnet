import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { createXNetClient } from '@xpell/xnet/client';
import { TYPE } from './fixtures.mjs';

const { url, address, backoff } = JSON.parse(process.argv[2]);
const client = createXNetClient({
  _url: url, _address: address, _credential: () => 'fixture',
  _handlers: { [TYPE]: { _module: 'fixture', _op: 'handle' } },
  _reconnect_base_ms: backoff, _reconnect_max_ms: backoff,
  _execute: ({ _params: { envelope } }) => ({ _ok: true, _result: {
    _id: randomUUID(), _message_id: envelope._message_id, _tenant_id: envelope._tenant_id,
    _endpoint_id: envelope._destination._endpoint_id, _idempotency_key: envelope._idempotency_key,
    _processed_at: Date.now(), _outcome: 'processed',
  } }),
});
process.once('SIGTERM', () => {
  client.stop();
  assert.equal(client.get_readiness()._status, 'stopped');
  console.log('CLIENT_STOPPED');
});
await client.start();
assert.equal(client.get_readiness()._ready, true);
console.log('CLIENT_READY');
if (backoff === 30_000) {
  // Observe backoff without a referenced test handle keeping the worker alive.
  const observe = setInterval(() => {
    if (client.get_readiness()._status !== 'reconnect_wait') return;
    clearInterval(observe);
    console.log('RECONNECT_WAIT');
  }, 5);
  observe.unref();
}
