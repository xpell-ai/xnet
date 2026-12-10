import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { createServer } from 'node:http';
import { setTimeout as sleep } from 'node:timers/promises';
import test from 'node:test';
import { wsGetConnections } from '@xpell/node';
import { createXNetClient } from '@xpell/xnet/client';
import { createXNetWormholesHost, SQLiteXNetStore } from '@xpell/xnet/server';
import { fixture, TYPE } from './fixtures.mjs';

async function until(fn) {
  const deadline = performance.now() + 5000;
  while (performance.now() < deadline) {
    if (fn()) return;
    await sleep(5);
  }
  assert.fail('XNet scheduling deadline elapsed');
}

test('mailbox notifications share committed work and isolate database, instance and claim key', t => {
  const f = fixture(t);
  const other = fixture(t);
  const connect = options => {
    const store = new SQLiteXNetStore(options);
    store.open();
    f.stores.push(store);
    return store;
  };
  const writer = connect(f.options);
  const registration = f.register();
  const events = [];
  const unsubscribe = f.store.onSchedulingChange(addresses => {
    events.push({ addresses, pending: f.store.hasPending(f.receivers[0], registration._id) });
  });
  let unrelated = 0;
  for (const options of [
    { ...f.options, _db_path: other.options._db_path },
    { ...f.options, _instance_id: randomUUID() },
    { ...f.options, _claim_key: Buffer.alloc(32, 7) },
  ]) connect(options).onSchedulingChange(() => unrelated++);

  let inserts = 0;
  f.fault = point => {
    if (point === 'accept.after-delivery' && ++inserts === 2) throw new Error('synthetic rollback');
  };
  const batch = [f.intent('first'), f.intent('second')];
  assert.throws(() => writer.acceptBatch(f.senders[0], batch), error => error._code === 'E_XNET_STORE_UNAVAILABLE');
  assert.deepEqual(events, []);
  assert.equal(f.store.hasPending(f.receivers[0], registration._id), false);
  f.fault = undefined;
  writer.acceptBatch(f.senders[0], batch);
  assert.deepEqual(events, [{ addresses: [f.addresses[0], f.addresses[0]], pending: true }]);
  assert.equal(unrelated, 0);

  unsubscribe();
  unsubscribe();
  let closed = 0;
  const stale = writer.onSchedulingChange(() => closed++);
  writer.close();
  writer.open();
  const active = writer.onSchedulingChange(() => closed++);
  stale();
  f.store.accept(f.senders[0], f.intent('after-reopen'));
  assert.equal(closed, 1);
  assert.equal(events.length, 1);
  assert.equal(unrelated, 0);
  active();
});

test('delivery, lost hint and ACK, retry and expiry progress without engine frames', { timeout: 15_000 }, async t => {
  // Run fixture deletion after the host that owns the reopened mailbox stops.
  const cleanup = [];
  const f = fixture({ after: callback => cleanup.push(callback) }, { _ttl_ms: 15_000, _claim_lease_ms: 5000 });
  f.store.close();
  const store = new SQLiteXNetStore({ ...f.options, _clock: Date.now });
  const writer = new SQLiteXNetStore({ ...f.options, _clock: Date.now });
  f.stores.push(writer);
  const server = createServer();
  const host = createXNetWormholesHost({ _store: store, _hint_interval_ms: 25,
    _verify_credential: token => token === 'fixture' ? { _principal: f.receivers[0], _expires_at: Date.now() + 60_000 } : undefined });
  const calls = new Map();
  const receipts = new Map();
  let client;
  t.after(async () => {
    client?.stop();
    await host.stop();
    await new Promise(resolve => server.close(resolve));
    for (const callback of cleanup) callback();
  });
  await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
  await host.start(server);
  writer.open();
  client = createXNetClient({ _url: `ws://127.0.0.1:${server.address().port}/wh/v2`,
    _address: f.addresses[0], _credential: () => 'fixture',
    _handlers: { [TYPE]: { _module: 'fixture', _op: 'handle' } },
    _reconnect_base_ms: 10, _call_timeout_ms: 40, _max_drain: 1,
    _execute: ({ _params: { envelope } }) => {
      const id = envelope._message_id;
      calls.set(id, (calls.get(id) ?? 0) + 1);
      if (envelope._event_id === 'retry' && calls.get(id) === 1) return { _ok: true, _result: { _outcome: 'retryable_failure' } };
      if (!receipts.has(id)) {
        receipts.set(id, { _id: randomUUID(), _message_id: id, _tenant_id: envelope._tenant_id,
          _endpoint_id: envelope._destination._endpoint_id, _idempotency_key: envelope._idempotency_key,
          _processed_at: Date.now(), _outcome: 'processed' });
      }
      return { _ok: true, _result: receipts.get(id) };
    },
  });
  await client.start();
  assert.equal(client.get_readiness()._status, 'idle');
  // Start with an idle endpoint and no frame pump. A second handle must wake it.
  await sleep(40);
  const direct = writer.accept(f.senders[0], f.intent('direct', { ttl_ms: 2500 }));
  await until(() => store.getStatus(f.senders[0], direct._message_id)._state === 'processed');
  assert.equal(calls.get(direct._message_id), 1);
  await until(() => client.get_readiness()._status === 'idle');
  await sleep(45); // Let the previous bounded repeat-hint check find the queue empty.
  const [{ _ws: socket }] = wsGetConnections();
  const send = socket.send.bind(socket);
  let droppedHint = false;
  let droppedAck = false;
  socket.send = (data, ...args) => {
    const envelope = JSON.parse(data);
    if (!droppedHint && envelope._kind === 'EVT' && envelope._payload?._name === 'xnet.available') {
      droppedHint = true;
      return;
    }
    if (!droppedAck && envelope._kind === 'RES' && envelope._payload?._result?._state === 'processed') {
      droppedAck = true;
      return;
    }
    return send(data, ...args);
  };
  const batch = writer.acceptBatch(f.senders[0], [f.intent('loss'), f.intent('retry'), f.intent('backlog')]);
  await until(() => batch.every(({ _message_id }) => store.getStatus(f.senders[0], _message_id)._state === 'processed'));
  assert.equal(droppedHint, true);
  assert.equal(droppedAck, true);
  assert.equal(receipts.size, 4);
  assert.deepEqual(batch.map(m => calls.get(m._message_id)), [1, 2, 1]);

  const expiring = store.accept(f.senders[1], f.intent('expiry', { ttl_ms: 40 }));
  await until(() => store.getStatus(f.senders[1], expiring._message_id)._state === 'expired');
  await until(() => client.get_readiness()._status === 'idle');
  // Deliver the only hint for a second message while the empty receive response is in flight.
  let heldEmpty;
  let next;
  let forwarded = false;
  let sendEmpty;
  let releaseTimer;
  t.after(() => clearTimeout(releaseTimer));
  socket.send = (data, ...args) => {
    const envelope = JSON.parse(data);
    if (!heldEmpty && envelope._kind === 'RES' && envelope._payload?._result?._empty) {
      heldEmpty = true;
      next = store.accept(f.senders[0], f.intent('during-empty'));
      sendEmpty = () => send(data, ...args);
      return;
    }
    if (heldEmpty && envelope._kind === 'EVT' && envelope._payload?._name === 'xnet.available') {
      if (forwarded) return;
      forwarded = true;
      const result = send(data, ...args);
      releaseTimer = setTimeout(sendEmpty, 10);
      return result;
    }
    return send(data, ...args);
  };
  store.accept(f.senders[0], f.intent('trigger-empty'));
  await until(() => next && store.getStatus(f.senders[0], next._message_id)._state === 'processed');
  assert.equal(forwarded, true);
  assert.equal(calls.get(next._message_id), 1);
  const registration = client.get_registration();
  socket.terminate();
  const offline = store.accept(f.senders[0], f.intent('reconnect'));
  await until(() => client.get_registration()?._owner_epoch > registration._owner_epoch);
  await until(() => store.getStatus(f.senders[0], offline._message_id)._state === 'processed');
  assert.equal(calls.get(offline._message_id), 1);
  client.stop();
  assert.equal(client.get_readiness()._status, 'stopped');
});
