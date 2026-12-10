import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { mkdir } from 'node:fs/promises';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { Worker } from 'node:worker_threads';
import test from 'node:test';
import { XNode } from '@xpell/node';
import { createXNetClient } from '@xpell/xnet/client';
import { createXNetWormholesHost, SQLiteXNetStore } from '@xpell/xnet/server';
import { fixture, TYPE } from './fixtures.mjs';

async function commitInWorker(workerData) {
  const worker = new Worker(new URL('./worker.mjs', import.meta.url), { workerData });
  try {
    const [{ ready }] = await once(worker, 'message');
    assert.equal(ready, true);
    const completion = Promise.all([once(worker, 'message'), once(worker, 'exit')]);
    worker.postMessage('go');
    const [[{ result, error }], [code]] = await completion;
    assert.equal(error, undefined);
    assert.equal(code, 0);
    return result;
  } finally {
    await worker.terminate();
  }
}

test('an idle host delivers direct and batch commits from a SQLite writer worker', { timeout: 15_000 }, async t => {
  const ttl = 3500;
  const cleanup = [];
  const f = fixture({ after: callback => cleanup.push(callback) },
    { _ttl_ms: ttl, _claim_lease_ms: 5000, _registration_lease_ms: 60_000 });
  f.store.close();
  const { _clock, _fault, ...options } = f.options;
  const store = new SQLiteXNetStore({ ...options, _clock: Date.now });
  const host = createXNetWormholesHost({ _store: store,
    _verify_credential: token => token === 'fixture'
      ? { _principal: f.receivers[0], _expires_at: Date.now() + 60_000 } : undefined });
  const node = new XNode();
  const receipts = new Map();
  let effects = 0;
  let client;
  t.after(async () => {
    client?.stop();
    await host.stop();
    await node.stop();
    for (const callback of cleanup) callback();
  });

  const apps = join(f.dir, 'apps');
  await mkdir(apps);
  const nodeOptions = host.nodeOptions();
  await node.start({ ...nodeOptions, _host: '127.0.0.1', _port: 0, _system_xapps_path: apps,
    _work_folder: join(f.dir, 'work'), _web_settings: { ...nodeOptions._web_settings, 'enable-ssl': false } });
  const server = node._web_server._web_server;
  await host.start(server);
  client = createXNetClient({
    _url: `ws://127.0.0.1:${server.address().port}/wh/v2`, _address: f.addresses[0],
    _credential: () => 'fixture', _handlers: { [TYPE]: { _module: 'fixture', _op: 'handle' } },
    _execute: ({ _params: { envelope } }) => {
      const id = envelope._message_id;
      effects++;
      const receipt = { _id: randomUUID(), _message_id: id, _tenant_id: envelope._tenant_id,
        _endpoint_id: envelope._destination._endpoint_id, _idempotency_key: envelope._idempotency_key,
        _processed_at: Date.now(), _outcome: 'processed' };
      receipts.set(id, receipt);
      return { _ok: true, _result: receipt };
    },
  });
  await client.start();

  const principal = f.senders[0];
  async function assertAcknowledged(accepted) {
    const id = accepted._message_id;
    let status = store.getStatus(principal, id);
    while (status._state !== 'processed' && Date.now() < accepted._expires_at) {
      await sleep(5);
      status = store.getStatus(principal, id);
    }
    assert.equal(status._state, 'processed', 'expected a durable ACK before expiry');
    assert.equal(status._attempt_count, 1);
    assert.equal(status._receipt_id, receipts.get(id)?._id);
  }

  assert.equal(client.get_readiness()._status, 'idle');
  await sleep(100); // Let the initial receive and hint checks find an empty mailbox.
  const direct = await commitInWorker({ options, principal, intent: f.intent('worker-direct') });
  await assertAcknowledged(direct);
  await sleep(1100); // Let the default repeat-hint window clear before testing batch wake on its own.
  assert.equal(client.get_readiness()._status, 'idle');
  const batch = await commitInWorker({ options, principal, batch: [f.intent('worker-batch-1'), f.intent('worker-batch-2')] });
  assert.equal(batch.length, 2);
  await Promise.all(batch.map(assertAcknowledged));
  assert.equal(receipts.size, 3);
  assert.equal(effects, 3);
});
