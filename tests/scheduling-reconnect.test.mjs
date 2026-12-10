import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { createServer } from 'node:http';
import { setTimeout as sleep } from 'node:timers/promises';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { wsGetConnections } from '@xpell/node';
import { createXNetWormholesHost, SQLiteXNetStore } from '@xpell/xnet/server';
import { fixture } from './fixtures.mjs';

async function until(fn) {
  const deadline = performance.now() + 5000;
  while (performance.now() < deadline) {
    if (fn()) return;
    await sleep(5);
  }
  assert.fail('XNet scheduling deadline elapsed');
}

test('standalone client reconnects with its own deadline and exits after cancelling backoff', { timeout: 15_000 }, async t => {
  const cleanup = [];
  const f = fixture({ after: fn => cleanup.push(fn) }, { _ttl_ms: 12_000, _claim_lease_ms: 5000 });
  f.store.close();
  const store = new SQLiteXNetStore({ ...f.options, _clock: Date.now });
  const server = createServer();
  const host = createXNetWormholesHost({ _store: store,
    _verify_credential: token => token === 'fixture' ? { _principal: f.receivers[0], _expires_at: Date.now() + 60_000 } : undefined });
  const workers = [];
  t.after(async () => {
    for (const { child, exit } of workers) {
      if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
      await exit;
    }
    await host.stop();
    await new Promise(resolve => server.close(resolve));
    for (const fn of cleanup) fn();
  });
  await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
  await host.start(server);

  async function startWorker(backoff) {
    const config = { url: `ws://127.0.0.1:${server.address().port}/wh/v2`, address: f.addresses[0], backoff };
    const child = spawn(process.execPath, [fileURLToPath(new URL('./scheduling-client-worker.mjs', import.meta.url)), JSON.stringify(config)],
      { stdio: ['ignore', 'pipe', 'inherit'] });
    const exit = once(child, 'exit');
    let stdout = '';
    child.stdout.on('data', data => { stdout += data; });
    const worker = { child, exit, output: () => stdout };
    workers.push(worker);
    await until(() => stdout.includes('CLIENT_READY') || child.exitCode !== null);
    assert.match(stdout, /CLIENT_READY/);
    return worker;
  }

  const client = await startWorker(120);
  wsGetConnections()[0]._ws.terminate();
  const queued = store.accept(f.senders[0], f.intent('standalone-reconnect'))._message_id;
  await until(() => store.getStatus(f.senders[0], queued)._state === 'processed' || client.child.exitCode !== null);
  const result = store.getStatus(f.senders[0], queued);
  assert.equal(result._state, 'processed');
  assert.equal(result._attempt_count, 1);
  client.child.kill('SIGTERM');
  assert.deepEqual(await client.exit, [0, null]);
  assert.match(client.output(), /CLIENT_STOPPED/);
  await until(() => wsGetConnections().length === 0);

  const stopping = await startWorker(30_000);
  wsGetConnections()[0]._ws.terminate();
  await until(() => stopping.output().includes('RECONNECT_WAIT') || stopping.child.exitCode !== null);
  assert.match(stopping.output(), /RECONNECT_WAIT/);
  assert.equal(stopping.child.exitCode, null);
  stopping.child.kill('SIGTERM');
  await until(() => stopping.child.exitCode !== null);
  assert.deepEqual(await stopping.exit, [0, null]);
  assert.match(stopping.output(), /CLIENT_STOPPED/);
});
