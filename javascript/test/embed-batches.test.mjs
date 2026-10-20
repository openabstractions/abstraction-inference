import '../../../abstraction-identity/javascript/test/runtime-isolation.mjs';
import assert from 'node:assert/strict';
import test from 'node:test';
import {embedAll, embedGroups} from '../index.js';
import {newEmbedRequest} from '../js/abstraction/inference/api/index.mjs';

test('an embed batch past one frame goes as frame-sized calls and joins in order', async () => {
  const inputs = Array.from({length: 64}, (_, i) => `${i} `.padEnd(30000, 'e'));
  const request = {...newEmbedRequest(), model: 'embed', inputs};
  const groups = embedGroups(request);
  assert.ok(groups.length >= 2);
  assert.deepEqual(groups.flat(), inputs);
  const calls = [];
  const client = {async embed(r) { calls.push(r.inputs.length);
    return {outcome: 'completed', reason: '', vectors: r.inputs.map(t => t.split(' ')[0]), dimensions: 1n,
      usage: {input: BigInt(r.inputs.length), output: 0n, cached: 0n}, host: 'h', model: 'm', cost: {micros: 1n, currency: 'USD'}}; }};
  const reply = await embedAll(client, request);
  assert.equal(calls.length, groups.length);
  assert.deepEqual(reply.vectors, inputs.map((_, i) => String(i)));
  assert.equal(reply.usage.input, 64n);
  assert.equal(reply.cost.micros, BigInt(groups.length));
  const small = {...request, inputs: ['one']};
  calls.length = 0; await embedAll(client, small); assert.deepEqual(calls, [1]);
});
