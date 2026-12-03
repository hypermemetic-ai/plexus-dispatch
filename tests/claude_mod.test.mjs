import assert from "node:assert/strict";
import test from "node:test";
import { setImmediate as tick } from "node:timers/promises";
import { register } from "../claude-mod/hooks/register.mjs";

test("blocked collector never holds a chunk; batches are bounded, ordered and report every lost piece", async () => {
  const hooks = {};
  register((name, fn) => { hooks[name] = fn; });
  const posts = [];
  let allow;
  const paused = new Promise(resolve => { allow = resolve; });
  const host = {env: {get: () => "test"}, http: {fetch: async (_url, init) => {
    assert.ok(Buffer.byteLength(init.body) <= 256 * 1024);
    posts.push(JSON.parse(init.body));
    await paused;
    return {ok: true};
  }}};
  let generated = 0;
  const native = async function* () {
    for (; generated < 1000; generated++) yield {kind: "text", index: 0, text: "Ω".repeat(500), ref: generated};
    return {stopReason: "end_turn"};
  };
  const stream = hooks["turn.step"](host, {turnId: "t", index: 0}, native);
  assert.equal((await stream.next()).value.ref, 0);
  await tick();
  assert.equal(posts.length, 1);
  assert.equal(posts[0].length, 1, "a lone item was sent immediately");
  for (let i = 1; i < 1000; i++) assert.equal((await stream.next()).value.ref, i);
  assert.equal((await stream.next()).value.stopReason, "end_turn");
  assert.equal(generated, 1000);
  assert.equal(posts.length, 1, "no parallel posts while the first is blocked");
  allow();
  await tick();
  const records = posts.flat();
  const gap = records.pop();
  assert.equal(gap.event, "gap");
  assert.ok(gap.dropped > 0);
  assert.equal(records.length + gap.dropped, 1000);
  assert.deepEqual(records.map(r => r.chunk.ref), Array.from({length: records.length}, (_, i) => i));
});
