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
    for (; generated < 1000; generated++) yield {kind: "text", index: generated, text: "Ω".repeat(500), ref: generated};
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
  assert.deepEqual(records.map(r => r.chunk.index), Array.from({length: records.length}, (_, i) => i));
});

test("the hook passes through the native stream but never queues private reasoning or request bodies", async () => {
  const hooks = {};
  register((name, fn) => { hooks[name] = fn; });
  const posts = [];
  const host = {env: {get: () => "token"}, http: {fetch: async (_url, {body}) => {
    posts.push(...JSON.parse(body));
    return {ok: true};
  }}};
  const e = {turnId: "t", index: 2, request: "PRIVATE-request", agentId: "a"};
  const original = [
    {kind: "thinking", index: 0, text: "PRIVATE-thinking", signature: "PRIVATE-signature"},
    {kind: "engine", ref: "PRIVATE-reference"},
    {kind: "text", index: 1, text: "visible", request: "PRIVATE-request"},
  ];
  const output = [];
  const stream = hooks["turn.step"](host, e, async function* () { yield* original; });
  for await (const chunk of stream) output.push(chunk);
  hooks["classic.SubagentStart"](host, {agent_id:"a",agent_type:"search",prompt:"PRIVATE-task"}, e => e);
  hooks["classic.SubagentStop"](host, {agent_id:"a",last_assistant_message:"PRIVATE-answer"}, e => e);
  await tick();
  assert.deepEqual(output, original);
  assert.deepEqual(posts[0].chunk, {kind:"thinking",index:0});
  assert.equal(posts[2].chunk.text, "visible");
  assert.equal(posts[3].agent_type, "search");
  assert.equal(posts[4].agent_id, "a");
  assert.doesNotMatch(JSON.stringify(posts), /PRIVATE-/);
});
