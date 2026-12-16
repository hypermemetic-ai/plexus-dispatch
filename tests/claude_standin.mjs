// Loads the shipped hooks just as a marked launch requests, with only the
// host calls they use. No Claude, settings, model account or network service.
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { request } from "node:http";
import { createInterface } from "node:readline";
import { pathToFileURL } from "node:url";

const args = process.argv.slice(2);
const reject = args[0] === "--standin-reject-mod";
if (reject) args.shift();
if (args[0] === "plugin" && args[1] === "validate") {
  assert.equal(args.length, 3);
  assert.equal(process.env.HOME, process.cwd());
  assert.equal(process.env.PLEXUS_DISPATCH_CLAUDE_SOCKET, undefined);
  assert.equal(process.env.PLEXUS_DISPATCH_CLAUDE_TOKEN, undefined);
  assert.equal(process.env.STANDIN_MACHINE_SETTING, undefined);
  assert.equal(JSON.parse(await readFile(args[2] + "/.claude-plugin/plugin.json")).name, "dispatch-stream");
  const hooks = JSON.parse(await readFile(args[2] + "/hooks/hooks.json"));
  const mod = await import(pathToFileURL(args[2] + "/hooks/" + hooks.modules[0]));
  assert.equal(typeof mod.register, "function");
  process.exit(reject ? 1 : 0);
}
if (reject) assert.ok(args.includes("--print"), "a rejected mod never starts a TUI");
if (!args.length) {
  assert.equal(process.env.PLEXUS_DISPATCH_CLAUDE_SOCKET, undefined);
  assert.equal(process.env.PLEXUS_DISPATCH_CLAUDE_TOKEN, undefined);
  console.log("ordinary launch");
  process.exit(0);
}
const id = args[args.indexOf("--session-id") + 1];
assert.match(id, /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
const lines = createInterface({ input: process.stdin });
if (args.includes("--print")) {
  assert.deepEqual(args, ["--session-id", id, "--print", "--verbose", "--input-format", "stream-json",
    "--output-format", "stream-json", "--include-partial-messages"]);
  assert.equal(process.stdin.isTTY, undefined);
  assert.equal(process.stdout.isTTY, undefined);
  let prior = "";
  for await (const line of lines) {
    const user = JSON.parse(line).message.content[0].text;
    const emit = data => console.log(JSON.stringify({session_id: id, ...data}));
    emit({type: "system", subtype: "init", systemPrompt: "PRIVATE-SYSTEM"});
    emit({type: "control_request", request: {body: "PRIVATE-REQUEST"}});
    emit({type: "stream_event", event: {type: "message_start"}});
    for (const text of [prior, user]) {
      emit({type: "stream_event", event: {type: "content_block_delta", delta: {type: "text_delta", text}}});
    }
    emit({type: "result", result: prior + user});
    prior = user;
  }
} else {
  const path = args[args.indexOf("--plugin-dir") + 1];
  const {register} = await import(pathToFileURL(path + "/hooks/register.mjs"));
  const hooks = {};
  register((event, fn) => { hooks[event] = fn; });
  let outage = false;
  function post(url, options) {
    if (outage) return Promise.reject(new Error("stand-in receiver gone"));
    return new Promise((resolve, reject) => {
      const req = request(url, options, res => { res.resume(); res.on("end", () => resolve({ok: res.statusCode === 204})); });
      req.on("error", reject);
      req.end(options.body);
    });
  }
  const host = {env: {get: name => Promise.resolve(process.env[name])}, http: {fetch: post},
    clock: {every: (ms, fn) => setInterval(fn, ms).unref()}};
  function emit(name, data) { return hooks[name](host, data, e => e); }
  emit("session.start", {});
  let generator;
  console.log("observer ready");
  for await (const line of lines) {
    const e = {turnId: "turn-1", text: line, origin: {kind: "composer"}, context: ["PRIVATE-SYSTEM"]};
    if (line === "disconnect") { outage = true; continue; }
    if (line === "restore") { outage = false; continue; }
    if (line === "continue") {
      for await (const chunk of generator) { if (chunk.text) console.log(chunk.text); }
      emit("classic.PostToolUse", {tool_name: "Bash", tool_use_id: "tool-1", tool_response: {stdout: "demo"}});
      emit("turn.complete", {...e, reason: "answer"});
      continue;
    }
    emit("prompt.submit", e);
    emit("turn.start", e);
    generator = hooks["turn.step"](host, {...e, index: 0, request: {body: "PRIVATE-REQUEST"}}, async function*() {
      yield {kind: "text", index: 0, text: "first word"};
      yield {kind: "thinking", index: 1, text: "considering"};
      yield {kind: "tool", index: 2, name: "Bash", id: "tool-1"};
      yield {kind: "input", index: 2, json: '{"command":'};
      yield {kind: "input", index: 2, json: '"echo demo"}'};
      yield {kind: "future-shape", any: [1, 2]};
      yield {kind: "text", index: 3, text: "last word"};
      return {stopReason: "end_turn"};
    });
    console.log((await generator.next()).value.text);
  }
}
