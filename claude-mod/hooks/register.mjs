// One ordered queue for all hooks, including overlapping subagent turns.
// UTF-8 needs at most three bytes per UTF-16 code unit. Keep both the
// waiting batch and the single in-flight POST below 256 KiB each.
const limit = 256 * 1024;

let queue = [], size = 2, sending = false, droppedTail = 0, droppedBefore = 0;
let address;

async function drain($, heartbeat = false) {
  if (sending) return;
  sending = true;
  try {
    address ??= Promise.all([$.env.get("PLEXUS_DISPATCH_CLAUDE_SOCKET"), $.env.get("PLEXUS_DISPATCH_CLAUDE_TOKEN")]);
    const [socketPath, token] = await address;
    if (!socketPath || !token) throw Error();
    while (queue.length || droppedTail || droppedBefore || heartbeat) {
      heartbeat = false;
      const batch = queue;
      const represented = queue.length + droppedBefore + droppedTail;
      if (droppedBefore) batch.unshift(JSON.stringify({ event: "gap", dropped: droppedBefore }));
      if (droppedTail) batch.push(JSON.stringify({ event: "gap", dropped: droppedTail }));
      queue = [];
      size = 2;
      droppedBefore = droppedTail = 0;
      try {
        const response = await $.http.fetch("http://localhost/events", {
          method: "POST", socketPath,
          headers: { "Authorization": "Bearer " + token, "Content-Type": "application/json" },
          body: "[" + batch.join(",") + "]", redirect: "manual", timeoutMs: 1500,
        });
        if (!response.ok) throw Error();
      } catch {
        droppedBefore = represented;
        break;
      }
    }
  } catch {
    address = undefined;
    droppedBefore += queue.length + droppedTail;
    queue = [];
    droppedTail = 0;
    size = 2;
  } finally {
    sending = false;
  }
}

function put($, data) {
  try {
    const row = JSON.stringify(data);
    const bytes = row.length * 3 + 1;
    // A lost tail remains contiguous until the batch leaves. Keep room
    // for both a lost prefix (failed delivery) and a lost tail.
    if (droppedTail || bytes + size > limit - 256) droppedTail++;
    else { queue.push(row); size += bytes; }
    void drain($);
  } catch { droppedTail++; }
}

// Keep hook context and private reasoning out of the queue. The collector
// independently restricts the public wire data, including future extensions.
function chunkForCollector(chunk) {
  const {kind, index} = chunk;
  switch (kind) {
    case "text": return {kind, index, text: chunk.text};
    case "thinking": return {kind, index};
    case "tool": return {kind, index, id: chunk.id, name: chunk.name, input: chunk.input};
    case "input": return {kind, index, json: chunk.json};
    case "stop": case "usage": return {kind, index, usage: chunk.usage};
    case "engine": return {kind};
    default: {
      const safe = {kind, index};
      for (const [key, value] of Object.entries(chunk)) {
        if (!/context|request|thinking|reasoning|private|secret|token|hook|system|prompt|signature|engine|raw|ref/i.test(key)) {
          safe[key] = value;
        }
      }
      return safe;
    }
  }
}

export function register(on) {
  on("session.start", ($, e, next) => {
    void drain($, true);
    $.clock.every(2000, () => { void drain($, true); });
    return next(e);
  });
  on("prompt.submit", ($, e, next) => {
    if (!e.isMeta && e.origin.kind === "composer")
      put($, { event: "prompt.submit", text: e.text, turnId: e.turnId });
    return next(e);
  });
  on("turn.start", ($, e, next) => {
    put($, { event: "turn.start", turnId: e.turnId, agentId: e.agentId });
    return next(e);
  });
  on("turn.step", async function* ($, e, next) {
    const it = next(e);
    try {
      for (;;) {
        const r = await it.next();
        if (r.done) {
          if (r.value?.usage) put($, { event: "turn.step", turnId: e.turnId, step: e.index, agentId: e.agentId,
            chunk: {kind: "usage", usage: r.value.usage} });
          return r.value;
        }
        put($, { event: "turn.step", turnId: e.turnId, step: e.index, agentId: e.agentId, chunk: chunkForCollector(r.value) });
        yield r.value;
      }
    } finally { await it.return?.(); }
  });
  on("classic.PostToolUse", ($, e, next) => {
    put($, { event: "classic.PostToolUse", session_id: e.session_id, tool_use_id: e.tool_use_id, tool_name: e.tool_name, tool_response: e.tool_response, agentId: e.agent_id });
    return next(e);
  });
  on("classic.PostToolUseFailure", ($, e, next) => {
    put($, { event: "classic.PostToolUseFailure", session_id: e.session_id, tool_use_id: e.tool_use_id, tool_name: e.tool_name, error: e.error, agentId: e.agent_id });
    return next(e);
  });
  on("classic.SubagentStart", ($, e, next) => {
    put($, { event: "classic.SubagentStart", session_id: e.session_id, agent_id: e.agent_id, agent_type: e.agent_type });
    return next(e);
  });
  on("classic.SubagentStop", ($, e, next) => {
    put($, { event: "classic.SubagentStop", session_id: e.session_id, agent_id: e.agent_id });
    return next(e);
  });
  on("classic.TaskCreated", ($, e, next) => {
    put($, { event: "classic.TaskCreated", session_id: e.session_id, task_id: e.task_id, subject: e.task_subject, owner: e.teammate_name });
    return next(e);
  });
  on("classic.TaskCompleted", ($, e, next) => {
    put($, { event: "classic.TaskCompleted", session_id: e.session_id, task_id: e.task_id, summary: e.task_subject });
    return next(e);
  });
  on("turn.complete", ($, e, next) => {
    put($, { event: "turn.complete", turnId: e.turnId, agentId: e.agentId, reason: e.reason });
    return next(e);
  });
}
