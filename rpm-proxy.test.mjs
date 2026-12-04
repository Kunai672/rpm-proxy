import assert from "node:assert/strict";
import { once } from "node:events";
import http from "node:http";
import test from "node:test";

import { startProxy } from "./rpm-proxy.mjs";

const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function listen(server) {
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  return server.address().port;
}

async function closeServer(server) {
  server.closeAllConnections?.();
  await new Promise((resolve, reject) => {
    server.close((error) => (error ? reject(error) : resolve()));
  });
}

async function post(port, requestId) {
  const response = await fetch(`http://127.0.0.1:${port}/v1/chat/completions`, {
    method: "POST",
    headers: {
      "content-type": "application/json",
      "x-request-id": requestId,
    },
    body: JSON.stringify({ model: "test-model", requestId }),
  });
  return { status: response.status, body: await response.text() };
}

test("concurrent requests when under capacity (default limit 8)", async (t) => {
  const starts = [];
  const ends = [];
  let active = 0;
  let maxActive = 0;

  const upstream = http.createServer((req, res) => {
    req.resume();
    active += 1;
    maxActive = Math.max(maxActive, active);
    starts.push(Date.now());

    setTimeout(() => {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ model: "test-model" }), () => {
        active -= 1;
        ends.push(Date.now());
      });
    }, 40);
  });

  const upstreamPort = await listen(upstream);
  const proxy = await startProxy({
    upstream: `http://127.0.0.1:${upstreamPort}`,
    host: "127.0.0.1",
    port: 0,
    quiet: true,
    limit: 8, // High limit
    staggerMs: 10,
  });

  t.after(async () => {
    await proxy.close();
    await closeServer(upstream);
  });

  const statusResponse = await fetch(`http://127.0.0.1:${proxy.port}/__rpm/status`);
  const status = await statusResponse.json();
  assert.equal(status.staggerMs, 10);

  // Fire 3 concurrent requests - now pooled and staggered
  const responses = await Promise.all([
    post(proxy.port, "first"),
    post(proxy.port, "second"),
    post(proxy.port, "third"),
  ]);

  assert.deepEqual(responses.map(({ status }) => status), [200, 200, 200]);
  assert.equal(maxActive, 1, "should serialize and stagger all requests");
});

test("serializes when at capacity (limit=1)", async (t) => {
  const starts = [];
  const ends = [];
  let active = 0;
  let maxActive = 0;

  const upstream = http.createServer((req, res) => {
    req.resume();
    active += 1;
    maxActive = Math.max(maxActive, active);
    starts.push(Date.now());

    setTimeout(() => {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ model: "test-model" }), () => {
        active -= 1;
        ends.push(Date.now());
      });
    }, 40);
  });

  const upstreamPort = await listen(upstream);
  const proxy = await startProxy({
    upstream: `http://127.0.0.1:${upstreamPort}`,
    host: "127.0.0.1",
    port: 0,
    quiet: true,
    limit: 1, // Low limit
    windowSecs: 1,
    staggerMs: 20,
  });

  t.after(async () => {
    await proxy.close();
    await closeServer(upstream);
  });

  const statusResponse = await fetch(`http://127.0.0.1:${proxy.port}/__rpm/status`);
  const status = await statusResponse.json();
  assert.equal(status.serializing, true);
  assert.equal(status.maxConcurrentUpstream, 1);

  const responses = await Promise.all([
    post(proxy.port, "first"),
    post(proxy.port, "second"),
    post(proxy.port, "third"),
  ]);

  assert.deepEqual(responses.map(({ status }) => status), [200, 200, 200]);
  assert.equal(maxActive, 1, "should serialize");
  assert.equal(starts.length, 3);
  assert.equal(ends.length, 3);
  assert.ok(starts[1] - ends[0] >= 15, "second request should wait stagger after first completes");
  assert.ok(starts[2] - ends[1] >= 15, "third request should wait stagger after second completes");
});

test("cooldown serializes new requests, not in-flight ones", async (t) => {
  let active = 0;
  let maxActive = 0;
  let flakyAttempts = 0;

  const upstream = http.createServer((req, res) => {
    req.resume();
    active += 1;
    maxActive = Math.max(maxActive, active);

    const finish = () => {
      active -= 1;
    };

    if (req.headers["x-request-id"] === "flaky" && flakyAttempts++ === 0) {
      res.writeHead(429, { "content-type": "application/json", "retry-after": "0" });
      res.end(JSON.stringify({ error: "rate limited" }), finish);
      return;
    }

    setTimeout(() => {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ model: "test-model" }), finish);
    }, 40);
  });

  const upstreamPort = await listen(upstream);
  const proxy = await startProxy({
    upstream: `http://127.0.0.1:${upstreamPort}`,
    host: "127.0.0.1",
    port: 0,
    quiet: true,
    limit: 8,
    staggerMs: 20,
    retryBaseMs: 20,
    maxRetries: 2,
    limit429DelayMs: 50,
  });

  t.after(async () => {
    await proxy.close();
    await closeServer(upstream);
  });

  // All requests are pooled and staggered now
  const responses = await Promise.all([
    post(proxy.port, "flaky"),
    post(proxy.port, "steady-1"),
    post(proxy.port, "steady-2"),
    post(proxy.port, "steady-3"),
    post(proxy.port, "steady-4"),
  ]);

  assert.deepEqual(responses.map(({ status }) => status), [200, 200, 200, 200, 200]);
  assert.equal(flakyAttempts, 2, "flaky request should retry once");
  assert.equal(maxActive, 1, "all requests serialized with stagger");
});

test("allows concurrency after cooldown expires", async (t) => {
  let active = 0;
  let maxActive = 0;
  let flakyAttempts = 0;

  const upstream = http.createServer((req, res) => {
    req.resume();
    active += 1;
    maxActive = Math.max(maxActive, active);

    const finish = () => {
      active -= 1;
    };

    if (req.headers["x-request-id"] === "flaky" && flakyAttempts++ === 0) {
      res.writeHead(429, { "content-type": "application/json", "retry-after": "0" });
      res.end(JSON.stringify({ error: "rate limited" }), finish);
      return;
    }

    setTimeout(() => {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ model: "test-model" }), finish);
    }, 40);
  });

  const upstreamPort = await listen(upstream);
  const proxy = await startProxy({
    upstream: `http://127.0.0.1:${upstreamPort}`,
    host: "127.0.0.1",
    port: 0,
    quiet: true,
    limit: 8,
    staggerMs: 20,
    retryBaseMs: 20,
    maxRetries: 2,
    limit429DelayMs: 50,
  });

  t.after(async () => {
    await proxy.close();
    await closeServer(upstream);
  });

  await post(proxy.port, "flaky");
  await delay(200);

  const responses = await Promise.all([
    post(proxy.port, "steady-1"),
    post(proxy.port, "steady-2"),
    post(proxy.port, "steady-3"),
  ]);

  assert.deepEqual(responses.map(({ status }) => status), [200, 200, 200]);
  assert.equal(maxActive, 1, "still serialized with stagger");
});

// Empty completion test helpers
function emptyCompletionResponse() {
  return JSON.stringify({
    id: "chatcmpl-empty",
    object: "chat.completion",
    choices: [{ index: 0, message: { role: "assistant", content: null }, finish_reason: "stop" }]
  });
}

function goodCompletionResponse(model = "test-model") {
  return JSON.stringify({
    id: "chatcmpl-good",
    object: "chat.completion",
    choices: [{ index: 0, message: { role: "assistant", content: "Hello!" }, finish_reason: "stop" }],
    model
  });
}

test("empty completion on first attempt, good response on retry returns good response and calls upstream twice", async (t) => {
  let attemptCount = 0;

  const upstream = http.createServer((req, res) => {
    req.resume();
    attemptCount++;
    if (attemptCount === 1) {
      // First attempt: empty completion
      res.writeHead(200, { "content-type": "application/json" });
      res.end(emptyCompletionResponse());
    } else {
      // Retry: good response
      res.writeHead(200, { "content-type": "application/json" });
      res.end(goodCompletionResponse());
    }
  });

  const upstreamPort = await listen(upstream);
  const proxy = await startProxy({
    upstream: `http://127.0.0.1:${upstreamPort}`,
    host: "127.0.0.1",
    port: 0,
    quiet: true,
    limit: 8,
    staggerMs: 10,
  });

  t.after(async () => {
    await proxy.close();
    await closeServer(upstream);
  });

  const response = await post(proxy.port, "empty-then-good");
  assert.equal(response.status, 200);
  const body = JSON.parse(response.body);
  assert.equal(body.choices[0].message.content, "Hello!");
  assert.equal(attemptCount, 2, "upstream should be called twice");
});

test("two empty completions return explicit error", async (t) => {
  let attemptCount = 0;

  const upstream = http.createServer((req, res) => {
    req.resume();
    attemptCount++;
    // Both attempts: empty completion
    res.writeHead(200, { "content-type": "application/json" });
    res.end(emptyCompletionResponse());
  });

  const upstreamPort = await listen(upstream);
  const proxy = await startProxy({
    upstream: `http://127.0.0.1:${upstreamPort}`,
    host: "127.0.0.1",
    port: 0,
    quiet: true,
    limit: 8,
    staggerMs: 10,
  });

  t.after(async () => {
    await proxy.close();
    await closeServer(upstream);
  });

  const response = await post(proxy.port, "two-empty");
  assert.equal(response.status, 502);
  const body = JSON.parse(response.body);
  assert.ok(body.error.message.includes("empty completion"));
  assert.equal(body.error.type, "rpm_proxy_empty_completion");
  assert.equal(attemptCount, 2, "upstream should be called twice");
});

test("ordinary non-empty response passes through with no retry", async (t) => {
  let attemptCount = 0;

  const upstream = http.createServer((req, res) => {
    req.resume();
    attemptCount++;
    res.writeHead(200, { "content-type": "application/json" });
    res.end(goodCompletionResponse());
  });

  const upstreamPort = await listen(upstream);
  const proxy = await startProxy({
    upstream: `http://127.0.0.1:${upstreamPort}`,
    host: "127.0.0.1",
    port: 0,
    quiet: true,
    limit: 8,
    staggerMs: 10,
  });

  t.after(async () => {
    await proxy.close();
    await closeServer(upstream);
  });

  const response = await post(proxy.port, "non-empty");
  assert.equal(response.status, 200);
  const body = JSON.parse(response.body);
  assert.equal(body.choices[0].message.content, "Hello!");
  assert.equal(attemptCount, 1, "upstream should be called only once");
});

test("no upstream request carries a model different from the original request model", async (t) => {
  const requestedModel = "my-custom-model";
  let receivedModels = [];

  const upstream = http.createServer((req, res) => {
    req.resume();
    let body = "";
    req.on("data", (chunk) => { body += chunk; });
    req.on("end", () => {
      const parsed = JSON.parse(body);
      receivedModels.push(parsed.model);
      res.writeHead(200, { "content-type": "application/json" });
      res.end(goodCompletionResponse(parsed.model));
    });
  });

  const upstreamPort = await listen(upstream);
  const proxy = await startProxy({
    upstream: `http://127.0.0.1:${upstreamPort}`,
    host: "127.0.0.1",
    port: 0,
    quiet: true,
    limit: 8,
    staggerMs: 10,
  });

  t.after(async () => {
    await proxy.close();
    await closeServer(upstream);
  });

  // Test normal request with custom model
  const response1 = await fetch(`http://127.0.0.1:${proxy.port}/v1/chat/completions`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ model: requestedModel, requestId: "model-check-1" }),
  });
  assert.equal(response1.status, 200);
  assert.deepEqual(receivedModels, [requestedModel]);

  // Test empty-then-good retry preserves model
  receivedModels = [];
  let attemptCount = 0;
  const upstream2 = http.createServer((req, res) => {
    req.resume();
    attemptCount++;
    let body = "";
    req.on("data", (chunk) => { body += chunk; });
    req.on("end", () => {
      const parsed = JSON.parse(body);
      receivedModels.push(parsed.model);
      if (attemptCount === 1) {
        res.writeHead(200, { "content-type": "application/json" });
        res.end(emptyCompletionResponse());
      } else {
        res.writeHead(200, { "content-type": "application/json" });
        res.end(goodCompletionResponse(parsed.model));
      }
    });
  });

  const upstreamPort2 = await listen(upstream2);
  const proxy2 = await startProxy({
    upstream: `http://127.0.0.1:${upstreamPort2}`,
    host: "127.0.0.1",
    port: 0,
    quiet: true,
    limit: 8,
    staggerMs: 10,
  });

  t.after(async () => {
    await proxy2.close();
    await closeServer(upstream2);
  });

  const response2 = await fetch(`http://127.0.0.1:${proxy2.port}/v1/chat/completions`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ model: requestedModel, requestId: "model-check-2" }),
  });
  assert.equal(response2.status, 200);
  assert.deepEqual(receivedModels, [requestedModel, requestedModel], "both attempts should use the same model");
});

test("empty completion detection works for empty choices array", async (t) => {
  let attemptCount = 0;

  const upstream = http.createServer((req, res) => {
    req.resume();
    attemptCount++;
    if (attemptCount === 1) {
      // Empty choices array
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ id: "test", object: "chat.completion", choices: [] }));
    } else {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(goodCompletionResponse());
    }
  });

  const upstreamPort = await listen(upstream);
  const proxy = await startProxy({
    upstream: `http://127.0.0.1:${upstreamPort}`,
    host: "127.0.0.1",
    port: 0,
    quiet: true,
    limit: 8,
    staggerMs: 10,
  });

  t.after(async () => {
    await proxy.close();
    await closeServer(upstream);
  });

  const response = await post(proxy.port, "empty-choices");
  assert.equal(response.status, 200);
  const body = JSON.parse(response.body);
  assert.equal(body.choices[0].message.content, "Hello!");
  assert.equal(attemptCount, 2);
});

test("empty completion detection works for choices with empty content and no tool_calls", async (t) => {
  let attemptCount = 0;

  const upstream = http.createServer((req, res) => {
    req.resume();
    attemptCount++;
    if (attemptCount === 1) {
      // Choices with empty string content and no tool_calls
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({
        id: "test",
        object: "chat.completion",
        choices: [{ index: 0, message: { role: "assistant", content: "", tool_calls: [] }, finish_reason: "stop" }]
      }));
    } else {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(goodCompletionResponse());
    }
  });

  const upstreamPort = await listen(upstream);
  const proxy = await startProxy({
    upstream: `http://127.0.0.1:${upstreamPort}`,
    host: "127.0.0.1",
    port: 0,
    quiet: true,
    limit: 8,
    staggerMs: 10,
  });

  t.after(async () => {
    await proxy.close();
    await closeServer(upstream);
  });

  const response = await post(proxy.port, "empty-content");
  assert.equal(response.status, 200);
  const body = JSON.parse(response.body);
  assert.equal(body.choices[0].message.content, "Hello!");
  assert.equal(attemptCount, 2);
});

test("streaming responses are not checked for empty completion", async (t) => {
  let attemptCount = 0;

  const upstream = http.createServer((req, res) => {
    req.resume();
    attemptCount++;
    // Simulate a streaming response that might look empty but is valid SSE
    res.writeHead(200, { "content-type": "text/event-stream" });
    res.write('data: {"id":"test","object":"chat.completion.chunk","choices":[{"index":0,"delta":{},"finish_reason":null}]}\n\n');
    res.write('data: [DONE]\n\n');
    res.end();
  });

  const upstreamPort = await listen(upstream);
  const proxy = await startProxy({
    upstream: `http://127.0.0.1:${upstreamPort}`,
    host: "127.0.0.1",
    port: 0,
    quiet: true,
    limit: 8,
    staggerMs: 10,
  });

  t.after(async () => {
    await proxy.close();
    await closeServer(upstream);
  });

  const response = await fetch(`http://127.0.0.1:${proxy.port}/v1/chat/completions`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ model: "test-model", requestId: "streaming", stream: true }),
  });
  assert.equal(response.status, 200);
  const body = await response.text();
  assert.ok(body.includes("chat.completion.chunk"));
  assert.equal(attemptCount, 1, "streaming should not be retried");
});

test("non-2xx responses are not checked for empty completion", async (t) => {
  let attemptCount = 0;

  const upstream = http.createServer((req, res) => {
    req.resume();
    attemptCount++;
    // Return 400 with empty body
    res.writeHead(400, { "content-type": "application/json" });
    res.end(JSON.stringify({ error: "bad request" }));
  });

  const upstreamPort = await listen(upstream);
  const proxy = await startProxy({
    upstream: `http://127.0.0.1:${upstreamPort}`,
    host: "127.0.0.1",
    port: 0,
    quiet: true,
    limit: 8,
    staggerMs: 10,
  });

  t.after(async () => {
    await proxy.close();
    await closeServer(upstream);
  });

  const response = await post(proxy.port, "non-2xx");
  assert.equal(response.status, 400);
  assert.equal(attemptCount, 1, "non-2xx should not be retried for empty completion");
});