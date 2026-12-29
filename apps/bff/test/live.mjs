// Только через run_live.py на новом брокере O6. Эмуляция Source и снимков вне BFF.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { request } from "node:http";
import { setTimeout as delay } from "node:timers/promises";
import { connect, headers } from "@nats-io/transport-node";
import {
  activeResponse,
  createResponse,
  historyResponse,
  httpError,
  operation,
  storageSummary,
} from "http-contracts";
import { emptyStorage, inactive } from "http-contracts/fixtures";
import {
  CreateOperationRequest,
  GetRegistryVersionResponse,
  LoadCommand,
  LoadSummary,
  PutRequest,
  PutResponse,
  OperationStatus as S,
  StatusChanged,
} from "rpc-contracts";

const [mode, servers, name, port] = process.argv.slice(2);
assert.match(name, /^bff-p19-[0-9a-f]{32}$/);
const nc = await connect({ servers });
const marker = "https://private.invalid/?X-Amz-Signature=p19-private";

function meta() {
  const h = headers();
  h.set("Nats-Msg-Id", randomUUID());
  return { headers: h };
}
async function http(path, schema, status = 200, payload) {
  const r = await fetch(`http://127.0.0.1:${port}/api/${path}`, {
    method: payload ? "POST" : "GET",
    headers: {
      "content-type": "application/json",
      authorization: "Bearer p19-private",
      origin: "http://localhost:5173",
    },
    body: payload ? JSON.stringify(payload) : undefined,
    signal: AbortSignal.timeout(4000),
  });
  const body = await r.text();
  assert(!body.includes("p19-private"));
  assert.equal(r.status, status, `${path}: ${r.status}`);
  return schema.parse(JSON.parse(body));
}
async function eventually(check) {
  for (let i = 0; i < 100; i++) {
    try {
      return await check();
    } catch (error) {
      if (i === 99) throw error;
    }
    await delay(60);
  }
}

async function operations() {
  const active = () => http("operations/active", activeResponse);
  await eventually(async () => assert.deepEqual(await active(), inactive));
  assert.equal(
    (await http("storage/summary", httpError, 503)).code,
    "UNAVAILABLE",
  );
  await http("operations", httpError, 400, {
    request_id: "bad",
    secret: marker,
  });
  await http(`operations/${randomUUID()}`, httpError, 404);
  const source = nc.subscribe("rpc.sources.v1.get_registry_version");
  const creates = [];
  const commands = [];
  nc.subscribe("rpc.operations.v1.create", {
    callback: (_, msg) => creates.push(msg),
  });
  nc.subscribe("cmd.telegram.v1.load", {
    callback: (_, msg) => commands.push(LoadCommand.decode(msg.data)),
  });
  await nc.flush();
  // Реальный HTTP с явно заданным Host и валидным телом запуска.
  for (const headers of [
    { host: "p19-private.invalid", "x-forwarded-host": "localhost" },
    { host: "localhost", origin: "https://p19-private.invalid" },
    { host: "127.0.0.1", origin: "null" },
  ]) {
    const status = await new Promise((resolve, reject) => {
      const req = request(
        {
          hostname: "127.0.0.1",
          port,
          path: "/api/operations",
          method: "POST",
          headers: { "content-type": "application/json", ...headers },
          signal: AbortSignal.timeout(4000),
        },
        (res) => {
          res.resume();
          resolve(res.statusCode);
        },
      );
      req.on("error", reject);
      req.end(JSON.stringify({ request_id: "p19-private-denied" }));
    });
    assert.equal(status, 403);
  }
  assert.equal(creates.length, 0);
  const version = GetRegistryVersionResponse.encode({
    registryVersion: { value: "v1" },
  }).finish();
  // Задерживаем первый ответ Source до HTTP 504, затем разрешаем Operations завершить Create.
  const key = "p19-private-intent";
  const create = (request_id, status = 202) =>
    http("operations", status === 202 ? createResponse : httpError, status, {
      request_id,
    });
  const late = create(key, 504);
  const iterator = source[Symbol.asyncIterator]();
  const first = await iterator.next();
  assert.equal((await late).code, "DEADLINE_EXCEEDED");
  assert.equal(creates.length, 1);
  first.value.respond(version, meta());
  const responder = (async () => {
    const nextVersion = GetRegistryVersionResponse.encode({
      registryVersion: { value: "v2" },
    }).finish();
    for await (const request of iterator) request.respond(nextVersion, meta());
  })();
  const id = await eventually(async () => {
    const current = (await active()).operation;
    assert.equal(current?.status, "PENDING");
    assert.equal(current.registry_version, "v1");
    return current.operation_id;
  });
  assert.equal(creates.length, 1);
  assert.equal((await create(key)).operation_id, id);
  assert.equal((await create("other", 409)).active_operation_id, id);
  assert.equal(commands.length, 1);
  assert.equal(commands[0].operationId.value, id);
  const detail = () => http(`operations/${id}`, operation);
  const progress = {
    operationId: { value: id },
    executor: "telegram",
    operationType: "load",
    createdAt: commands[0].createdAt,
    startedAt: commands[0].createdAt,
    processed: 9007199254740993n,
    revision: 1n,
    status: S.OPERATION_STATUS_RUNNING,
    observedAt: new Date(Date.now() - 130000),
    details: {
      typeUrl: "type.googleapis.com/future.Summary",
      value: Buffer.from(marker),
    },
  };
  async function publish(snapshot) {
    nc.publish(
      "event.operations.v1.status_changed",
      StatusChanged.encode(snapshot).finish(),
      meta(),
    );
    await nc.flush();
  }
  await publish(progress);
  await eventually(async () => {
    const current = await detail();
    assert.equal(current.status, "RUNNING");
    assert.equal(current.is_stale, true);
    assert.equal(current.processed, "9007199254740993");
    assert.equal(current.total, null);
    assert.equal(current.summary, null);
    assert.equal(current.registry_version, "v1");
    assert.equal((await active()).operation.registry_version, "v1");
  });
  const summary = LoadSummary.decode(new Uint8Array());
  summary.messagesCreated = 18446744073709551615n;
  const now = new Date();
  await publish({
    ...progress,
    revision: 2n,
    observedAt: now,
    finishedAt: now,
    total: progress.processed,
    status: S.OPERATION_STATUS_PARTIALLY_COMPLETED,
    details: {
      typeUrl: "type.googleapis.com/telegram.v1.LoadSummary",
      value: LoadSummary.encode(summary).finish(),
    },
  });
  await eventually(async () => {
    const done = await detail();
    assert.equal(done.status, "PARTIALLY_COMPLETED");
    assert.equal(done.is_stale, false);
    assert.equal(done.summary.messages_created, "18446744073709551615");
  });
  assert.deepEqual(await active(), inactive);
  assert.equal((await create(key)).operation_id, id);
  const next = (await create("second")).operation_id;
  assert.notEqual(next, id);
  assert.equal(commands.length, 2);
  const page = await http("operations?page_size=1", historyResponse);
  assert.equal(page.operations[0].operation_id, next);
  assert.equal(page.operations[0].registry_version, "v2");
  assert.ok(page.next_page_token);
  const end = await http(
    `operations?page_size=1&page_token=${encodeURIComponent(page.next_page_token)}`,
    historyResponse,
  );
  assert.equal(end.operations[0].operation_id, id);
  assert.equal(end.operations[0].registry_version, "v1");
  assert.equal(end.next_page_token, "");
  await http("operations?page_token=bad", httpError, 400);
  assert.deepEqual(
    creates.map((m) => CreateOperationRequest.decode(m.data).requestId.value),
    [key, key, "other", key, "second"],
  );
  const ids = creates.map((m) => m.headers.values("Nats-Msg-Id"));
  assert.equal(new Set(ids.flat()).size, 5);
  for (const values of ids) {
    assert.equal(values.length, 1);
    assert.match(
      values[0],
      /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/,
    );
  }
  source.unsubscribe();
  await responder;
  console.log(
    "504 → replay, 409, stale, unknown Any, uint64, terminal replay, two pages, commands=2",
  );
}

async function originals() {
  const summary = () => http("storage/summary", storageSummary);
  await eventually(async () => assert.deepEqual(await summary(), emptyStorage));
  await http("operations/active", httpError, 503);
  for (const revision of [1, 2]) {
    const content = Buffer.from(
      JSON.stringify({ format_version: 1, revision, marker }),
    );
    const payload = PutRequest.encode({
      key: { platform: "telegram", source: "42", externalId: "7" },
      type: "message",
      contentType: "application/json",
      content,
    }).finish();
    const reply = await nc.request("rpc.originals.v1.put", payload, {
      ...meta(),
      timeout: 3000,
    });
    assert.equal(PutResponse.decode(reply.data).error, undefined);
    assert.deepEqual(await summary(), {
      ...emptyStorage,
      sources: "1",
      originals: "1",
      content_bytes: String(content.length),
      updates: String(revision - 1),
    });
  }
  console.log("Storage without Operations, empty → created → updated");
}

try {
  assert.equal(nc.info.server_name, name);
  if (mode === "operations") await operations();
  else {
    assert.equal(mode, "originals");
    await originals();
  }
} finally {
  await nc.close();
}
