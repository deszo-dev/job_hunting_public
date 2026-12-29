import assert from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import { AckPolicy, jetstream, jetstreamManager } from "@nats-io/jetstream";
import { headers, type NatsConnection } from "@nats-io/transport-node";
import { expect } from "@playwright/test";
import {
  CheckRequest,
  CheckResponse,
  ErrorCode,
  GetRegistryRequest,
  GetRegistryResponse,
  LoadCommand,
  LoadSummary,
  PutOutcome as Outcome,
  PutRequest,
  PutResponse,
  OperationStatus as Status,
  StatusChanged,
} from "rpc-contracts";

const load = "cmd.telegram.v1.load";
const events = "event.operations.v1.status_changed";
const durable = "p21";
const uuid =
  /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;

function message(source: string, externalId: string, text: string) {
  const key = { platform: "telegram", source, externalId, url: undefined };
  const content = Buffer.from(
    JSON.stringify({ format_version: 1, text: `p21-private-${text}` }),
  );
  return {
    key,
    content,
    type: "message",
    contentType: "application/json",
    publishedAt: undefined,
    sourceUpdatedAt: undefined,
  };
}

const old = message("701", "1", "0");
const one = message("701", "1", "one");
const two = message("701", "2", "two");
const three = message("702", "1", "three");
const four = message("702", "2", "four");
const documents: PutRequest[] = [one, two, three, four];
const channels = new Map<string, [PutRequest, Outcome][]>([
  [
    "@P21Alpha",
    [
      [one, Outcome.PUT_OUTCOME_UPDATED],
      [two, Outcome.PUT_OUTCOME_UNCHANGED],
    ],
  ],
  [
    "@P21Beta",
    [
      [three, Outcome.PUT_OUTCOME_CREATED],
      [four, Outcome.PUT_OUTCOME_CREATED],
    ],
  ],
  ["@P21Empty", []],
]);

export type Report = { id: string; events: string[]; originals: string[] };

export async function executor(nc: NatsConnection, previous: Report | null) {
  const js = jetstream(nc);
  const admin = await jetstreamManager(nc);
  const originals = previous?.originals ?? [];
  const ids: string[] = [];
  const summary = LoadSummary.decode(new Uint8Array());
  const failed = previous !== null;

  async function rpc(subject: string, data: Uint8Array) {
    const h = headers();
    h.set("Nats-Msg-Id", randomUUID());
    const reply = await nc.request(subject, data, {
      headers: h,
      timeout: 5000,
    });
    assert.match(reply.headers?.get("Nats-Msg-Id") ?? "", uuid);
    return reply.data;
  }

  async function registry(version: string) {
    const registryVersion = { value: version };
    const reply = GetRegistryResponse.decode(
      await rpc(
        "rpc.sources.v1.get_registry",
        GetRegistryRequest.encode({ registryVersion }).finish(),
      ),
    );
    assert(!reply.error);
    assert.deepEqual(reply.registryVersion, registryVersion);
    return reply.addresses;
  }

  async function put(doc: PutRequest, expected: Outcome) {
    const reply = PutResponse.decode(
      await rpc("rpc.originals.v1.put", PutRequest.encode(doc).finish()),
    );
    assert(!reply.error);
    assert.equal(reply.outcome, expected);
    assert.match(reply.originalId, uuid);
    return reply.originalId;
  }

  async function check() {
    assert.equal(new Set(originals).size, 4);
    for (const [i, { key, content }] of documents.entries()) {
      const sha256 = createHash("sha256").update(content).digest();
      const response = CheckResponse.decode(
        await rpc(
          "rpc.originals.v1.check",
          CheckRequest.encode({ key, sha256 }).finish(),
        ),
      );
      assert(!response.error && response.hashMatches);
      assert.equal(response.originalId, originals[i]);
    }
  }

  async function counts(commands: number, snapshots: number) {
    assert.equal(
      (await admin.streams.info("COMMANDS")).state.messages,
      commands,
    );
    assert.equal(
      (await admin.streams.info("EVENTS")).state.messages,
      snapshots,
    );
    assert.equal(
      (await admin.consumers.info("COMMANDS", durable)).ack_floor.stream_seq,
      commands,
    );
    await expect
      .poll(
        async () =>
          (await admin.consumers.info("EVENTS", "operations")).ack_floor
            .stream_seq,
      )
      .toBe(snapshots);
  }

  if (previous) {
    await counts(1, 2);
    await check();
    assert.deepEqual(await registry("p21-a"), [
      "@P21Alpha",
      "@P21Beta",
      "@P21Empty",
    ]);
  } else {
    await admin.consumers.add("COMMANDS", {
      durable_name: durable,
      filter_subject: load,
      ack_policy: AckPolicy.Explicit,
    });
    await counts(0, 0);
    originals.push(
      await put(old, Outcome.PUT_OUTCOME_CREATED),
      await put(two, Outcome.PUT_OUTCOME_CREATED),
    );
  }
  const consumer = await js.consumers.get("COMMANDS", durable);

  async function start(id: string) {
    const msg = await consumer.next({ expires: 10000 });
    assert(msg && !msg.redelivered);
    assert.equal(msg.subject, load);
    const transport = msg.headers?.get("Nats-Msg-Id") ?? "";
    assert.match(transport, uuid);
    assert.notEqual(transport, id);
    const cmd = LoadCommand.decode(msg.data);
    assert.equal(cmd.operationId?.value, id);
    assert(
      cmd.expiresAt && cmd.createdAt && cmd.expiresAt.getTime() > Date.now(),
    );
    const version = cmd.registryVersion?.value;
    assert(version && version === (failed ? "p21-b" : "p21-a"));
    const addresses = await registry(version);
    assert.deepEqual(
      addresses,
      failed ? ["@P21Unavailable"] : ["@P21Alpha", "@P21Beta", "@P21Empty"],
    );
    const startedAt = new Date();

    async function publish(status: Status, processed: bigint) {
      const observedAt = new Date();
      const revision = BigInt(ids.length + 1);
      const payload = StatusChanged.encode({
        operationId: cmd.operationId,
        executor: "telegram",
        operationType: "load",
        revision,
        createdAt: cmd.createdAt,
        observedAt,
        startedAt,
        finishedAt:
          status === Status.OPERATION_STATUS_RUNNING ? undefined : observedAt,
        status,
        processed,
        total: BigInt(addresses.length),
        details: {
          typeUrl: "type.googleapis.com/telegram.v1.LoadSummary",
          value: LoadSummary.encode(summary).finish(),
        },
        error: failed
          ? {
              code: ErrorCode.ERROR_CODE_UNAVAILABLE,
              message: "p21-private-error",
            }
          : undefined,
      }).finish();
      const msgID = randomUUID();
      ids.push(msgID);
      const ack = await js.publish(events, payload, { msgID });
      assert.equal(ack.stream, "EVENTS");
      assert(!ack.duplicate);
    }

    async function channel(address: string) {
      const docs = channels.get(address);
      assert(docs);
      for (const [doc, expected] of docs) {
        const saved = await put(doc, expected);
        summary.messagesReceived++;
        if (expected === Outcome.PUT_OUTCOME_CREATED) {
          originals.push(saved);
          summary.messagesCreated++;
        } else {
          assert.equal(saved, originals[documents.indexOf(doc)]);
          if (expected === Outcome.PUT_OUTCOME_UPDATED)
            summary.messagesUpdated++;
          else summary.messagesUnchanged++;
        }
      }
      if (docs.length) summary.channelsWithData++;
      else summary.channelsEmpty++;
    }

    const [first, ...remaining] = addresses;
    assert(first);
    if (!failed) {
      await channel(first);
      await publish(Status.OPERATION_STATUS_RUNNING, 1n);
    }
    // Барьер сценария. Продолжаем только после проверки прогресса в браузере.
    return async (): Promise<Report> => {
      if (failed) {
        summary.channelsFailed++;
        await publish(Status.OPERATION_STATUS_FAILED, 1n);
      } else {
        for (const address of remaining) await channel(address);
        await publish(
          Status.OPERATION_STATUS_COMPLETED,
          BigInt(addresses.length),
        );
      }
      assert(await msg.ackAck());
      await counts(failed ? 2 : 1, failed ? 3 : 2);
      await check();
      return { id, events: ids, originals };
    };
  }
  return start;
}
