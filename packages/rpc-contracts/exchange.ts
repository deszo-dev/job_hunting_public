import assert from "node:assert/strict";
import { readFileSync, writeFileSync } from "node:fs";
import {
  GetOperationRequest,
  GetOperationResponse,
  GetRegistryResponse,
  OperationStatus,
  PrepareUploadResponse,
  PreventExecutionResponse,
} from "./index.js";

const [value, count, version, typeUrl] = readFileSync(
  "tests/contracts/operation.txt",
  "utf8",
)
  .trim()
  .split(/\r?\n/);
if (!value || !count || !version || !typeUrl)
  throw new Error("missing fixture");
const operationId = { value };
const request = { operationId };
const response: GetOperationResponse = {
  operationId,
  processedSources: BigInt(count),
  operation: {
    snapshot: {
      operationId,
      executor: "telegram",
      operationType: "load",
      revision: 18446744073709551615n,
      observedAt: new Date(1800000000000),
      startedAt: undefined,
      finishedAt: undefined,
      createdAt: undefined,
      status: OperationStatus.OPERATION_STATUS_RUNNING,
      processed: BigInt(count),
      total: undefined,
      details: { typeUrl, value: Uint8Array.of(8, 42) },
      error: undefined,
    },
    registryVersion: { value: version },
    isStale: true,
  },
  error: undefined,
};
const dir = "target/exchange/";
assert.deepEqual(
  GetOperationRequest.decode(readFileSync(`${dir}request.bin`)),
  request,
);
assert.deepEqual(
  GetOperationResponse.decode(
    new Uint8Array(readFileSync(`${dir}response.bin`)),
  ),
  response,
);
writeFileSync(
  `${dir}ts-request.bin`,
  GetOperationRequest.encode(request).finish(),
);
writeFileSync(
  `${dir}ts-response.bin`,
  GetOperationResponse.encode(response).finish(),
);

// Ответ v1 до расширения, только operation_id = "A" и processed_sources = 42.
const legacy = GetOperationResponse.decode(
  Uint8Array.of(10, 3, 10, 1, 65, 16, 42),
);
assert.equal(legacy.operationId?.value, "A");
assert.equal(legacy.processedSources, 42n);
assert.equal(legacy.operation, undefined);
assert.equal(legacy.error, undefined);

const upload: PrepareUploadResponse = {
  fileId: "key",
  put: {
    url: "https://example.invalid/",
    headers: { "If-None-Match": "*" },
    expiresAt: new Date(1800000000000),
  },
  error: undefined,
};
assert.deepEqual(
  PrepareUploadResponse.decode(PrepareUploadResponse.encode(upload).finish()),
  upload,
);

// Пустой ответ не равен подтверждению. Оба пустых сообщения имеют свой тег.
const snapshot = response.operation?.snapshot;
assert.ok(snapshot);
for (const result of [
  { prevented: {} },
  { active: {} },
  {
    finished: {
      ...snapshot,
      status: OperationStatus.OPERATION_STATUS_COMPLETED,
      finishedAt: snapshot.observedAt,
    },
  },
  {},
]) {
  const expected = {
    operationId,
    prevented: undefined,
    active: undefined,
    finished: undefined,
    error: undefined,
    ...result,
  };
  const bytes = PreventExecutionResponse.encode(expected).finish();
  assert.deepEqual(PreventExecutionResponse.decode(bytes), expected);
}

const registryResponse: GetRegistryResponse = {
  registryVersion: { value: version },
  addresses: ["@Alpha", "@Unresolved"],
  error: undefined,
  entries: [
    { address: "@Alpha", sourceId: "1001" },
    { address: "@Unresolved", sourceId: undefined },
  ],
};
assert.deepEqual(
  GetRegistryResponse.decode(
    new Uint8Array(readFileSync(`${dir}registry-response.bin`)),
  ),
  registryResponse,
);
writeFileSync(
  `${dir}ts-registry-response.bin`,
  GetRegistryResponse.encode(registryResponse).finish(),
);

// Ответ GetRegistryResponse v1 до расширения: только registry_version (поле 1) и addresses (поле 2).
const legacyRegistry = GetRegistryResponse.decode(
  new Uint8Array(readFileSync(`${dir}registry-legacy.bin`)),
);
assert.equal(legacyRegistry.registryVersion?.value, "A");
assert.deepEqual(legacyRegistry.addresses, ["@Alpha"]);
assert.deepEqual(legacyRegistry.entries, []);
assert.equal(legacyRegistry.error, undefined);
