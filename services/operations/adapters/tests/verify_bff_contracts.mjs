import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import path from "node:path";
import {
  ErrorCode,
  GetActiveOperationResponse,
  GetOperationResponse,
  ListOperationsResponse,
  LoadSummary,
  OperationStatus,
} from "../../../../packages/rpc-contracts/dist/index.js";

const dir = process.argv[2];
if (!dir) {
  throw new Error("usage: node verify_bff_contracts.mjs <dir>");
}

const [fixtureId, fixtureCountRaw, fixtureVersion, fixtureTypeUrl] = readFileSync(
  path.resolve("tests/contracts/operation.txt"),
  "utf8",
)
  .trim()
  .split(/\r?\n/);
if (!fixtureId || !fixtureCountRaw || !fixtureVersion || !fixtureTypeUrl) {
  throw new Error("missing tests/contracts/operation.txt fixture");
}
const fixtureCount = BigInt(fixtureCountRaw);
const maxU64 = 18446744073709551615n;

const forbiddenMarkers = [
  "secret-token-40",
  "https://s3.invalid/file?X-Amz-Signature=secret-sig",
  "private-telegram-message-body",
];

function readPayload(name) {
  const bytes = new Uint8Array(readFileSync(path.join(dir, name)));
  const raw = Buffer.from(bytes).toString("utf8");
  for (const marker of forbiddenMarkers) {
    assert.ok(!raw.includes(marker), `${name} leaked marker: ${marker}`);
  }
  return bytes;
}

const listEmpty = ListOperationsResponse.decode(readPayload("list-empty.bin"));
assert.equal(listEmpty.error, undefined);
assert.equal(listEmpty.operations.length, 0);
assert.equal(listEmpty.nextPageToken, "");

const activeEmpty = GetActiveOperationResponse.decode(readPayload("active-empty.bin"));
assert.equal(activeEmpty.error, undefined);
assert.equal(activeEmpty.operation, undefined);

const notFound = GetOperationResponse.decode(readPayload("get-not-found.bin"));
assert.equal(notFound.operation, undefined);
assert.equal(notFound.operationId, undefined);
assert.equal(notFound.processedSources, 0n);
assert.equal(notFound.error?.code, ErrorCode.ERROR_CODE_NOT_FOUND);

const invalidArg = GetOperationResponse.decode(readPayload("get-invalid-arg.bin"));
assert.equal(invalidArg.operation, undefined);
assert.equal(invalidArg.operationId, undefined);
assert.equal(invalidArg.processedSources, 0n);
assert.equal(invalidArg.error?.code, ErrorCode.ERROR_CODE_INVALID_ARGUMENT);

const getSummary = GetOperationResponse.decode(readPayload("get-load-summary.bin"));
assert.equal(getSummary.error, undefined);
assert.equal(getSummary.processedSources, 16n);
assert.equal(getSummary.operation?.isStale, false);
assert.equal(getSummary.operation?.snapshot?.revision, maxU64);
assert.equal(
  getSummary.operation?.snapshot?.status,
  OperationStatus.OPERATION_STATUS_COMPLETED,
);
assert.equal(
  getSummary.operation?.snapshot?.details?.typeUrl,
  "type.googleapis.com/telegram.v1.LoadSummary",
);
const decodedSummary = LoadSummary.decode(
  getSummary.operation.snapshot.details.value,
);
assert.equal(decodedSummary.channelsWithData, 10n);
assert.equal(decodedSummary.messagesReceived, fixtureCount);
assert.equal(decodedSummary.attachmentsBytes, fixtureCount);
assert.equal(decodedSummary.messagesOutcomeUnknown, 7n);

const activeStale = GetActiveOperationResponse.decode(readPayload("active-stale.bin"));
assert.equal(activeStale.error, undefined);
assert.equal(activeStale.operation?.isStale, true);
assert.equal(
  activeStale.operation?.snapshot?.status,
  OperationStatus.OPERATION_STATUS_RUNNING,
);
assert.equal(activeStale.operation?.snapshot?.operationId?.value, fixtureId);
assert.equal(activeStale.operation?.snapshot?.processed, fixtureCount);
assert.equal(activeStale.operation?.snapshot?.revision, maxU64 - 2n);
assert.equal(activeStale.operation?.snapshot?.total, undefined);
assert.equal(activeStale.operation?.registryVersion?.value, fixtureVersion);
assert.equal(activeStale.operation?.snapshot?.details?.typeUrl, fixtureTypeUrl);
assert.deepEqual(
  activeStale.operation?.snapshot?.details?.value,
  Uint8Array.of(8, 42),
);

const getUnknown = GetOperationResponse.decode(readPayload("get-unknown-any.bin"));
assert.equal(getUnknown.error, undefined);
assert.equal(getUnknown.operationId?.value, fixtureId);
assert.equal(getUnknown.processedSources, fixtureCount);
assert.equal(getUnknown.operation?.isStale, true);
assert.equal(getUnknown.operation?.snapshot?.operationId?.value, fixtureId);
assert.equal(getUnknown.operation?.snapshot?.processed, fixtureCount);
assert.equal(getUnknown.operation?.snapshot?.details?.typeUrl, fixtureTypeUrl);
assert.deepEqual(
  getUnknown.operation?.snapshot?.details?.value,
  Uint8Array.of(8, 42),
);

const page1 = ListOperationsResponse.decode(readPayload("list-page1.bin"));
assert.equal(page1.error, undefined);
assert.equal(page1.operations.length, 2);
assert.ok(page1.nextPageToken.length > 0);
assert.equal(page1.operations[0]?.snapshot?.operationId?.value, fixtureId);
assert.equal(
  page1.operations[1]?.snapshot?.status,
  OperationStatus.OPERATION_STATUS_INTERRUPTED,
);

const page2 = ListOperationsResponse.decode(readPayload("list-page2.bin"));
assert.equal(page2.error, undefined);
assert.equal(page2.operations.length, 2);
assert.equal(page2.nextPageToken, "");
assert.equal(
  page2.operations[0]?.snapshot?.status,
  OperationStatus.OPERATION_STATUS_FAILED,
);
assert.equal(
  page2.operations[0]?.snapshot?.error?.code,
  ErrorCode.ERROR_CODE_UNAVAILABLE,
);
assert.equal(
  page2.operations[0]?.snapshot?.error?.message,
  "operation failed: upstream unavailable",
);
assert.equal(
  page2.operations[1]?.snapshot?.status,
  OperationStatus.OPERATION_STATUS_COMPLETED,
);

console.log("BFF contract verification passed: 9 responses decoded and checked.");
