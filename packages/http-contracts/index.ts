import { z } from "zod";

export const operationId = z.uuid().brand<"OperationId">();
export const requestId = z
  .string()
  .min(1)
  .max(2048)
  .refine(
    (value) =>
      value.trim().length > 0 &&
      !value.includes("\0") &&
      !/[\uD800-\uDFFF]/u.test(value) &&
      new TextEncoder().encode(value).length <= 2048,
  )
  .brand<"RequestId">();
export const uint64 = z
  .string()
  .max(20)
  .regex(/^(0|[1-9][0-9]*)$/)
  .refine(
    (value) =>
      value.length < 20 ||
      (value.length === 20 && value <= "18446744073709551615"),
  );
const pageToken = z
  .string()
  .max(1024)
  .regex(/^[A-Za-z0-9._~-]*$/);
export const noQuery = z.strictObject({});
export const createRequest = z.strictObject({ request_id: requestId });
export const createResponse = z.strictObject({ operation_id: operationId });
export const historyQuery = z.strictObject({
  page_size: z
    .string()
    .regex(/^(?:[1-9][0-9]?|100)$/)
    .optional(),
  page_token: pageToken.optional(),
});

export const failure = z.strictObject({
  code: z.enum([
    "INVALID_ARGUMENT",
    "FORBIDDEN",
    "NOT_FOUND",
    "ALREADY_EXISTS",
    "UNAVAILABLE",
    "DEADLINE_EXCEEDED",
    "INTERNAL",
  ]),
  message: z.string().min(1),
});
export const httpError = z.discriminatedUnion("code", [
  failure.extend({
    code: z.literal("ALREADY_EXISTS"),
    request_id: z.uuid(),
    active_operation_id: operationId,
  }),
  failure.extend({
    code: failure.shape.code.exclude(["ALREADY_EXISTS"]),
    request_id: z.uuid(),
  }),
]);
export const loadSummary = z.strictObject({
  channels_with_data: uint64,
  channels_empty: uint64,
  channels_partial: uint64,
  channels_failed: uint64,
  messages_received: uint64,
  messages_created: uint64,
  messages_updated: uint64,
  messages_unchanged: uint64,
  messages_failed: uint64,
  messages_outcome_unknown: uint64,
  attachments_saved: uint64,
  attachments_failed: uint64,
  attachments_bytes: uint64,
});
export const operation = z.strictObject({
  registry_version: z.string().min(1),
  operation_id: operationId,
  status: z.enum([
    "PENDING",
    "RUNNING",
    "COMPLETED",
    "PARTIALLY_COMPLETED",
    "FAILED",
    "INTERRUPTED",
  ]),
  is_stale: z.boolean(),
  revision: uint64,
  processed: uint64,
  total: uint64.nullable(),
  created_at: z.iso.datetime(),
  observed_at: z.iso.datetime(),
  started_at: z.iso.datetime().nullable(),
  finished_at: z.iso.datetime().nullable(),
  summary: loadSummary.nullable(),
  error: failure.nullable(),
});
export const activeResponse = z.strictObject({
  operation: operation.nullable(),
});
export const historyResponse = z.strictObject({
  operations: z.array(operation),
  next_page_token: pageToken,
});
export const storageSummary = z.strictObject({
  sources: uint64,
  originals: uint64,
  updates: uint64,
  content_bytes: uint64,
  attachments: uint64,
  attachment_bytes: uint64,
});

export type CreateRequest = z.infer<typeof createRequest>;
export type CreateResponse = z.infer<typeof createResponse>;
export type HistoryQuery = z.infer<typeof historyQuery>;
export type HistoryResponse = z.infer<typeof historyResponse>;
export type Operation = z.infer<typeof operation>;
export type OperationId = z.infer<typeof operationId>;
export type ActiveResponse = z.infer<typeof activeResponse>;
export type StorageSummary = z.infer<typeof storageSummary>;
export type HttpError = z.infer<typeof httpError>;
