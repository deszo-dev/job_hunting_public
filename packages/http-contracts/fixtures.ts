import {
  activeResponse,
  createRequest,
  createResponse,
  historyResponse,
  httpError,
  operation,
  storageSummary,
} from "./index.js";

export const start = createRequest.parse({
  request_id: "55b8d97a-88e2-440e-861f-3d0fd079621e",
});
export const accepted = createResponse.parse({
  operation_id: "5ba6ca2f-e8d4-46ed-a9de-506d55c73c04",
});
export const inactive = activeResponse.parse({ operation: null });
export const pending = operation.parse({
  ...accepted,
  status: "PENDING",
  registry_version: "v1",
  revision: "0",
  processed: "0",
  total: null,
  created_at: "2026-12-01T12:00:00.000Z",
  observed_at: "2026-12-01T12:00:00.000Z",
  started_at: null,
  finished_at: null,
  is_stale: false,
  summary: null,
  error: null,
});
export const running = operation.parse({
  ...pending,
  status: "RUNNING",
  revision: "1",
  processed: "1",
  started_at: "2026-12-01T12:00:01.000Z",
  observed_at: "2026-12-01T12:00:03.000Z",
  summary: {
    channels_with_data: "1",
    channels_partial: "0",
    channels_empty: "0",
    channels_failed: "0",
    messages_received: "3",
    messages_created: "2",
    messages_updated: "0",
    messages_unchanged: "1",
    messages_failed: "0",
    messages_outcome_unknown: "0",
    attachments_saved: "1",
    attachments_failed: "0",
    attachments_bytes: "1024",
  },
});
export const stale = activeResponse.parse({
  operation: { ...running, is_stale: true },
});
export const unknownDetails = operation.parse({ ...running, summary: null });
export const completed = operation.parse({
  ...running,
  status: "COMPLETED",
  revision: "2",
  total: "1",
  observed_at: "2026-12-01T12:00:05.000Z",
  finished_at: "2026-12-01T12:00:05.000Z",
});
export const partial = operation.parse({
  ...completed,
  status: "PARTIALLY_COMPLETED",
  processed: "2",
  total: "2",
  summary: { ...completed.summary, channels_failed: "1" },
});
export const failed = operation.parse({
  ...completed,
  operation_id: "c836f289-e8bc-49bf-9d5a-ce30609c0140",
  status: "FAILED",
  error: { code: "INTERNAL", message: "Ошибка обработки." },
});
export const history = historyResponse.parse({
  operations: [partial, failed],
  next_page_token: "",
});
export const emptyHistory = historyResponse.parse({
  operations: [],
  next_page_token: "",
});
export const emptyStorage = storageSummary.parse({
  sources: "0",
  originals: "0",
  updates: "0",
  content_bytes: "0",
  attachments: "0",
  attachment_bytes: "0",
});
export const storage = storageSummary.parse({
  sources: "8",
  originals: "105",
  updates: "3",
  content_bytes: "49032",
  attachments: "28",
  attachment_bytes: "9007199254740993",
});
const request_id = "93c1484a-a191-4601-8899-b3ff0e008e72";
export const conflict = httpError.parse({
  request_id,
  code: "ALREADY_EXISTS",
  message: "Выгрузка уже выполняется.",
  active_operation_id: accepted.operation_id,
});
export const timeout = httpError.parse({
  request_id,
  code: "DEADLINE_EXCEEDED",
  message: "Время ожидания ответа истекло.",
});
export const unavailable = httpError.parse({
  request_id,
  code: "UNAVAILABLE",
  message: "Сервис недоступен.",
});
