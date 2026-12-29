import { operation } from "http-contracts";
import {
  LoadSummary,
  type Operation,
  OperationStatus,
  type StatusChanged,
} from "rpc-contracts";
import { safeFailure } from "../../errors.js";

function summary(details: StatusChanged["details"]) {
  if (details?.typeUrl !== "type.googleapis.com/telegram.v1.LoadSummary")
    return null;
  let data: LoadSummary;
  try {
    data = LoadSummary.decode(details.value);
  } catch {
    return null;
  }
  return {
    channels_with_data: String(data.channelsWithData),
    channels_empty: String(data.channelsEmpty),
    channels_partial: String(data.channelsPartial),
    channels_failed: String(data.channelsFailed),
    messages_received: String(data.messagesReceived),
    messages_created: String(data.messagesCreated),
    messages_updated: String(data.messagesUpdated),
    messages_unchanged: String(data.messagesUnchanged),
    messages_failed: String(data.messagesFailed),
    messages_outcome_unknown: String(data.messagesOutcomeUnknown),
    attachments_saved: String(data.attachmentsSaved),
    attachments_failed: String(data.attachmentsFailed),
    attachments_bytes: String(data.attachmentsBytes),
  };
}

export function mapOperation({
  snapshot: s,
  isStale,
  registryVersion,
}: Operation) {
  if (!s) throw new Error("Missing snapshot");
  return operation.parse({
    operation_id: s.operationId?.value,
    registry_version: registryVersion?.value,
    status: OperationStatus[s.status]?.replace(/^OPERATION_STATUS_/, ""),
    revision: String(s.revision),
    is_stale: isStale,
    processed: String(s.processed),
    total: s.total?.toString() ?? null,
    created_at: s.createdAt?.toISOString(),
    observed_at: s.observedAt?.toISOString(),
    started_at: s.startedAt?.toISOString() ?? null,
    finished_at: s.finishedAt?.toISOString() ?? null,
    summary: summary(s.details),
    error: s.error ? safeFailure(s.error) : null,
  });
}
