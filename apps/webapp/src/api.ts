import {
  activeResponse,
  type CreateRequest,
  createRequest,
  createResponse,
  type HttpError,
  historyQuery,
  historyResponse,
  httpError,
  type OperationId,
  operation,
  storageSummary,
} from "http-contracts";
import type { z } from "zod";

export class ApiError extends Error {
  readonly code: HttpError["code"];
  constructor(
    readonly status: number,
    problem: HttpError,
  ) {
    super(problem.message);
    this.code = problem.code;
  }
}
async function request<T>(
  path: string,
  schema: z.ZodType<T>,
  signal?: AbortSignal,
  intent?: CreateRequest,
) {
  const timeout = AbortSignal.timeout(15000);
  const response = await fetch(`/api/${path}`, {
    signal: signal ? AbortSignal.any([signal, timeout]) : timeout,
    cache: "no-store",
    ...(intent && {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(createRequest.parse(intent)),
    }),
  }).catch(() => {
    throw new Error("Нет ответа от сервера.");
  });
  const body: unknown = await response.json().catch(() => null);
  if (!response.ok) {
    const parsed = httpError.safeParse(body);
    if (parsed.success) {
      const problem = parsed.data;
      if (
        intent &&
        response.status === 409 &&
        problem.code === "ALREADY_EXISTS"
      )
        return schema.parse({ operation_id: problem.active_operation_id });
      throw new ApiError(response.status, problem);
    }
  }
  const result = schema.safeParse(body);
  if (!result.success || response.status !== (intent ? 202 : 200))
    throw new Error("Некорректный ответ сервера.");
  return result.data;
}

export const api = {
  create: (intent: CreateRequest) =>
    request("operations", createResponse, undefined, intent),
  active: (signal: AbortSignal) =>
    request("operations/active", activeResponse, signal),
  async byId(id: OperationId, signal: AbortSignal) {
    const data = await request(`operations/${id}`, operation, signal);
    if (data.operation_id !== id)
      throw new Error("Получены данные другого запуска.");
    return data;
  },
  history: (token: string, signal: AbortSignal) => {
    const params = {
      page_size: "5",
      ...(token && { page_token: token }),
    };
    historyQuery.parse(params);
    return request(
      `operations?${new URLSearchParams(params)}`,
      historyResponse,
      signal,
    );
  },
  storage: (signal: AbortSignal) =>
    request("storage/summary", storageSummary, signal),
};
