import { NoRespondersError, TimeoutError } from "@nats-io/nats-core";
import {
  FastifyAdapter,
  type NestFastifyApplication,
} from "@nestjs/platform-fastify";
import { Test } from "@nestjs/testing";
import { Logger } from "nestjs-pino";
import {
  CreateOperationRequest,
  CreateOperationResponse,
  ErrorCode as E,
  GetActiveOperationResponse,
  GetOperationResponse,
  GetSummaryResponse,
  ListOperationsRequest,
  ListOperationsResponse,
  LoadSummary,
  type Operation,
  OperationStatus as S,
} from "rpc-contracts";
import {
  afterAll,
  beforeAll,
  beforeEach,
  describe,
  expect,
  it,
  vi,
} from "vitest";
import { AppModule, configure } from "../src/app.js";
import { CoreRpc } from "../src/clients/core.js";

const id = "5ba6ca2f-e8d4-46ed-a9de-506d55c73c04";
const intent = { request_id: "intent-A_42" };
const secret = "https://private.invalid/?X-Amz-Signature=secret";
const operation: Operation = {
  isStale: true,
  registryVersion: { value: "v1" },
  snapshot: {
    operationId: { value: id },
    executor: "telegram",
    operationType: "load",
    status: S.OPERATION_STATUS_RUNNING,
    createdAt: new Date(0),
    observedAt: new Date(1),
    startedAt: new Date(0),
    finishedAt: undefined,
    revision: 18446744073709551615n,
    processed: 9007199254740993n,
    details: {
      typeUrl: "type.googleapis.com/future.Detail",
      value: Buffer.from(secret),
    },
    error: undefined,
  },
};
const request =
  vi.fn<(subject: string, data: Uint8Array) => Promise<Uint8Array>>();
let app: NestFastifyApplication;
const warn = vi.fn();
const create = () =>
  app.inject({ method: "POST", url: "/api/operations", payload: intent });
const get = (url: string) => app.inject({ method: "GET", url: `/api/${url}` });

beforeAll(async () => {
  const module = await Test.createTestingModule({ imports: [AppModule] })
    .overrideProvider(CoreRpc)
    .useValue({ request })
    .compile();
  app = module.createNestApplication<NestFastifyApplication>(
    new FastifyAdapter(),
    { logger: false },
  );
  vi.spyOn(app.get(Logger), "warn").mockImplementation(warn);
  configure(app);
  await app.init();
});
afterAll(async () => {
  await app?.close();
});
beforeEach(() => {
  request.mockReset();
  warn.mockClear();
});

describe("локальная граница", () => {
  const post = (headers: Record<string, string>) =>
    app.inject({
      method: "POST",
      url: "/api/operations",
      headers,
      payload: intent,
    });
  it.each([
    {
      host: "rebind.invalid:3000",
      "x-forwarded-host": "localhost",
      forwarded: "host=127.0.0.1",
    },
    { host: "localhost.invalid", origin: "http://localhost" },
    { host: "127.0.0.1:65536" },
    { host: "localhost:0" },
    { host: "localhost", ":authority": "rebind.invalid" },
    { host: "127.0.0.1", origin: "https://rebind.invalid" },
    { host: "localhost", origin: "null" },
    { host: "localhost", origin: "" },
    { host: "localhost", origin: "http://localhost@rebind.invalid" },
    { host: "localhost", origin: "http://127.0.0.1/path" },
    { host: "localhost", origin: "http://127.0.0.1:65536" },
  ])("отклоняет %j до RPC", async (headers) => {
    const r = await post(headers);
    expect(r.statusCode).toBe(403);
    expect(r.json().code).toBe("FORBIDDEN");
    expect(request).not.toHaveBeenCalled();
  });
  it.each([
    { host: "localhost" },
    { host: "localhost:5173", origin: "http://localhost:5173" },
    {
      host: "127.0.0.1:3000",
      origin: "http://localhost:5173",
      "x-forwarded-host": "rebind.invalid",
    },
    { host: "LOCALHOST", origin: "https://127.0.0.1:65535" },
  ])("принимает локальный запрос %j", async (headers) => {
    request.mockResolvedValue(
      CreateOperationResponse.encode({
        operationId: { value: id },
        error: undefined,
        activeOperationId: undefined,
      }).finish(),
    );
    expect((await post(headers)).statusCode).toBe(202);
    expect(request).toHaveBeenCalledTimes(1);
  });
  it("проверяет Host и при чтении", async () => {
    const r = await app.inject({
      method: "GET",
      url: "/api/storage/summary",
      headers: { host: "rebind.invalid" },
    });
    expect(r.statusCode).toBe(403);
    expect(request).not.toHaveBeenCalled();
  });
});

describe("HTTP → Core RPC", () => {
  it("пишет тот же ID ошибки без входных данных и служебного текста", async () => {
    request.mockRejectedValue(new Error(secret));
    const r = await app.inject({
      method: "POST",
      url: "/api/operations",
      headers: { authorization: secret },
      payload: intent,
    });
    expect(r.statusCode).toBe(500);
    expect(warn.mock.calls).toEqual([
      [
        {
          event: "http_error",
          status: 500,
          code: "INTERNAL",
          request_id: r.json().request_id,
        },
      ],
    ]);
  });
  it("GET с неизвестным Any возвращает сохранённую версию реестра", async () => {
    request.mockResolvedValue(
      GetOperationResponse.encode({
        operation: { ...operation, registryVersion: { value: "snapshot-42" } },
        processedSources: 9007199254740993n,
        operationId: { value: id },
        error: undefined,
      }).finish(),
    );
    expect((await get(`operations/${id}`)).json()).toMatchObject({
      registry_version: "snapshot-42",
      summary: null,
    });
  });
  it("не подменяет отсутствующую версию", async () => {
    request.mockResolvedValue(
      GetActiveOperationResponse.encode({
        operation: { ...operation, registryVersion: undefined },
        error: undefined,
      }).finish(),
    );
    expect((await get("operations/active")).statusCode).toBe(500);
  });
  it("не раскрывает ошибку разбора Fastify", async () => {
    const r = await app.inject({
      method: "POST",
      url: "/api/operations",
      headers: { "content-type": "application/json" },
      payload: '{"private":',
    });
    expect(r.statusCode).toBe(400);
    expect(r.json()).toMatchObject({ code: "INVALID_ARGUMENT" });
    expect(r.body).not.toContain("private");
    expect(request).not.toHaveBeenCalled();
  });
  it("не подставляет в 409 отсутствующий или недопустимый UUID", async () => {
    request.mockResolvedValue(
      CreateOperationResponse.encode({
        operationId: undefined,
        activeOperationId: { value: secret },
        error: { code: E.ERROR_CODE_ALREADY_EXISTS, message: secret },
      }).finish(),
    );
    const r = await create();
    expect(r.statusCode).toBe(500);
    expect(r.body).not.toContain("private");
  });
  it("сохраняет нулевой total, скрывает битый Any и служебный текст снимка", async () => {
    if (!operation.snapshot) throw Error();
    request.mockResolvedValue(
      ListOperationsResponse.encode({
        nextPageToken: "",
        error: undefined,
        operations: [
          {
            isStale: false,
            registryVersion: operation.registryVersion,
            snapshot: {
              ...operation.snapshot,
              status: S.OPERATION_STATUS_FAILED,
              finishedAt: new Date(1),
              processed: 0n,
              total: 0n,
              details: {
                typeUrl: "type.googleapis.com/telegram.v1.LoadSummary",
                value: Uint8Array.of(255),
              },
              error: { code: E.ERROR_CODE_INTERNAL, message: secret },
            },
          },
        ],
      }).finish(),
    );
    const r = await get("operations");
    expect(r.json().operations[0]).toMatchObject({
      status: "FAILED",
      processed: "0",
      total: "0",
      summary: null,
      error: { code: "INTERNAL" },
    });
    expect(r.body).not.toContain("private");
  });
  it("валидация не меняет байты ключа намерения", async () => {
    const payload = { request_id: " исходное намерение " };
    request.mockResolvedValue(
      CreateOperationResponse.encode({
        operationId: { value: id },
        activeOperationId: undefined,
        error: undefined,
      }).finish(),
    );
    expect(
      (await app.inject({ method: "POST", url: "/api/operations", payload }))
        .statusCode,
    ).toBe(202);
    expect(
      CreateOperationRequest.decode(
        request.mock.calls[0]?.[1] ?? new Uint8Array(),
      ).requestId?.value,
    ).toBe(payload.request_id);
  });
  it("передаёт исходный request_id один раз и возвращает operation_id", async () => {
    request.mockResolvedValue(
      CreateOperationResponse.encode({
        operationId: { value: id },
        activeOperationId: undefined,
        error: undefined,
      }).finish(),
    );
    const reply = await create();
    expect(reply.statusCode).toBe(202);
    expect(reply.json()).toEqual({ operation_id: id });
    expect(request).toHaveBeenCalledTimes(1);
    expect(request.mock.calls[0]?.[0]).toBe("rpc.operations.v1.create");
    expect(
      CreateOperationRequest.decode(
        request.mock.calls[0]?.[1] ?? new Uint8Array(),
      ),
    ).toEqual({
      requestId: { value: intent.request_id },
      executor: "telegram",
      operationType: "load",
    });
  });
  it("409 указывает активную операцию", async () => {
    request.mockResolvedValue(
      CreateOperationResponse.encode({
        operationId: undefined,
        activeOperationId: { value: id },
        error: { code: E.ERROR_CODE_ALREADY_EXISTS, message: secret },
      }).finish(),
    );
    const reply = await create();
    expect(reply.statusCode).toBe(409);
    expect(reply.json()).toMatchObject({
      code: "ALREADY_EXISTS",
      active_operation_id: id,
    });
    expect(reply.body).not.toContain("private");
  });
  it.each([
    [new TimeoutError(), 504],
    [new NoRespondersError("test"), 503],
  ])("нет скрытого повтора %s", async (error, status) => {
    request.mockRejectedValue(error);
    expect((await create()).statusCode).toBe(status);
    expect(request).toHaveBeenCalledTimes(1);
  });
  it("отклоняет плохие запросы до RPC", async () => {
    for (const payload of [
      {},
      { request_id: "" },
      { ...intent, channels: [1] },
      { request_id: "a".repeat(2049) },
    ]) {
      const r = await app.inject({
        method: "POST",
        url: "/api/operations",
        payload,
      });
      expect(r.statusCode).toBe(400);
      expect(r.json().code).toBe("INVALID_ARGUMENT");
    }
    for (const path of [
      "operations/not-id",
      "operations?page_size=0",
      "operations?page_size=101",
      "operations?page_size=1.0",
      "operations?page_size=1&page_size=2",
      "operations?extra=1",
      "storage/summary?platform=telegram",
    ]) {
      expect((await get(path)).statusCode, path).toBe(400);
    }
    expect(request).not.toHaveBeenCalled();
  });
  it("нет активной операции", async () => {
    request.mockResolvedValue(new Uint8Array());
    expect((await get("operations/active")).json()).toEqual({
      operation: null,
    });
    expect(request).toHaveBeenCalledWith(
      "rpc.operations.v1.get_active",
      new Uint8Array(),
    );
  });
  it("неизвестный Any не скрывает прогресс, неизвестный total не равен 0", async () => {
    request.mockResolvedValue(
      GetActiveOperationResponse.encode({
        operation,
        error: undefined,
      }).finish(),
    );
    const r = await get("operations/active");
    expect(r.json().operation).toEqual({
      operation_id: id,
      registry_version: "v1",
      status: "RUNNING",
      is_stale: true,
      processed: "9007199254740993",
      revision: "18446744073709551615",
      total: null,
      created_at: new Date(0).toISOString(),
      observed_at: new Date(1).toISOString(),
      started_at: new Date(0).toISOString(),
      finished_at: null,
      summary: null,
      error: null,
    });
  });
  it("возвращает сводку запуска без обращения к Storage", async () => {
    const details = {
      typeUrl: "type.googleapis.com/telegram.v1.LoadSummary",
      value: LoadSummary.encode({
        ...LoadSummary.decode(new Uint8Array()),
        attachmentsBytes: 18446744073709551615n,
        messagesOutcomeUnknown: 3n,
      }).finish(),
    };
    if (!operation.snapshot) throw Error();
    request.mockResolvedValue(
      GetOperationResponse.encode({
        operation: {
          ...operation,
          snapshot: {
            ...operation.snapshot,
            details,
            total: 9007199254740993n,
          },
        },
        processedSources: operation.snapshot.processed,
        operationId: { value: id },
        error: undefined,
      }).finish(),
    );
    const r = await get(`operations/${id}`);
    expect(r.json()).toMatchObject({
      operation_id: id,
      total: "9007199254740993",
      summary: {
        attachments_bytes: "18446744073709551615",
        messages_outcome_unknown: "3",
        channels_partial: "0",
      },
    });
    expect(request).toHaveBeenCalledTimes(1);
  });
  it("передаёт токен и размер, сохраняет порядок и конец истории", async () => {
    request.mockResolvedValue(
      ListOperationsResponse.encode({
        operations: [operation],
        nextPageToken: "",
        error: undefined,
      }).finish(),
    );
    const r = await get("operations?page_size=1&page_token=v1.test");
    expect(r.json()).toMatchObject({
      operations: [{ operation_id: id, registry_version: "v1", summary: null }],
      next_page_token: "",
    });
    expect(
      ListOperationsRequest.decode(
        request.mock.calls[0]?.[1] ?? new Uint8Array(),
      ),
    ).toEqual({ pageSize: 1, pageToken: "v1.test" });
  });
  it.each([
    [E.ERROR_CODE_INVALID_ARGUMENT, 400],
    [E.ERROR_CODE_NOT_FOUND, 404],
    [E.ERROR_CODE_INTERNAL, 500],
    [E.ERROR_CODE_UNSPECIFIED, 500],
    [E.UNRECOGNIZED, 500],
    [E.ERROR_CODE_UNAVAILABLE, 503],
    [E.ERROR_CODE_DEADLINE_EXCEEDED, 504],
  ])("ошибка %s без ложных нулей и служебного текста", async (code, status) => {
    request.mockResolvedValue(
      GetSummaryResponse.encode({
        ...GetSummaryResponse.decode(new Uint8Array()),
        error: { code, message: secret },
      }).finish(),
    );
    const r = await get("storage/summary");
    expect(r.statusCode).toBe(status);
    expect(Object.keys(r.json()).sort()).toEqual([
      "code",
      "message",
      "request_id",
    ]);
    expect(r.body).not.toContain("private");
  });
  it("не выдаёт повреждённый результат за успех", async () => {
    request.mockResolvedValue(new Uint8Array());
    expect((await create()).statusCode).toBe(500);
    expect((await get(`operations/${id}`)).statusCode).toBe(500);
    request.mockResolvedValue(Uint8Array.of(255));
    expect((await get("storage/summary")).statusCode).toBe(500);
  });
  it("сводка Storage не вызывает Operations", async () => {
    request.mockResolvedValue(
      GetSummaryResponse.encode({
        ...GetSummaryResponse.decode(new Uint8Array()),
        updates: 9007199254740993n,
      }).finish(),
    );
    const r = await get("storage/summary");
    expect(r.json()).toEqual({
      sources: "0",
      originals: "0",
      updates: "9007199254740993",
      content_bytes: "0",
      attachments: "0",
      attachment_bytes: "0",
    });
    expect(request).toHaveBeenCalledTimes(1);
    expect(request).toHaveBeenCalledWith(
      "rpc.originals.v1.get_summary",
      new Uint8Array(),
    );
  });
});
