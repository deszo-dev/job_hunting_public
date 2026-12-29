import { randomUUID } from "node:crypto";
import {
  ClosedConnectionError,
  ConnectionError,
  DrainingConnectionError,
  NoRespondersError,
  RequestError,
  TimeoutError,
} from "@nats-io/nats-core";
import {
  type ArgumentsHost,
  Catch,
  type ExceptionFilter,
  HttpException,
} from "@nestjs/common";
import { type HttpError, httpError, operationId } from "http-contracts";
import type { Logger } from "nestjs-pino";
import { ErrorCode as E, type Error as RpcError } from "rpc-contracts";

const errors = {
  INVALID_ARGUMENT: [400, "Некорректный запрос."],
  FORBIDDEN: [403, "Запрос разрешён только локальному приложению."],
  NOT_FOUND: [404, "Ресурс не найден."],
  ALREADY_EXISTS: [409, "Выгрузка уже выполняется."],
  UNAVAILABLE: [503, "Сервис недоступен."],
  DEADLINE_EXCEEDED: [504, "Время ожидания ответа истекло."],
  INTERNAL: [500, "Ошибка обработки."],
} as const;

type Code = HttpError["code"];
const codes: Partial<Record<E, Code>> = {
  [E.ERROR_CODE_INVALID_ARGUMENT]: "INVALID_ARGUMENT",
  [E.ERROR_CODE_NOT_FOUND]: "NOT_FOUND",
  [E.ERROR_CODE_ALREADY_EXISTS]: "ALREADY_EXISTS",
  [E.ERROR_CODE_UNAVAILABLE]: "UNAVAILABLE",
  [E.ERROR_CODE_DEADLINE_EXCEEDED]: "DEADLINE_EXCEEDED",
};
export function safeFailure(error: RpcError) {
  const code = codes[error.code] ?? "INTERNAL";
  return { code, message: errors[code][1] };
}
class Failure extends Error {
  constructor(
    readonly code: Code,
    readonly activeId?: string,
  ) {
    super(code);
  }
}

export function checkRpc(error: RpcError | undefined, activeId?: string) {
  if (!error) return;
  const { code } = safeFailure(error);
  if (code === "ALREADY_EXISTS")
    throw new Failure(code, operationId.parse(activeId));
  throw new Failure(code);
}

function classify(error: unknown): Failure {
  if (error instanceof Failure) return error;
  if (
    error instanceof TimeoutError ||
    (error instanceof RequestError && error.cause instanceof TimeoutError)
  )
    return new Failure("DEADLINE_EXCEEDED");
  if (
    error instanceof NoRespondersError ||
    error instanceof ConnectionError ||
    error instanceof ClosedConnectionError ||
    error instanceof DrainingConnectionError ||
    error instanceof RequestError
  )
    return new Failure("UNAVAILABLE");
  if (error instanceof HttpException) {
    if (error.getStatus() === 403) return new Failure("FORBIDDEN");
    if (error.getStatus() === 404) return new Failure("NOT_FOUND");
    if (error.getStatus() >= 400 && error.getStatus() < 500)
      return new Failure("INVALID_ARGUMENT");
  }
  return new Failure("INTERNAL");
}

@Catch()
export class HttpErrors implements ExceptionFilter {
  constructor(private readonly logger: Logger) {}
  catch(error: unknown, host: ArgumentsHost) {
    const { code, activeId } = classify(error);
    const [status, message] = errors[code];
    const body = httpError.parse({
      code,
      message,
      request_id: randomUUID(),
      ...(activeId && { active_operation_id: activeId }),
    });
    this.logger.warn({
      event: "http_error",
      request_id: body.request_id,
      code,
      status,
    });
    const reply = host
      .switchToHttp()
      .getResponse<{ status(n: number): { send(value: HttpError): void } }>();
    reply.status(status).send(body);
  }
}
