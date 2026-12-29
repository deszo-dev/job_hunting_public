import type { IncomingHttpHeaders } from "node:http";
import type { CanActivate, ExecutionContext } from "@nestjs/common";

function localAuthority(value: string | string[] | undefined) {
  if (typeof value !== "string") return false;
  const match = /^(?:localhost|127\.0\.0\.1)(?::([1-9]\d{0,4}))?$/i.exec(value);
  return (
    match !== null && (match[1] === undefined || Number(match[1]) <= 65535)
  );
}

export class LocalGuard implements CanActivate {
  canActivate(context: ExecutionContext) {
    // Проверяем полученные заголовки, без X-Forwarded-Host и Forwarded.
    const { raw } = context
      .switchToHttp()
      .getRequest<{ raw: { headers: IncomingHttpHeaders } }>();
    const { host, origin, ":authority": authority } = raw.headers;
    if (!localAuthority(authority ?? host)) return false;
    if (host !== undefined && !localAuthority(host)) return false;

    // Локальный прокси может менять Host и сохранять Origin WebApp.
    if (origin === undefined) return true;
    const match = /^https?:\/\/(.+)$/i.exec(origin);
    return localAuthority(match?.[1]);
  }
}
