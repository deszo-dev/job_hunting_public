import {
  activeResponse,
  historyResponse,
  httpError,
  operation,
  storageSummary,
  uint64,
} from "http-contracts";
import * as examples from "http-contracts/fixtures";
import { expect, it } from "vitest";
import { config } from "../src/config.js";

it("для 409 обязателен active_operation_id, для остальных ошибок поле отсутствует", () => {
  if (examples.conflict.code !== "ALREADY_EXISTS") throw Error();
  const { active_operation_id, ...rest } = examples.conflict;
  expect(httpError.safeParse(rest).success).toBe(false);
  expect(
    httpError.safeParse({ ...examples.timeout, active_operation_id }).success,
  ).toBe(false);
});
it("проверяет границы uint64 без преобразования в number", () => {
  expect(uint64.parse("18446744073709551615")).toBe("18446744073709551615");
  for (const value of [
    0,
    -1,
    "-1",
    "01",
    "1e2",
    "18446744073709551616",
    null,
  ]) {
    expect(uint64.safeParse(value).success).toBe(false);
  }
});
it("WebApp различает пустые данные, неизвестные метрики и отказ", () => {
  expect(activeResponse.parse(examples.inactive).operation).toBeNull();
  expect(operation.parse(examples.unknownDetails).summary).toBeNull();
  expect(
    historyResponse.parse(examples.history).operations.map((x) => x.status),
  ).toEqual(["PARTIALLY_COMPLETED", "FAILED"]);
  expect(storageSummary.safeParse(examples.unavailable).success).toBe(false);
  expect(storageSummary.parse(examples.emptyStorage).originals).toBe("0");
});
it("проверяет конфигурацию локального запуска", () => {
  expect(config.parse({}).BFF_RPC_TIMEOUT_MS).toBe(5000);
  for (const env of [
    { BFF_PORT: "65536" },
    { BFF_RPC_TIMEOUT_MS: "0" },
    { BFF_NATS_URL: "https://unexpected" },
    { BFF_NATS_URL: "nats:bad" },
  ]) {
    expect(config.safeParse(env).success).toBe(false);
  }
});
