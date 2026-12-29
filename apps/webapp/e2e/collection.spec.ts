import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { headers } from "@nats-io/transport-node";
import { expect, test } from "@playwright/test";
import { accepted, failed, storage } from "http-contracts/fixtures";
import {
  CreateOperationRequest,
  CreateOperationResponse,
  ErrorCode as E,
  GetActiveOperationResponse,
  GetOperationRequest,
  GetOperationResponse,
  GetSummaryResponse,
  ListOperationsResponse,
  LoadSummary,
  type Operation,
  OperationStatus as S,
} from "rpc-contracts";
import { withStand } from "./stand.js";

const id = { value: accepted.operation_id };
const details = {
  typeUrl: "type.googleapis.com/telegram.v1.LoadSummary",
  value: LoadSummary.encode({
    ...LoadSummary.decode(new Uint8Array()),
    channelsWithData: 3n,
    channelsFailed: 1n,
    messagesReceived: 136n,
    messagesCreated: 124n,
    messagesUnchanged: 12n,
    attachmentsSaved: 24n,
    attachmentsBytes: 812345n,
  }).finish(),
};
function snapshot(status: S): Operation {
  const pending = status === S.OPERATION_STATUS_PENDING;
  const running = status === S.OPERATION_STATUS_RUNNING;
  const failedRun = status === S.OPERATION_STATUS_FAILED;
  return {
    registryVersion: { value: "v1" },
    isStale: running,
    snapshot: {
      executor: "telegram",
      operationType: "load",
      operationId: failedRun ? { value: failed.operation_id } : id,
      status,
      revision: pending ? 0n : running ? 1n : 2n,
      processed: pending ? 0n : running ? 3n : 4n,
      total: pending || running ? undefined : 4n,
      createdAt: new Date(
        failedRun ? "2026-12-01T09:00:00Z" : "2026-12-02T09:00:00Z",
      ),
      startedAt: undefined,
      observedAt: new Date("2026-12-02T09:05:00Z"),
      finishedAt:
        pending || running ? undefined : new Date("2026-12-02T09:05:00Z"),
      error: failedRun
        ? { code: E.ERROR_CODE_INTERNAL, message: "test" }
        : undefined,
      details: pending
        ? undefined
        : running
          ? { ...details, typeUrl: "type.googleapis.com/future.Detail" }
          : details,
    },
  };
}

test("локальная SPA → BFF → Core NATS", async ({ page }, info) => {
  await withStand(async (url, nc) => {
    let active: Operation | undefined;
    let result = snapshot(S.OPERATION_STATUS_PENDING);
    let storageError = false;
    let reset = false;
    const keys: string[] = [];
    const reads: string[] = [];
    const polls: number[] = [];
    nc.subscribe("rpc.>", {
      callback: (_, msg) => {
        const h = headers();
        h.set("Nats-Msg-Id", randomUUID());
        const reply = (data: Uint8Array) => {
          msg.respond(data, { headers: h });
        };
        switch (msg.subject) {
          case "rpc.operations.v1.create": {
            keys.push(
              CreateOperationRequest.decode(msg.data).requestId?.value ?? "",
            );
            if (keys.length === 1) return; // RPC принят, ответ потерян
            const conflict = keys.length === 3;
            active = result;
            return reply(
              CreateOperationResponse.encode({
                operationId: conflict ? undefined : id,
                activeOperationId: conflict ? id : undefined,
                error: conflict
                  ? { code: E.ERROR_CODE_ALREADY_EXISTS, message: "test" }
                  : undefined,
              }).finish(),
            );
          }
          case "rpc.operations.v1.get_active":
            polls.push(Date.now());
            return reply(
              GetActiveOperationResponse.encode({
                operation: active,
                error: undefined,
              }).finish(),
            );
          case "rpc.operations.v1.get":
            reads.push(
              GetOperationRequest.decode(msg.data).operationId?.value ?? "",
            );
            return reply(
              GetOperationResponse.encode(
                reset
                  ? {
                      operationId: undefined,
                      processedSources: 0n,
                      operation: undefined,
                      error: { code: E.ERROR_CODE_NOT_FOUND, message: "test" },
                    }
                  : {
                      operationId: id,
                      operation: result,
                      processedSources: result.snapshot?.processed ?? 0n,
                      error: undefined,
                    },
              ).finish(),
            );
          case "rpc.operations.v1.list":
            return reply(
              ListOperationsResponse.encode({
                operations: reset
                  ? []
                  : [
                      ...(keys.length >= 2 ? [result] : []),
                      snapshot(S.OPERATION_STATUS_FAILED),
                    ],
                nextPageToken: "",
                error: undefined,
              }).finish(),
            );
          case "rpc.originals.v1.get_summary":
            return reply(
              GetSummaryResponse.encode({
                sources: 8n,
                originals: 2105n,
                updates: 3n,
                contentBytes: 49032n,
                attachments: 28n,
                attachmentBytes: BigInt(storage.attachment_bytes),
                error: storageError
                  ? { code: E.ERROR_CODE_UNAVAILABLE, message: "test" }
                  : undefined,
              }).finish(),
            );
        }
      },
    });
    await nc.flush();
    const current = page.getByRole("region", { name: "Состояние выгрузки" });
    const start = page.getByRole("button", { name: "Запустить выгрузку" });
    const errors: string[] = [];
    page.on("pageerror", (error) => errors.push(error.message));
    const denied = await page.request.get(
      new URL("/api/operations/active", url).href,
      { headers: { Origin: "https://external.invalid" } },
    );
    expect(denied.status()).toBe(403);
    await page.goto(url);
    await expect(start).toBeEnabled();
    await expect(page.locator("html")).toHaveAttribute(
      "data-mantine-color-scheme",
      "dark",
    );
    await page.keyboard.press("Tab");
    await expect(start).toBeFocused();
    await page.keyboard.press("Enter");
    await expect(page.getByText(/Запуск не подтверждён/)).toBeVisible();
    await page.reload();
    await expect(current).toContainText("Нет активной выгрузки");
    expect(keys).toHaveLength(1);
    await page.getByRole("button", { name: "Повторить запрос" }).click();
    await expect(current).toContainText("В очереди");
    expect(keys[1]).toBe(keys[0]);
    await page.reload();
    await expect(current).toContainText("В очереди");
    await expect(start).toBeDisabled();
    const initial = polls.length;
    active = result = snapshot(S.OPERATION_STATUS_RUNNING);
    await expect(current).toContainText("Данные устарели", { timeout: 8000 });
    await expect(current).toContainText("Выполняется");
    await expect(page.getByRole("article").first()).toContainText(
      "Выполняется",
    );
    await expect(current).toContainText("всего неизвестно");
    await expect(page.getByText("Сводка запуска недоступна")).toBeVisible();
    active = undefined;
    result = snapshot(S.OPERATION_STATUS_PARTIALLY_COMPLETED);
    await expect(current).toContainText("Завершена частично", {
      timeout: 8000,
    });
    await expect(page.getByRole("article").first()).toContainText(
      "Завершена частично",
    );
    expect(reads).toEqual([id.value, id.value]);
    expect(polls.length).toBe(initial + 2);
    const [a = 0, b = 0, c = 0] = polls.slice(-3);
    console.log("Интервалы опроса (мс)", b - a, c - b);
    for (const interval of [b - a, c - b]) {
      expect(interval).toBeGreaterThanOrEqual(4900);
      expect(interval).toBeLessThan(7000);
    }
    for (const width of [1366, 375]) {
      await page.setViewportSize({ width, height: 900 });
      expect(
        await page.evaluate(() => document.documentElement.scrollWidth),
      ).toBe(width);
      await page.screenshot({
        path: info.outputPath(`summary-${width}.png`),
        fullPage: true,
      });
    }
    await delay(5500);
    expect(polls.length).toBe(initial + 2);
    expect(reads).toHaveLength(2);
    storageError = true;
    await page.reload();
    await expect(current).toContainText("Завершена частично");
    await expect(page.getByText("Сервис недоступен.")).toBeVisible();
    await expect(page.getByText("124", { exact: true })).toBeVisible();
    result = snapshot(S.OPERATION_STATUS_PENDING);
    const conflict = page.waitForResponse((r) => r.status() === 409);
    await start.click();
    await conflict;
    await expect(current).toContainText("В очереди");
    active = undefined;
    result = snapshot(S.OPERATION_STATUS_INTERRUPTED);
    await page.reload();
    await expect(current).toContainText("Прервана");
    // Потерянная при сбросе БД операция не должна навсегда блокировать новый запуск.
    reset = true;
    storageError = false;
    const missing = page.waitForResponse(
      (r) => r.status() === 404 && r.url().endsWith(id.value),
    );
    await page.reload();
    await missing;
    await expect(current).toContainText("Нет активной выгрузки");
    await expect(start).toBeEnabled();
    expect(keys).toHaveLength(3);
    expect(keys[2]).not.toBe(keys[0]);
    expect(errors).toEqual([]);
  });
});
