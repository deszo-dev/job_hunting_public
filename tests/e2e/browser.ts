import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { setTimeout as delay } from "node:timers/promises";
import { connect } from "@nats-io/transport-node";
import { chromium, expect, type Page } from "@playwright/test";
import {
  activeResponse,
  createResponse,
  historyResponse,
  operation,
  storageSummary,
} from "http-contracts";
import { preview } from "vite";
import { executor, type Report } from "./executor.ts";

const completed = {
  channels_with_data: "2",
  channels_empty: "1",
  channels_partial: "0",
  channels_failed: "0",
  messages_received: "4",
  messages_created: "2",
  messages_updated: "1",
  messages_unchanged: "1",
  messages_failed: "0",
  messages_outcome_unknown: "0",
  attachments_saved: "0",
  attachments_failed: "0",
  attachments_bytes: "0",
};
const failure = {
  ...completed,
  channels_failed: "1",
  channels_with_data: "0",
  channels_empty: "0",
  messages_received: "0",
  messages_created: "0",
  messages_updated: "0",
  messages_unchanged: "0",
};
const storage = {
  sources: "2",
  originals: "4",
  updates: "1",
  content_bytes: "183",
  attachments: "0",
  attachment_bytes: "0",
};

async function scenario(
  page: Page,
  url: string,
  run: Awaited<ReturnType<typeof executor>>,
  previous: Report | null,
) {
  const failed = previous !== null;
  const current = page.getByRole("region", { name: "Состояние выгрузки" });
  const start = page.getByRole("button", { name: "Запустить выгрузку" });
  const history = page.getByRole("article");
  const summary = page.getByRole("region", { name: "Сводка запуска" });
  const store = page.getByRole("region", { name: "Хранилище" });
  const errors: string[] = [];
  let posts = 0;
  const polls: number[] = [];
  page.on("pageerror", (e) => errors.push(e.name));
  page.on("request", (r) => {
    if (r.method() === "POST") posts++;
    if (r.url().endsWith("/api/operations/active")) polls.push(Date.now());
  });
  async function get(path: string) {
    const r = await page.request.get(new URL(`/api/${path}`, url).href);
    assert.equal(r.status(), 200);
    const text = await r.text();
    assert(!text.includes("p21-private"));
    return JSON.parse(text);
  }
  async function checkStorage() {
    assert.deepEqual(
      storageSummary.parse(await get("storage/summary")),
      storage,
    );
    await expect(store.locator("dt")).toHaveText([
      "Источники",
      "Документы",
      "Обновления",
      "Объём документов, байт",
      "Вложения",
      "Объём вложений, байт",
    ]);
    await expect(store.locator("dd")).toHaveText([
      "2",
      "4",
      "1",
      "183",
      "0",
      "0",
    ]);
  }
  await page.goto(url);
  await expect(page.locator("html")).toHaveAttribute(
    "data-mantine-color-scheme",
    "dark",
  );
  await expect(current).toContainText("Нет активной выгрузки");
  if (previous) {
    await expect(history).toHaveCount(1);
    await expect(history.first()).toContainText("Завершена");
    const kept = operation.parse(await get(`operations/${previous.id}`));
    assert.equal(kept.status, "COMPLETED");
    assert.equal(kept.registry_version, "p21-a");
    assert.deepEqual(kept.summary, completed);
    await checkStorage();
    console.error(
      "restart: history=1, registry=p21-a, commands=1 events=2 originals=4 hashes=ok",
    );
  } else {
    await expect(page.getByText("Запусков пока нет")).toBeVisible();
    await expect(store.locator("dd")).toHaveText([
      "1",
      "2",
      "0",
      "88",
      "0",
      "0",
    ]);
  }

  const created = page.waitForResponse(
    (r) =>
      r.url().endsWith("/api/operations") && r.request().method() === "POST",
  );
  await start.click();
  const response = await created;
  assert.equal(response.status(), 202);
  const id = createResponse.parse(await response.json()).operation_id;
  assert.notEqual(id, previous?.id);
  const finish = await run(id);
  if (!failed) {
    for (const reload of [false, true]) {
      if (reload) await page.reload();
      await expect(current).toContainText("Выполняется", { timeout: 11000 });
      await expect(current).toContainText("1 из 3");
      await expect(start).toBeDisabled();
      await expect(history).toHaveCount(1);
      const active = activeResponse.parse(
        await get("operations/active"),
      ).operation;
      assert.equal(active?.operation_id, id);
      assert.equal(active.registry_version, "p21-a");
      assert.equal(active.revision, "1");
      assert.equal(active.summary?.messages_received, "2");
    }
    console.error("RUNNING 1/3, reload=same_id");
  }

  const report = await finish();
  const status = failed ? "Ошибка" : "Завершена";
  await expect(current).toContainText(status, { timeout: 12000 });
  await expect(current).toContainText(failed ? "1 из 1" : "3 из 3");
  await expect(start).toBeEnabled();
  await expect(history).toHaveCount(failed ? 2 : 1);
  await expect(history.first()).toContainText(status);
  const detail = operation.parse(await get(`operations/${id}`));
  assert.equal(detail.operation_id, id);
  assert.equal(detail.status, failed ? "FAILED" : "COMPLETED");
  assert.equal(detail.registry_version, failed ? "p21-b" : "p21-a");
  assert.equal(detail.processed, failed ? "1" : "3");
  assert.equal(detail.total, detail.processed);
  assert.equal(detail.revision, failed ? "1" : "2");
  assert.deepEqual(detail.summary, failed ? failure : completed);
  assert.equal(
    activeResponse.parse(await get("operations/active")).operation,
    null,
  );
  const list = historyResponse.parse(await get("operations"));
  assert.equal(list.next_page_token, "");
  assert.deepEqual(
    list.operations.map((x) => x.operation_id),
    previous ? [id, previous.id] : [id],
  );
  assert.deepEqual(list.operations[0], detail);
  await expect(summary.locator("dt")).toHaveText([
    "Получено",
    "Создано",
    "Обновлено",
    "Без изменений",
    "С ошибкой",
    "Итог неизвестен",
    "С данными",
    "Пустые",
    "Частично",
    "С ошибкой",
    "Сохранено",
    "С ошибкой",
    "Объём, байт",
  ]);
  await expect(summary.locator("dd")).toHaveText(
    failed
      ? ["0", "0", "0", "0", "0", "0", "0", "0", "0", "1", "0", "0", "0"]
      : ["4", "2", "1", "1", "0", "0", "2", "1", "0", "0", "0", "0", "0"],
  );
  await checkStorage();
  if (failed) {
    assert.deepEqual(detail.error, {
      code: "UNAVAILABLE",
      message: "Сервис недоступен.",
    });
    await expect(current).toContainText("Сервис недоступен.");
  } else {
    assert.equal(detail.error, null);
    const [before, after] = polls.slice(-2);
    assert(before && after);
    const interval = after - before;
    assert(interval >= 4800 && interval < 9000, `poll interval ${interval}`);
    const count = polls.length;
    await delay(5500);
    assert.equal(polls.length, count);
    console.error(`poll=${interval}ms, stopped=true`);
  }
  assert.equal(posts, 1);
  assert.deepEqual(errors, []);
  console.error(
    `${detail.status} commands=${list.operations.length} posts=1 summaries=ok bytes=183`,
  );
  return report;
}

const previous: Report | null = JSON.parse(readFileSync(0, "utf8"));
const { P21_NAME, NATS_URL, WEB_PORT } = process.env;
assert(P21_NAME && /^p21-[a-f0-9]{32}$/.test(P21_NAME));
assert(NATS_URL && /^nats:\/\/127\.0\.0\.1:\d+$/.test(NATS_URL));
const nc = await connect({ servers: NATS_URL, reconnect: false });
try {
  assert.equal(nc.info?.server_name, P21_NAME);
  const run = await executor(nc, previous);
  const web = await preview({
    root: "apps/webapp",
    preview: { port: Number(WEB_PORT) },
    logLevel: "error",
  });
  try {
    const url = web.resolvedUrls?.local[0];
    assert(url && new URL(url).hostname === "127.0.0.1");
    const browser = await chromium.launch();
    try {
      const page = await browser.newPage();
      const result = await scenario(page, url, run, previous);
      process.stdout.write(JSON.stringify(result));
    } finally {
      await browser.close();
    }
  } finally {
    await web.close();
  }
} finally {
  await nc.close();
}
