// @vitest-environment jsdom
import { MantineProvider } from "@mantine/core";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import {
  cleanup,
  fireEvent,
  render,
  screen,
  waitFor,
  within,
} from "@testing-library/react";
import {
  accepted,
  completed,
  conflict,
  emptyHistory,
  emptyStorage,
  failed,
  history,
  inactive,
  partial,
  pending,
  running,
  stale,
  storage,
  timeout,
  unavailable,
  unknownDetails,
} from "http-contracts/fixtures";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { App } from "../src/App";
import { ongoing } from "../src/useCollection";

const json = (data: unknown, status = 200) => Response.json(data, { status });
const create = vi.fn<(key: string) => Response>();
const active = vi.fn(() => json(inactive));
const byId = vi.fn(() => json(pending));
const summary = vi.fn(() => json(emptyStorage));
const list = vi.fn((_token: string | null) => json(emptyHistory));

function mount() {
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false, gcTime: 0 } },
  });
  return render(
    <MantineProvider forceColorScheme="dark" env="test">
      <QueryClientProvider client={client}>
        <App />
      </QueryClientProvider>
    </MantineProvider>,
  );
}
beforeEach(() => {
  const values = new Map<string, string>();
  vi.stubGlobal("localStorage", {
    getItem: (key: string) => values.get(key) ?? null,
    setItem: (key: string, value: string) => values.set(key, value),
    removeItem: (key: string) => values.delete(key),
  });
  vi.stubGlobal("matchMedia", () => ({
    matches: true,
    addEventListener: vi.fn(),
    removeEventListener: vi.fn(),
  }));
  vi.stubGlobal("fetch", async (path: string, init: RequestInit) => {
    const url = new URL(path, location.href);
    switch (url.pathname) {
      case "/api/operations/active":
        return active();
      case "/api/storage/summary":
        return summary();
      case "/api/operations":
        return init.method === "POST"
          ? create(JSON.parse(String(init.body)).request_id)
          : list(url.searchParams.get("page_token"));
      case `/api/operations/${accepted.operation_id}`:
        return byId();
      default:
        throw Error(path);
    }
  });
});
afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
  vi.resetAllMocks();
  vi.unstubAllGlobals();
});

it("различает загрузку, пустое хранилище и отсутствие запуска", async () => {
  mount();
  screen.getByText("Проверяем состояние…");
  screen.getByText("Загружаем статистику…");
  await screen.findByText("Нет активной выгрузки");
  await screen.findByText("Хранилище пусто");
  await screen.findByText("Запусков пока нет");
  expect(create).not.toHaveBeenCalled();
});
it("не подменяет неизвестные данные нулями и не теряет uint64", async () => {
  active.mockImplementation(() =>
    json({
      operation: { ...unknownDetails, processed: "18446744073709551615" },
    }),
  );
  summary.mockImplementation(() => json(storage));
  mount();
  await screen.findByText("Сводка запуска недоступна");
  screen.getByText("всего неизвестно", { exact: false });
  screen.getByText("Неизвестно");
  expect(document.body.textContent?.replace(/\s/g, "")).toContain(
    "18446744073709551615",
  );
  expect(document.body.textContent?.replace(/\s/g, "")).toContain(
    "9007199254740993",
  );
});
it("сохраняет последнюю сводку при ошибке хранилища и обновляет при фокусе", async () => {
  active
    .mockImplementationOnce(() => json(stale))
    .mockImplementation(() => json({ operation: running }));
  summary.mockImplementationOnce(() => json(unavailable, 503));
  mount();
  await screen.findByText("Данные устарели");
  screen.getByText("Выполняется");
  screen.getByText("Создано");
  await screen.findByText(unavailable.message);
  fireEvent(window, new Event("focus"));
  await screen.findByText("Хранилище пусто");
  await waitFor(() => expect(screen.queryByText("Данные устарели")).toBeNull());
});
it("отклоняет неверную операцию независимо от общей сводки", async () => {
  active.mockImplementation(() =>
    json({ operation: { ...pending, processed: 0 } }),
  );
  summary.mockImplementation(() => json(storage));
  mount();
  await screen.findByText("Некорректный ответ сервера.");
  await screen.findByText("105");
});
it("передаёт токен без разбора и оставляет видимыми обе страницы", async () => {
  list.mockImplementation((token) =>
    json(
      token
        ? { ...history, operations: [failed] }
        : { operations: [partial], next_page_token: "A~b_3.-" },
    ),
  );
  mount();
  fireEvent.click(await screen.findByText("Показать ещё"));
  await screen.findByText("Ошибка");
  screen.getByText("Завершена частично");
  expect(list).toHaveBeenLastCalledWith("A~b_3.-");
  expect(screen.queryByText("Показать ещё")).toBeNull();
});
it.each(["timeout", "disconnect"])(
  "после %s восстанавливает намерение и повторяет только вручную",
  async (mode) => {
    create
      .mockImplementationOnce(() => {
        if (mode === "disconnect") throw Error();
        return json(timeout, 504);
      })
      .mockImplementationOnce(() => json(accepted, 202))
      .mockImplementationOnce(() => json(conflict, 409));
    byId.mockImplementationOnce(() => json(completed));
    const view = mount();
    await screen.findByText("Нет активной выгрузки");
    fireEvent.click(screen.getByText("Запустить выгрузку"));
    await screen.findByText(/Запуск не подтверждён/);
    view.unmount();
    mount();
    await screen.findByText("Нет активной выгрузки");
    expect(create).toHaveBeenCalledTimes(1);
    fireEvent.click(screen.getByText("Повторить запрос"));
    await screen.findByText("Завершена");
    const key = create.mock.calls[0]?.[0];
    expect(key).toMatch(/^[\da-f-]{36}$/);
    expect(key).not.toBe(timeout.request_id);
    expect(create.mock.calls[1]?.[0]).toBe(key);
    fireEvent.click(screen.getByText("Запустить выгрузку"));
    await screen.findByText("В очереди");
    expect(create).toHaveBeenCalledTimes(3);
    expect(create.mock.calls[2]?.[0]).not.toBe(key);
    expect(byId).toHaveBeenCalledTimes(2);
  },
);
it("по исчезновении активной операции читает итог по сохранённому UUID", async () => {
  active.mockImplementationOnce(() => json(stale));
  byId.mockImplementation(() => json({ ...completed, status: "INTERRUPTED" }));
  const view = mount();
  await screen.findByText("Выполняется");
  view.unmount();
  mount();
  await within(
    screen.getByRole("region", { name: "Состояние выгрузки" }),
  ).findByText("Прервана");
  expect(create).not.toHaveBeenCalled();
});
it("опрашивает только незавершённые операции", () => {
  expect(
    [
      pending,
      running,
      stale.operation,
      partial,
      failed,
      completed,
      { ...completed, status: "INTERRUPTED" as const },
      null,
    ].map(ongoing),
  ).toEqual([true, true, true, false, false, false, false, false]);
});
const lastKey = "telegram.load.operation";
const pendingKey = "telegram.load.request";
const missing = {
  ...unavailable,
  code: "NOT_FOUND",
  message: "Ресурс не найден.",
};
const launch = () => screen.getByRole("button", { name: "Запустить выгрузку" });

it("после сброса БД забывает только старый UUID, новый запуск требует нажатия", async () => {
  active.mockImplementationOnce(() => json(stale));
  const view = mount();
  await screen.findByText("Выполняется");
  view.unmount();
  byId.mockImplementationOnce(() => json(missing, 404));
  create.mockImplementation(() => json(accepted, 202));
  mount();
  await screen.findByText("Нет активной выгрузки");
  expect(localStorage.getItem(lastKey)).toBeNull();
  expect(create).not.toHaveBeenCalled();
  fireEvent.click(launch());
  await screen.findByText("В очереди");
  expect(create).toHaveBeenCalledTimes(1);
  expect(create.mock.calls[0]?.[0]).toMatch(/^[\da-f-]{36}$/);
});

it.each([
  [503, unavailable],
  [504, timeout],
  [404, {}],
  [404, unavailable],
  [503, missing],
] as const)(
  "оставляет UUID при ошибке %i без подтверждённого NOT_FOUND (%j)",
  async (status, body) => {
    localStorage.setItem(lastKey, accepted.operation_id);
    byId.mockImplementationOnce(() => json(body, status));
    mount();
    await screen.findByText("Обновить");
    expect(localStorage.getItem(lastKey)).toBe(accepted.operation_id);
    expect(launch().hasAttribute("disabled")).toBe(true);
    fireEvent.click(screen.getByText("Обновить"));
    await screen.findByText("В очереди");
    expect(create).not.toHaveBeenCalled();
  },
);

it("404 для подтверждённого запуска оставляет повтор чтения даже после перезагрузки", async () => {
  create.mockImplementation(() => json(accepted, 202));
  byId
    .mockImplementationOnce(() => json(missing, 404))
    .mockImplementationOnce(() => json(missing, 404));
  const view = mount();
  await screen.findByText("Нет активной выгрузки");
  fireEvent.click(launch());
  await screen.findByText(missing.message);
  expect(launch().hasAttribute("disabled")).toBe(true);
  view.unmount();
  mount();
  await screen.findByText(missing.message);
  expect(launch().hasAttribute("disabled")).toBe(true);
  fireEvent.click(screen.getByText("Обновить"));
  await screen.findByText("В очереди");
  expect(create).toHaveBeenCalledTimes(1);
});
it("404 не разрешает неопределённый POST", async () => {
  localStorage.setItem(lastKey, accepted.operation_id);
  localStorage.setItem(pendingKey, "original");
  byId.mockImplementationOnce(() => json(missing, 404));
  create.mockImplementation(() => json(accepted, 202));
  mount();
  await screen.findByText(missing.message);
  expect(localStorage.getItem(pendingKey)).toBe("original");
  expect(localStorage.getItem(lastKey)).toBe(accepted.operation_id);
  expect(create).not.toHaveBeenCalled();
  fireEvent.click(screen.getByText("Повторить запрос"));
  await screen.findByText("В очереди");
  expect(create).toHaveBeenCalledWith("original");
});
it("ошибка чтения при нажатии не заменяет намерение, после восстановления повторяет исходный ключ", async () => {
  localStorage.setItem(pendingKey, "original");
  create.mockImplementation(() => json(accepted, 202));
  mount();
  await screen.findByText("Нет активной выгрузки");
  const uuid = vi.spyOn(crypto, "randomUUID");
  const get = vi.spyOn(localStorage, "getItem").mockImplementation(() => {
    throw Error();
  });
  fireEvent.click(screen.getByText("Повторить запрос"));
  await screen.findByText(/локальному хранилищу/);
  expect(uuid).not.toHaveBeenCalled();
  expect(create).not.toHaveBeenCalled();
  get.mockRestore();
  uuid.mockRestore();
  expect(localStorage.getItem(pendingKey)).toBe("original");
  fireEvent(window, new Event("focus"));
  await waitFor(() =>
    expect(screen.queryByText(/локальному хранилищу/)).toBeNull(),
  );
  fireEvent.click(screen.getByText("Повторить запрос"));
  await screen.findByText("В очереди");
  expect(create).toHaveBeenCalledExactlyOnceWith("original");
});
it("при отказе записи не скрывает снимок, сводки и историю и восстанавливает UUID при фокусе", async () => {
  const set = vi.spyOn(localStorage, "setItem").mockImplementation(() => {
    throw Error();
  });
  active.mockImplementation(() => json({ operation: running }));
  list.mockImplementation(() => json(history));
  summary.mockImplementation(() => json(storage));
  mount();
  await screen.findByText("Выполняется");
  screen.getByText("Создано");
  await screen.findByText("105");
  await screen.findByText("Завершена частично");
  screen.getByText(/восстановление/i);
  expect(localStorage.getItem(lastKey)).toBeNull();
  set.mockRestore();
  fireEvent(window, new Event("focus"));
  await waitFor(() =>
    expect(localStorage.getItem(lastKey)).toBe(accepted.operation_id),
  );
  expect(screen.queryByText(/восстановление/i)).toBeNull();
  expect(create).not.toHaveBeenCalled();
});
it("не отправляет POST при отказе записи ключа намерения", async () => {
  mount();
  await screen.findByText("Нет активной выгрузки");
  vi.spyOn(localStorage, "setItem").mockImplementation(() => {
    throw Error();
  });
  fireEvent.click(launch());
  await screen.findByText(/локальному хранилищу/);
  expect(create).not.toHaveBeenCalled();
});
it("на старте не трактует отказ чтения как отсутствие намерения", async () => {
  const get = vi.spyOn(localStorage, "getItem").mockImplementation(() => {
    throw Error();
  });
  mount();
  await screen.findByText("Нет активной выгрузки");
  expect(launch().hasAttribute("disabled")).toBe(true);
  fireEvent.click(launch());
  expect(create).not.toHaveBeenCalled();
  get.mockRestore();
  fireEvent(window, new Event("focus"));
  await waitFor(() => expect(launch().hasAttribute("disabled")).toBe(false));
  expect(create).not.toHaveBeenCalled();
});
