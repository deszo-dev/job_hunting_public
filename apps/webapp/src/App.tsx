import { Alert, Badge, Button, Group, Stack, Text, Title } from "@mantine/core";
import {
  IconBrandTelegram,
  IconDatabase,
  IconHistory,
  IconPlayerPlayFilled,
  IconRefresh,
  IconReportAnalytics,
} from "@tabler/icons-react";
import type { Operation, StorageSummary } from "http-contracts";
import type { ReactNode } from "react";
import css from "./App.module.css";
import { ongoing, useCollection } from "./useCollection";

const { panel, metrics, summary, line, facts, main, header, pair, row } = css;
const labels = {
  PENDING: ["В очереди", "blue"],
  RUNNING: ["Выполняется", "cyan"],
  COMPLETED: ["Завершена", "teal"],
  PARTIALLY_COMPLETED: ["Завершена частично", "yellow"],
  FAILED: ["Ошибка", "red"],
  INTERRUPTED: ["Прервана", "orange"],
} as const;
const number = new Intl.NumberFormat("ru");
function count(value: string | null | undefined) {
  return value == null ? "Неизвестно" : number.format(BigInt(value));
}
function time(value: string) {
  return (
    <time dateTime={value}>{new Date(value).toLocaleString("ru-RU")}</time>
  );
}
function Status({ op }: { op: Operation }) {
  const [title, color] = labels[op.status];
  return (
    <Group gap="xs">
      <Badge tt="none" size="lg" variant="light" color={color}>
        {title}
      </Badge>
      {op.is_stale && (
        <Text size="sm" c="yellow.3">
          Данные устарели
        </Text>
      )}
    </Group>
  );
}
function Panel({
  title,
  icon,
  children,
}: {
  title: string;
  icon: ReactNode;
  children: ReactNode;
}) {
  return (
    <section className={panel} aria-label={title}>
      <Group gap="xs" mb="md" c="cyan.3">
        {icon}
        <Title order={2} c="dark.0">
          {title}
        </Title>
      </Group>
      {children}
    </section>
  );
}
function Problem({ error, retry }: { error: Error | null; retry: () => void }) {
  return (
    error && (
      <Alert color="red" mb="sm">
        <Group justify="space-between">
          <span>{error.message}</span>
          <Button variant="light" size="xs" onClick={() => retry()}>
            Обновить
          </Button>
        </Group>
      </Alert>
    )
  );
}

function Metrics({ values }: { values: Record<string, string> }) {
  return (
    <dl className={metrics}>
      {Object.entries(values).map(([name, value]) => (
        <div key={name}>
          <dt>{name}</dt>
          <dd>{count(value)}</dd>
        </div>
      ))}
    </dl>
  );
}
function Summary({ data: s }: { data: NonNullable<Operation["summary"]> }) {
  return (
    <div className={summary}>
      <div>
        <h3>Документы</h3>
        <Metrics
          values={{
            Получено: s.messages_received,
            Создано: s.messages_created,
            Обновлено: s.messages_updated,
            "Без изменений": s.messages_unchanged,
            "С ошибкой": s.messages_failed,
            "Итог неизвестен": s.messages_outcome_unknown,
          }}
        />
      </div>
      <div>
        <h3>Каналы</h3>
        <Metrics
          values={{
            "С данными": s.channels_with_data,
            Пустые: s.channels_empty,
            Частично: s.channels_partial,
            "С ошибкой": s.channels_failed,
          }}
        />
        <h3>Вложения</h3>
        <Metrics
          values={{
            Сохранено: s.attachments_saved,
            "С ошибкой": s.attachments_failed,
            "Объём, байт": s.attachments_bytes,
          }}
        />
      </div>
    </div>
  );
}
function Storage({ data: s }: { data: StorageSummary }) {
  return (
    <>
      <Text size="sm" c="dark.2" mb="sm">
        Все источники и выгрузки
      </Text>
      {Object.values(s).every((x) => x === "0") && (
        <Text mb="xs">Хранилище пусто</Text>
      )}
      <Metrics
        values={{
          Источники: s.sources,
          Документы: s.originals,
          Обновления: s.updates,
          "Объём документов, байт": s.content_bytes,
          Вложения: s.attachments,
          "Объём вложений, байт": s.attachment_bytes,
        }}
      />
    </>
  );
}
function Snapshot({ op }: { op: Operation }) {
  return (
    <>
      <div className={line}>
        <Title order={2}>
          {ongoing(op) ? "Текущая выгрузка" : "Результат выгрузки"}
        </Title>
        <Status op={op} />
      </div>
      <dl className={facts}>
        <div>
          <dt>Обработано каналов</dt>
          <dd>
            {count(op.processed)}
            {op.total === null ? (
              <Text component="span" size="sm" c="dark.2">
                {" "}
                · всего неизвестно
              </Text>
            ) : (
              ` из ${count(op.total)}`
            )}
          </dd>
        </div>
        <div>
          <dt>Получено документов</dt>
          <dd>{count(op.summary?.messages_received)}</dd>
        </div>
        <div>
          <dt>Последнее изменение</dt>
          <dd>{time(op.observed_at)}</dd>
        </div>
      </dl>
      {op.error && (
        <Alert mt="md" color="red">
          {op.error.message}
        </Alert>
      )}
    </>
  );
}
export function App() {
  const {
    current,
    storage,
    history,
    start,
    uncertain,
    readBlocked,
    restoreError,
  } = useCollection();
  const op = current.data;
  const busy = ongoing(op);
  const runs = history.data?.pages.flatMap((p) => p.operations);
  return (
    <main className={main}>
      <header className={header}>
        <div>
          <Group gap={6} c="cyan.3" mb={4}>
            <IconBrandTelegram size={19} aria-hidden />
            <Text size="sm" fw={600}>
              Поиск работы
            </Text>
          </Group>
          <Title order={1}>Выгрузка Telegram</Title>
        </div>
        <Button
          size="md"
          leftSection={
            uncertain ? (
              <IconRefresh size={18} aria-hidden />
            ) : (
              <IconPlayerPlayFilled size={17} aria-hidden />
            )
          }
          loading={start.isPending}
          disabled={
            start.isPending ||
            readBlocked ||
            (!uncertain && (busy || current.isPending || current.isError))
          }
          onClick={() => start.mutate()}
        >
          {uncertain ? "Повторить запрос" : "Запустить выгрузку"}
        </Button>
      </header>
      {(readBlocked || restoreError) && (
        <Alert color="yellow" mb="md">
          Нет доступа к локальному хранилищу браузера. Восстановление после
          перезагрузки не гарантировано. Проверьте доступ и вернитесь на
          страницу.
        </Alert>
      )}
      {(start.error || (uncertain && !start.isPending)) && (
        <Alert color="yellow" mb="md">
          {start.error?.message}{" "}
          {uncertain && "Запуск не подтверждён. Повтор отправит тот же запрос."}
        </Alert>
      )}
      <section
        aria-label="Состояние выгрузки"
        aria-live="polite"
        className={panel}
      >
        <Problem error={current.error} retry={current.refetch} />
        {op ? (
          <Snapshot op={op} />
        ) : current.isPending ? (
          <Text>Проверяем состояние…</Text>
        ) : (
          !current.isError && <Title order={2}>Нет активной выгрузки</Title>
        )}
      </section>
      <div className={pair}>
        <Panel
          icon={<IconReportAnalytics size={22} aria-hidden />}
          title="Сводка запуска"
        >
          {op?.summary ? (
            <Summary data={op.summary} />
          ) : (
            <Text c="dark.1">
              {current.isPending
                ? "Загружаем сводку…"
                : op || current.isError
                  ? "Сводка запуска недоступна"
                  : "Здесь появятся результаты выгрузки."}
            </Text>
          )}
        </Panel>
        <Panel icon={<IconDatabase size={22} aria-hidden />} title="Хранилище">
          <Problem error={storage.error} retry={storage.refetch} />
          {storage.isPending && <Text>Загружаем статистику…</Text>}
          {storage.data && <Storage data={storage.data} />}
        </Panel>
      </div>
      <Panel
        icon={<IconHistory size={22} aria-hidden />}
        title="История запусков"
      >
        <Problem
          error={history.error}
          retry={
            history.isFetchNextPageError
              ? history.fetchNextPage
              : history.refetch
          }
        />
        {history.isPending && <Text>Загружаем историю…</Text>}
        {runs?.length === 0 && <Text c="dark.1">Запусков пока нет</Text>}
        <Stack gap={0}>
          {runs?.map((item) => {
            const run =
              op?.operation_id === item.operation_id &&
              BigInt(op.revision) >= BigInt(item.revision)
                ? op
                : item;
            return (
              <article key={run.operation_id} className={row}>
                {time(run.created_at)}
                <Status op={run} />
                <div>
                  <span>
                    Каналы · {count(run.processed)} /{" "}
                    {run.total === null ? "?" : count(run.total)}
                  </span>
                  <span>
                    Документы · {count(run.summary?.messages_received)}
                  </span>
                </div>
              </article>
            );
          })}
        </Stack>
        {history.hasNextPage && !history.isFetchNextPageError && (
          <Button
            mt="md"
            variant="light"
            loading={history.isFetchingNextPage}
            disabled={history.isFetching}
            onClick={() => history.fetchNextPage()}
          >
            Показать ещё
          </Button>
        )}
      </Panel>
    </main>
  );
}
