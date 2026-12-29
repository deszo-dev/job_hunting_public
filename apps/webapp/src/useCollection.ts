import {
  useInfiniteQuery,
  useMutation,
  useQuery,
  useQueryClient,
} from "@tanstack/react-query";
import {
  createRequest,
  type Operation,
  type OperationId,
  operationId,
} from "http-contracts";
import { useEffect, useRef, useState } from "react";
import { ApiError, api } from "./api";

const pendingKey = "telegram.load.request";
const lastKey = "telegram.load.operation";
// До первого успешного GET сохраняем отличие свежего UUID от исторического и при reload.
const confirmedPrefix = "confirmed:";

export function ongoing(op: Operation | null | undefined) {
  return op?.status === "PENDING" || op?.status === "RUNNING";
}

// null — ключа нет, undefined — браузер не дал прочитать его.
function read(key: string) {
  try {
    return localStorage.getItem(key);
  } catch {
    return undefined;
  }
}

function save(key: string, value: string) {
  try {
    localStorage.setItem(key, value);
  } catch {
    throw new Error("Нужен доступ к локальному хранилищу браузера.");
  }
}

export function useCollection() {
  const client = useQueryClient();
  const [pending, setPending] = useState(() => read(pendingKey));
  const [restoreError, setRestoreError] = useState(false);
  const confirmed = useRef<OperationId | undefined>(undefined);
  const last = useRef<OperationId | undefined>(undefined);

  const current = useQuery({
    queryKey: ["current"],
    queryFn: async ({ signal }) => {
      const stored = read(lastKey);
      setPending(read(pendingKey));
      if (stored === undefined) setRestoreError(true);
      if (stored?.startsWith(confirmedPrefix)) {
        confirmed.current ??= operationId.safeParse(
          stored.slice(confirmedPrefix.length),
        ).data;
      }
      const target = confirmed.current;
      const active = target ? null : (await api.active(signal)).operation;
      const id = target ?? last.current ?? operationId.safeParse(stored).data;
      let snapshot = active;
      if (!active && id) {
        try {
          snapshot = await api.byId(id, signal);
        } catch (error) {
          signal.throwIfAborted();
          // Только пустой active и подтверждённый 404 для прежнего UUID.
          if (
            target ||
            !(error instanceof ApiError) ||
            error.status !== 404 ||
            error.code !== "NOT_FOUND" ||
            read(pendingKey) !== null ||
            read(lastKey) !== id
          )
            throw error;
          last.current = undefined;
          try {
            localStorage.removeItem(lastKey);
            setRestoreError(false);
          } catch {
            setRestoreError(true);
          }
          return null;
        }
      }
      signal.throwIfAborted();
      if (snapshot) {
        last.current = snapshot.operation_id;
        confirmed.current = undefined;
        // Запрет записи не должен скрывать полученный снимок. На следующем GET пробуем снова.
        if (stored !== undefined) {
          try {
            if (stored !== snapshot.operation_id)
              save(lastKey, snapshot.operation_id);
            setRestoreError(false);
          } catch {
            setRestoreError(true);
          }
        }
      }
      if (!snapshot && stored === null) setRestoreError(false);
      return snapshot;
    },
    refetchInterval: ({ state }) =>
      ongoing(state.data) || confirmed.current ? 5000 : false,
  });
  const storage = useQuery({
    queryKey: ["storage"],
    queryFn: ({ signal }) => api.storage(signal),
  });
  const history = useInfiniteQuery({
    queryKey: ["history"],
    initialPageParam: "",
    queryFn: ({ pageParam, signal }) => api.history(pageParam, signal),
    getNextPageParam: (page) => page.next_page_token || undefined,
  });

  useEffect(() => {
    const refresh = () => {
      void client.invalidateQueries();
    };
    window.addEventListener("focus", refresh);
    return () => window.removeEventListener("focus", refresh);
  }, [client]);

  // Сверяем историю и независимую общую статистику при получении итога.
  const finalId =
    current.data && !ongoing(current.data) ? current.data.operation_id : null;
  useEffect(() => {
    if (!finalId) return;
    void client.invalidateQueries({ queryKey: ["history"] });
    void client.invalidateQueries({ queryKey: ["storage"] });
  }, [client, finalId]);

  const start = useMutation({
    retry: false,
    networkMode: "always",
    mutationFn: async () => {
      const key = read(pendingKey);
      // При смене ключа с момента показа кнопки сначала обновляем состояние интерфейса.
      if (key === undefined || key !== pending) {
        setPending(key);
        return;
      }
      const intent = createRequest.parse({
        request_id: key ?? crypto.randomUUID(),
      });
      save(pendingKey, intent.request_id);
      setPending(intent.request_id);
      const { operation_id } = await api.create(intent);
      await client.cancelQueries({ queryKey: ["current"] });
      save(lastKey, confirmedPrefix + operation_id);
      confirmed.current = operation_id;
      localStorage.removeItem(pendingKey);
      setPending(null);
      void client.invalidateQueries({ queryKey: ["history"] });
      await client.resetQueries({ queryKey: ["current"] });
    },
  });
  return {
    current,
    storage,
    history,
    start,
    uncertain: pending != null,
    readBlocked: pending === undefined,
    restoreError,
  };
}
