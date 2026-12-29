import { expect, test } from "vitest";

test("пустой список не содержит первой записи", () => {
  const ids: string[] = [];
  const first: string | undefined = ids[0];
  expect(first).toBeUndefined();
});
