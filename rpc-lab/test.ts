import "reflect-metadata";
import { strict as assert } from "node:assert";
import { Test } from "@nestjs/testing";
import { OperationsServiceClientImpl as Old } from "./gen/base/operations";
import { OperationsServiceClientImpl as New } from "./gen/next/operations";
import { Transport } from "./transport";
import { execFileSync, spawn } from "node:child_process";
import { once } from "node:events";
import { createInterface } from "node:readline";

const bin = (name: string) =>
  "./run/" + name + (process.platform === "win32" ? ".exe" : "");
const rust = (method: string, id: string, variant = "next") =>
  execFileSync(bin(variant), [method, id], {
    encoding: "utf8",
    timeout: 8000,
  }).trim();

async function start(variant: string) {
  const child = spawn(bin(variant), ["serve"], {
    stdio: ["pipe", "pipe", "inherit"],
  });
  const lines = createInterface({ input: child.stdout });
  const calls: string[] = [];
  lines.on("line", (line) => calls.push(line));
  const stop = async () => {
    if (child.exitCode !== null) throw Error("server exited early");
    const done = once(child, "close");
    child.stdin.end("\n");
    assert.equal((await done)[0], 0);
  };
  const timer = setTimeout(() => child.kill(), 8000);
  try {
    const [first] = await Promise.race([
      once(lines, "line"),
      once(child, "close"),
    ]);
    assert.equal(first, "ready");
    return { stop, calls };
  } finally {
    clearTimeout(timer);
  }
}

async function main() {
  const wire = await Transport.open();
  const module = await Test.createTestingModule({
    providers: [Old, New].map((Client) => ({
      provide: Client,
      useFactory: () => new Client(wire),
    })),
  }).compile();
  const old = module.get(Old),
    api = module.get(New);
  const check = async (id: string) => {
    const result = await api.Get({ operationId: id });
    assert.equal(result.operationId, id);
    assert.equal(result.state, "готово");
    assert.equal(result.savedMessages, 9007199254740993n);
    return result.note;
  };
  try {
    await assert.rejects(api.Get({ operationId: "x" }), {
      message: "NO_RESPONDERS",
    });
    assert.equal(rust("get", "x"), "NO_RESPONDERS");
    console.log("NO_RESPONDERS x2");
    const base = await start("base");
    try {
      const { operationId } = await api.Create({ requestId: "старая" });
      assert.equal(await check(operationId), "");
      assert.equal(rust("get", operationId), "готово 9007199254740993");
      await assert.rejects(api.Cancel({ operationId }), {
        message: "NO_RESPONDERS",
      });
      assert.equal(rust("cancel", operationId), "NO_RESPONDERS");
      console.log("old server -> new clients OK, Cancel unavailable");
    } finally {
      await base.stop();
    }

    const server = await start("next");
    try {
      const { operationId } = await old.Create({ requestId: "Москва" });
      assert.equal(operationId, "1-Москва");
      assert.equal(rust("get", operationId), "готово 9007199254740993");
      const id = rust("create", "Казань");
      assert.equal(id, "2-Казань");
      assert.equal(await check(id), "новое");
      assert.equal(
        (await old.Get({ operationId: id })).savedMessages,
        9007199254740993n,
      );
      assert.equal(rust("get", id, "base"), "готово 9007199254740993");
      console.log(
        "cross calls + new server -> old clients OK",
        operationId,
        id,
      );
      await assert.rejects(api.Create({ requestId: "" }), { message: "400" });
      assert.equal(rust("create", ""), "400");
      await assert.rejects(api.Get({ operationId: "missing" }), {
        message: "404",
      });
      assert.equal(rust("get", "missing"), "404");
      for (const [key, n] of [
        ["drop-ts", 3],
        ["drop-rs", 4],
      ] as const) {
        if (n === 3)
          await assert.rejects(api.Create({ requestId: key }), {
            message: "TIMEOUT",
          });
        else assert.equal(rust("create", key), "TIMEOUT");
        assert.equal(rust("create", key), n + "-" + key);
        assert.equal(
          (await api.Create({ requestId: key })).operationId,
          n + "-" + key,
        );
      }
      assert.equal(rust("create", "после"), "5-после");
      console.log("400 404 TIMEOUT x2 + retry OK");
      assert.equal((await api.Cancel({ operationId: id })).state, "stub");
      assert.equal(rust("cancel", id), "stub");
      console.log("Cancel x2 OK");
    } finally {
      await server.stop();
    }
    for (const n of [3, 4])
      assert.equal(
        server.calls.filter((x) => x.startsWith("write " + n + "-")).length,
        1,
      );

    const a = await start("next");
    try {
      const b = await start("next");
      try {
        for (let i = 0; i < 100; i++) await api.Create({ requestId: "q" + i });
      } finally {
        await b.stop();
      }
      await a.stop();
      const keys = [a, b].map((s) =>
        s.calls.filter((x) => x.startsWith("call q")),
      );
      console.log(
        "queue",
        keys.map((k) => k.length),
      );
      assert(keys.every((k) => k.length > 0));
      assert.deepEqual(
        keys.flat().sort(),
        Array.from({ length: 100 }, (_, i) => "call q" + i).sort(),
      );
    } catch (error) {
      await a.stop().catch(() => {});
      throw error;
    }
  } finally {
    await module.close();
    await wire.close();
  }
}
main().catch((e) => {
  console.error(e);
  process.exitCode = 1;
});
