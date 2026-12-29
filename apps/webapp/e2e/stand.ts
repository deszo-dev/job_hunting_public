import { execFileSync, spawn } from "node:child_process";
import { once } from "node:events";
import { createServer } from "node:net";
import { connect, type NatsConnection } from "@nats-io/transport-node";
import { expect } from "@playwright/test";
import { preview } from "vite";

async function freePort() {
  const probe = createServer().listen(0, "127.0.0.1");
  await once(probe, "listening");
  const address = probe.address();
  probe.close();
  await once(probe, "close");
  if (!address || typeof address === "string")
    throw Error("Нет свободного порта");
  return String(address.port);
}
function docker(...args: string[]) {
  return execFileSync("docker", args, {
    encoding: "utf8",
    windowsHide: true,
  }).trim();
}

export async function withStand(
  run: (url: string, nc: NatsConnection) => Promise<void>,
) {
  const container = docker(
    "run",
    "-d",
    "--rm",
    "-p",
    "127.0.0.1::4222",
    "nats:2.15.4-alpine",
  );
  try {
    const servers = `nats://${docker("port", container, "4222/tcp")}`;
    const nc = await connect({
      servers,
      waitOnFirstConnect: true,
      maxReconnectAttempts: 10,
      reconnectTimeWait: 250,
    });
    const port = await freePort();
    const bff = spawn(process.execPath, ["../bff/dist/main.js"], {
      windowsHide: true,
      stdio: "ignore",
      env: {
        ...process.env,
        BFF_NATS_URL: servers,
        BFF_PORT: port,
        BFF_RPC_TIMEOUT_MS: "800",
      },
    });
    try {
      await expect
        .poll(async () => {
          if (bff.exitCode !== null) throw Error("BFF не запустился");
          return fetch(`http://127.0.0.1:${port}/api/operations/active`).then(
            (r) => r.status,
            () => 0,
          );
        })
        .toBe(503);
      // Конфигурация preview та же, что при локальном запуске.
      Object.assign(process.env, { BFF_PORT: port });
      const web = await preview({
        preview: { port: Number(await freePort()) },
        logLevel: "error",
      });
      try {
        const url = web.resolvedUrls?.local[0];
        if (!url) throw Error("Vite не слушает loopback");
        await run(url, nc);
      } finally {
        await web.close();
      }
    } finally {
      bff.kill();
      await nc.close();
    }
  } finally {
    docker("stop", "--timeout", "2", container);
  }
}
