import "reflect-metadata";
import { ConfigService } from "@nestjs/config";
import { NestFactory } from "@nestjs/core";
import {
  FastifyAdapter,
  type NestFastifyApplication,
} from "@nestjs/platform-fastify";
import { Logger } from "nestjs-pino";
import type { Config } from "./config.js";

async function start() {
  const { AppModule, configure } = await import("./app.js");
  const app = await NestFactory.create<NestFastifyApplication>(
    AppModule,
    new FastifyAdapter(),
    { logger: false, abortOnError: false },
  );
  configure(app);
  app.useLogger(app.get(Logger));
  app.enableShutdownHooks();
  await app.listen(
    app.get(ConfigService<Config, true>).get("BFF_PORT", { infer: true }),
    "127.0.0.1",
  );
}

start().catch(() => {
  process.stderr.write('{"event":"bff_start_failed"}\n');
  process.exitCode = 1;
});
