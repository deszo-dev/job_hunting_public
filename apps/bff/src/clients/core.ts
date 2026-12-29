import { randomUUID } from "node:crypto";
import { headers, type NatsConnection } from "@nats-io/nats-core";
import { connect } from "@nats-io/transport-node";
import {
  Inject,
  Injectable,
  Module,
  type OnModuleDestroy,
} from "@nestjs/common";
import { ConfigService } from "@nestjs/config";
import type { Config } from "../config.js";

@Injectable()
export class CoreRpc implements OnModuleDestroy {
  private connection?: Promise<NatsConnection>;
  constructor(
    @Inject(ConfigService) private readonly config: ConfigService<Config, true>,
  ) {}

  async request(subject: string, data: Uint8Array) {
    const timeout = this.config.get("BFF_RPC_TIMEOUT_MS", { infer: true });
    this.connection ??= connect({
      servers: this.config.get("BFF_NATS_URL", { infer: true }),
      timeout,
      // Не ставим Create в очередь на время переподключения.
      // Новое соединение будет открыто следующим HTTP-запросом.
      reconnect: false,
    }).then(
      (client) => {
        void client.closed().then(() => {
          delete this.connection;
        });
        return client;
      },
      (error: unknown) => {
        delete this.connection;
        throw error;
      },
    );
    const client = await this.connection;
    const meta = headers();
    meta.set("Nats-Msg-Id", randomUUID());
    const reply = await client.request(subject, data, {
      headers: meta,
      timeout,
    });
    return reply.data;
  }

  async onModuleDestroy() {
    const client = await this.connection;
    await client?.close();
  }
}

@Module({ providers: [CoreRpc], exports: [CoreRpc] })
export class CoreModule {}
