import { connect } from "@nats-io/transport-node";
import {
  NoRespondersError,
  TimeoutError,
  type NatsConnection,
} from "@nats-io/nats-core";

export class Transport {
  private constructor(private readonly nc: NatsConnection) {}

  static async open() {
    return new Transport(
      await connect({ servers: process.env.NATS_URL!, reconnect: false }),
    );
  }

  async request(service: string, method: string, data: Uint8Array) {
    try {
      const msg = await this.nc.request(service + "." + method, data, {
        timeout: 800,
      });
      const code = msg.headers?.get("Nats-Service-Error-Code");
      if (code) throw Error(code);
      return msg.data;
    } catch (e) {
      if (e instanceof TimeoutError) throw Error("TIMEOUT");
      if (
        e instanceof NoRespondersError ||
        (e instanceof Error && e.cause instanceof NoRespondersError)
      )
        throw Error("NO_RESPONDERS");
      throw e;
    }
  }

  close() {
    return this.nc.drain();
  }
}
