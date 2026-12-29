import { Inject, Injectable } from "@nestjs/common";
import { GetSummaryRequest, GetSummaryResponse } from "rpc-contracts";
import { checkRpc } from "../errors.js";
import { CoreRpc } from "./core.js";

@Injectable()
export class StorageClient {
  constructor(@Inject(CoreRpc) private readonly rpc: CoreRpc) {}
  async summary() {
    const bytes = GetSummaryRequest.encode({}).finish();
    const reply = GetSummaryResponse.decode(
      await this.rpc.request("rpc.originals.v1.get_summary", bytes),
    );
    checkRpc(reply.error);
    return reply;
  }
}
