import { Inject, Injectable } from "@nestjs/common";
import type { CreateRequest, HistoryQuery, OperationId } from "http-contracts";
import {
  CreateOperationRequest,
  CreateOperationResponse,
  GetActiveOperationRequest,
  GetActiveOperationResponse,
  GetOperationRequest,
  GetOperationResponse,
  ListOperationsRequest,
  ListOperationsResponse,
} from "rpc-contracts";
import { checkRpc } from "../errors.js";
import { CoreRpc } from "./core.js";

@Injectable()
export class OperationsClient {
  constructor(@Inject(CoreRpc) private readonly rpc: CoreRpc) {}
  async create({ request_id }: CreateRequest) {
    const bytes = CreateOperationRequest.encode({
      requestId: { value: request_id },
      executor: "telegram",
      operationType: "load",
    }).finish();
    const reply = CreateOperationResponse.decode(
      await this.rpc.request("rpc.operations.v1.create", bytes),
    );
    checkRpc(reply.error, reply.activeOperationId?.value);
    return reply.operationId?.value;
  }
  async active() {
    const bytes = GetActiveOperationRequest.encode({}).finish();
    const reply = GetActiveOperationResponse.decode(
      await this.rpc.request("rpc.operations.v1.get_active", bytes),
    );
    checkRpc(reply.error);
    return reply.operation;
  }
  async get(id: OperationId) {
    const bytes = GetOperationRequest.encode({
      operationId: { value: id },
    }).finish();
    const reply = GetOperationResponse.decode(
      await this.rpc.request("rpc.operations.v1.get", bytes),
    );
    checkRpc(reply.error);
    if (reply.operation?.snapshot?.operationId?.value !== id.toLowerCase())
      throw new Error("Unexpected operation");
    return reply.operation;
  }
  async list(query: HistoryQuery) {
    const bytes = ListOperationsRequest.encode({
      pageSize: Number(query.page_size ?? 0),
      pageToken: query.page_token ?? "",
    }).finish();
    const reply = ListOperationsResponse.decode(
      await this.rpc.request("rpc.operations.v1.list", bytes),
    );
    checkRpc(reply.error);
    return reply;
  }
}
