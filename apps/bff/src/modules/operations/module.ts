import {
  Body,
  Controller,
  Get,
  HttpCode,
  Inject,
  Module,
  Param,
  Post,
  Query,
} from "@nestjs/common";
import {
  activeResponse,
  type CreateRequest,
  createRequest,
  createResponse,
  type HistoryQuery,
  historyQuery,
  historyResponse,
  noQuery,
  type OperationId,
  operationId,
} from "http-contracts";
import { ZodValidationPipe } from "nestjs-zod";
import { CoreModule } from "../../clients/core.js";
import { OperationsClient } from "../../clients/operations.js";
import { mapOperation } from "./mapper.js";

@Controller("operations")
class OperationsController {
  constructor(
    @Inject(OperationsClient) private readonly client: OperationsClient,
  ) {}

  @Post()
  @HttpCode(202)
  async create(
    @Body(new ZodValidationPipe(createRequest)) body: CreateRequest,
    @Query(new ZodValidationPipe(noQuery)) _query: unknown,
  ) {
    return createResponse.parse({
      operation_id: await this.client.create(body),
    });
  }

  @Get("active")
  async active(@Query(new ZodValidationPipe(noQuery)) _query: unknown) {
    const operation = await this.client.active();
    return activeResponse.parse({
      operation: operation ? mapOperation(operation) : null,
    });
  }

  @Get(":operation_id")
  async get(
    @Param("operation_id", new ZodValidationPipe(operationId)) id: OperationId,
    @Query(new ZodValidationPipe(noQuery)) _query: unknown,
  ) {
    return mapOperation(await this.client.get(id));
  }

  @Get()
  async list(@Query(new ZodValidationPipe(historyQuery)) query: HistoryQuery) {
    const page = await this.client.list(query);
    return historyResponse.parse({
      operations: page.operations.map(mapOperation),
      next_page_token: page.nextPageToken,
    });
  }
}

@Module({
  imports: [CoreModule],
  controllers: [OperationsController],
  providers: [OperationsClient],
})
export class OperationsModule {}
