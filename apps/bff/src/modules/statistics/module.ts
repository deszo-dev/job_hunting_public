import { Controller, Get, Inject, Module, Query } from "@nestjs/common";
import { noQuery, storageSummary } from "http-contracts";
import { ZodValidationPipe } from "nestjs-zod";
import { CoreModule } from "../../clients/core.js";
import { StorageClient } from "../../clients/storage.js";

@Controller("storage")
class StatisticsController {
  constructor(@Inject(StorageClient) private readonly client: StorageClient) {}

  @Get("summary")
  async summary(@Query(new ZodValidationPipe(noQuery)) _query: unknown) {
    const s = await this.client.summary();
    return storageSummary.parse({
      sources: String(s.sources),
      originals: String(s.originals),
      updates: String(s.updates),
      content_bytes: String(s.contentBytes),
      attachments: String(s.attachments),
      attachment_bytes: String(s.attachmentBytes),
    });
  }
}
@Module({
  imports: [CoreModule],
  controllers: [StatisticsController],
  providers: [StorageClient],
})
export class StatisticsModule {}
