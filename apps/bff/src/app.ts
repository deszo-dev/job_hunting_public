import { type INestApplication, Module } from "@nestjs/common";
import { ConfigModule } from "@nestjs/config";
import { Logger, LoggerModule } from "nestjs-pino";
import { config } from "./config.js";
import { HttpErrors } from "./errors.js";
import { LocalGuard } from "./local.guard.js";
import { OperationsModule } from "./modules/operations/module.js";
import { StatisticsModule } from "./modules/statistics/module.js";

@Module({
  imports: [
    ConfigModule.forRoot({
      ignoreEnvFile: true,
      isGlobal: true,
      validate: (env) => config.parse(env),
    }),
    LoggerModule.forRoot({
      pinoHttp: {
        autoLogging: false,
        wrapSerializers: false,
        serializers: {
          req: () => undefined,
          res: () => undefined,
          err: () => undefined,
        },
      },
    }),
    OperationsModule,
    StatisticsModule,
  ],
})
export class AppModule {}

export function configure(app: INestApplication) {
  app.setGlobalPrefix("api");
  app.useGlobalGuards(new LocalGuard());
  app.useGlobalFilters(new HttpErrors(app.get(Logger)));
}
