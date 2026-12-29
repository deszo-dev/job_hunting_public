import { z } from "zod";

export const config = z.object({
  BFF_PORT: z.coerce.number().int().min(1).max(65535).default(3000),
  BFF_NATS_URL: z
    .url({ protocol: /^nats$/, hostname: /.+/ })
    .default("nats://127.0.0.1:4222"),
  BFF_RPC_TIMEOUT_MS: z.coerce.number().int().min(1).max(60000).default(5000),
});
export type Config = z.infer<typeof config>;
