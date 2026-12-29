import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";
import { z } from "zod";

const { BFF_PORT } = process.env;
const port = z.coerce
  .number()
  .int()
  .min(1)
  .max(65535)
  .parse(BFF_PORT ?? 3000);
const local = {
  host: "127.0.0.1",
  strictPort: true,
  cors: false,
  // Передаём исходные Host и Origin в LocalGuard.
  proxy: {
    "/api": { target: `http://127.0.0.1:${port}`, changeOrigin: false },
  },
};
export default defineConfig({
  plugins: [react()],
  server: local,
  preview: local,
});
