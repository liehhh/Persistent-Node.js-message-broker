import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

// `pnpm console` (dev server): forward the management API to a broker started with --management-port 7071.
export default defineConfig({
  plugins: [react()],
  server: { proxy: { "/api": "http://127.0.0.1:7071" } },
});
