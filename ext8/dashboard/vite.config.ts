import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

// The dashboard calls /api/... and Vite's dev server forwards those requests
// to the Dispatch API (stripping /api). So the browser only ever talks to
// one origin, and the Go API needs no CORS headers.
// DISPATCH_API changes where the API is (default http://localhost:8080).
const target = process.env.DISPATCH_API ?? "http://localhost:8080";

export default defineConfig({
  plugins: [react()],
  server: {
    port: 5173,
    proxy: {
      "/api": { target, changeOrigin: true, rewrite: (p) => p.replace(/^\/api/, "") },
    },
  },
  preview: {
    proxy: {
      "/api": { target, changeOrigin: true, rewrite: (p) => p.replace(/^\/api/, "") },
    },
  },
});
