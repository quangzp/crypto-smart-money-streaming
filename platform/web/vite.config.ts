import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

// Dev: `npm run dev` → http://localhost:5173, /api chuyển tiếp sang Metrics API (python -m smplatform.serve)
export default defineConfig({
  plugins: [react()],
  server: {
    proxy: { "/api": process.env.API_URL ?? "http://localhost:8080" },
  },
  build: {
    outDir: "dist",
    sourcemap: false,
    rollupOptions: { output: { manualChunks: { echarts: ["echarts", "echarts-for-react"] } } },
  },
});
