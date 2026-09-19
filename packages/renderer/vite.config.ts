import { fileURLToPath } from "node:url";
import tailwindcss from "@tailwindcss/vite";
import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

const root = fileURLToPath(new URL(".", import.meta.url));
const headers = {
  "Cross-Origin-Opener-Policy": "same-origin",
  "Cross-Origin-Embedder-Policy": "require-corp",
  "Cross-Origin-Resource-Policy": "same-origin",
};

export default defineConfig(({ mode }) => ({
  root,
  base: "./",
  plugins: [react(), tailwindcss()],
  publicDir: mode === "host" ? "host" : false,
  worker: { format: "es" },
  server: { headers, port: 5178, strictPort: true },
  preview: { headers, port: 4178, strictPort: true },
  optimizeDeps: { exclude: ["@aster/renderer"] },
  // A classic bundle can be loaded by WKWebView.loadFileURL without module CORS.
  define: mode === "host" ? { "process.env.NODE_ENV": JSON.stringify("production") } : {},
  build: {
    outDir: mode === "host" ? "dist" : "dist-fixture",
    emptyOutDir: true,
    target: "es2022",
    cssCodeSplit: false,
    assetsInlineLimit: 0,
    lib: mode === "host" ? {
      entry: fileURLToPath(new URL("./src/main.tsx", import.meta.url)),
      name: "AsterRendererBundle",
      formats: ["iife"],
      fileName: () => "renderer.js",
      cssFileName: "renderer",
    } : false,
  },
}));
