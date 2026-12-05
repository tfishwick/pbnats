import react from "@vitejs/plugin-react"
import { defineConfig } from "vite"

// `npm run dev` proxies the watch stream to the Go server on :8080.
export default defineConfig({
	plugins: [react()],
	server: { proxy: { "/watch": "http://localhost:8080" } },
})
