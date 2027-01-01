import sitemap from "@astrojs/sitemap";
import { defineConfig } from "astro/config";

export default defineConfig({
  site: "https://wallandavid.github.io",
  base: "/apify-brazil-suite",
  trailingSlash: "always",
  integrations: [sitemap()],
});
