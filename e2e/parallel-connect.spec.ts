import { test, expect } from "@playwright/test";

test("a connection opens while another one is still connecting", async ({ page }) => {
  await page.addInitScript(() => {
    (window as unknown as { __mockOverride: (cmd: string, args?: Record<string, any>) => unknown }).__mockOverride =
      async (cmd, args) => {
        if (cmd === "connect" && args?.config?.name === "Staging DB") {
          await new Promise((resolve) => setTimeout(resolve, 4000));
        }
        return undefined;
      };
  });
  await page.goto("/");
  await page.locator(".tree-label", { hasText: "Staging DB" }).dblclick();
  await page.locator(".tree-label", { hasText: "Local Postgres" }).dblclick();
  // Local Postgres connects and expands while Staging DB is still waiting.
  await expect(page.locator(".tree-node .tree-label", { hasText: /^postgres$/ })).toBeVisible({ timeout: 3000 });
});
