import { test, expect, type Page } from "@playwright/test";
import { openTable } from "./helpers";

// CSS zoom leaves sub-pixel edges, so allow 1px of rounding.
async function expectInsideWindow(page: Page, selector: string) {
  const box = await page.locator(selector).first().boundingBox();
  const viewport = page.viewportSize()!;
  expect(box, selector).not.toBeNull();
  expect(box!.y, `${selector} top`).toBeGreaterThanOrEqual(-1);
  expect(box!.x, `${selector} left`).toBeGreaterThanOrEqual(-1);
  expect(box!.y + box!.height, `${selector} bottom`).toBeLessThanOrEqual(viewport.height + 1);
  expect(box!.x + box!.width, `${selector} right`).toBeLessThanOrEqual(viewport.width + 1);
}

// The whole app must fit the window at every zoom level. In WebKit, sizing
// the shell with `100vh` made it zoom% of the window tall, which pushed the
// pagination off-screen above 100% and left an empty band below 100%.
for (const zoomPercent of ["90", "100", "110", "125"]) {
  test(`toolbar and pagination both fit the window at ${zoomPercent}% zoom`, async ({ page }) => {
    await page.addInitScript((zoom) => localStorage.setItem("tablio-zoom", zoom), zoomPercent);
    await page.setViewportSize({ width: 1400, height: 900 });
    await page.goto("/");
    await openTable(page, "users");
    await expect(page.getByText(/Page \d+ of \d+/)).toBeVisible();
    await expectInsideWindow(page, ".grid-pagination");
    await expectInsideWindow(page, ".grid-toolbar");
    await expectInsideWindow(page, ".tab.active");
    const shell = await page.locator(".app-root").boundingBox();
    expect(shell?.height).toBeCloseTo(900, -1);
  });
}
