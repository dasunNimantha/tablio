import { test, expect } from "@playwright/test";
import { openTable } from "./helpers";

// The whole app must fit the window at every zoom level. In WebKit, sizing
// the shell with `100vh` made it zoom% of the window tall, which pushed the
// pagination off-screen above 100% and left an empty band below 100%.
for (const zoomPercent of ["90", "100", "110", "125"]) {
  test(`toolbar and pagination both fit the window at ${zoomPercent}% zoom`, async ({ page }) => {
    await page.addInitScript((zoom) => localStorage.setItem("tablio-zoom", zoom), zoomPercent);
    await page.setViewportSize({ width: 1400, height: 900 });
    await page.goto("/");
    await openTable(page, "users");
    await expect(page.getByText(/Page \d+ of \d+/)).toBeInViewport({ ratio: 1 });
    await expect(page.locator(".grid-toolbar")).toBeInViewport({ ratio: 1 });
    await expect(page.locator(".tab.active")).toBeInViewport({ ratio: 1 });
    const shell = await page.locator(".app-root").boundingBox();
    expect(shell?.height).toBeCloseTo(900, -1);
  });
}
