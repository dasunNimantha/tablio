import { test, expect } from "@playwright/test";
import { openTable } from "./helpers";

// The whole app must fit the window at every zoom level: in WebKit with
// standardized `zoom`, 110% used to push the pagination 10% off-screen.
for (const zoomPercent of ["100", "110", "125"]) {
  test(`toolbar and pagination both fit the window at ${zoomPercent}% zoom`, async ({ page }) => {
    await page.addInitScript((zoom) => localStorage.setItem("tablio-zoom", zoom), zoomPercent);
    await page.setViewportSize({ width: 1440, height: 900 });
    await page.goto("/");
    await openTable(page, "users");
    await expect(page.getByText(/Page \d+ of \d+/)).toBeInViewport({ ratio: 1 });
    await expect(page.locator(".grid-toolbar")).toBeInViewport({ ratio: 1 });
    await expect(page.locator(".tab.active")).toBeInViewport({ ratio: 1 });
  });
}
