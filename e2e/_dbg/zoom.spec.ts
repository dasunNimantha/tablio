import { test } from "@playwright/test";
import { openTable } from "../helpers";
for (const zoom of ["100", "110", "125"]) {
  test(`layout at ${zoom}%`, async ({ page, browserName }) => {
    await page.addInitScript((z) => localStorage.setItem("tablio-zoom", z), zoom);
    await page.setViewportSize({ width: 1680, height: 1000 });
    await page.goto("/");
    await openTable(page, "users");
    await page.locator(".ag-row").first().waitFor();
    const m = await page.evaluate(() => {
      const pager = document.querySelector(".grid-pagination, .pagination, [class*='pagination']") as HTMLElement | null;
      const r = pager?.getBoundingClientRect();
      return {
        ua: /Chrome/.test(navigator.userAgent) ? "chromium" : "webkit",
        innerH: window.innerHeight,
        htmlScrollH: document.documentElement.scrollHeight,
        bodyScrollH: document.body.scrollHeight,
        htmlZoom: document.documentElement.style.zoom,
        bodyZoom: document.body.style.zoom,
        pagerBottom: r ? Math.round(r.bottom) : null,
        pagerVisible: r ? r.bottom <= window.innerHeight + 1 : null,
      };
    });
    console.log(browserName, zoom, JSON.stringify(m));
  });
}
