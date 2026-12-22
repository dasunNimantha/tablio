import { test } from "@playwright/test";
import { openTable } from "./helpers";
test("zoom diagnostics", async ({ page, browserName }) => {
  await page.addInitScript(() => localStorage.setItem("tablio-zoom", "110"));
  await page.setViewportSize({ width: 1440, height: 900 });
  await page.goto("/");
  await openTable(page, "users");
  const d = await page.evaluate(() => {
    const html = document.documentElement;
    const probe = (target: HTMLElement) => {
      const prev = target.style.zoom; target.style.zoom = "200%";
      const m = document.createElement("div"); m.style.cssText = "position:absolute;top:0;left:0;width:1px;height:100%";
      target.appendChild(m); const r = { own: Math.round(target.getBoundingClientRect().height), child: Math.round(m.getBoundingClientRect().height) };
      m.remove(); target.style.zoom = prev; return r;
    };
    const pager = [...document.querySelectorAll("*")].find((e) => e.children.length === 0 && /Page \d+ of/.test(e.textContent ?? ""))!;
    return {
      innerH: window.innerHeight,
      bodyClass: document.body.className, htmlZoom: html.style.zoom, bodyZoom: document.body.style.zoom,
      pagerBottom: Math.round(pager.getBoundingClientRect().bottom),
      ua: navigator.userAgent.slice(0, 90),
    };
  });
  console.log("DIAG", browserName, JSON.stringify(d));
});
