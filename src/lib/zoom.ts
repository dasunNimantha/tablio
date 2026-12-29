/**
 * Cross-webview zoom helpers.
 *
 * Tablio scales the UI with CSS `zoom` on `<html>`, in every webview we
 * ship (WebView2, macOS WKWebView, WebKitGTK). There, `100%` heights still
 * resolve to the full window, but `vh` does not everywhere: macOS WebKit
 * multiplies it by the zoom. So the app shell is sized with `100%`, never
 * `vh` (issue #298).
 *
 * Chromium used to zoom `<body>` and stretch it by `1/zoom` instead. Under
 * current Chromium that over-compensates below 100% and cuts off the right
 * and bottom of the window, so every engine now takes the same path.
 */

/** The element CSS `zoom` and `--app-zoom` are written to (and read from). */
export function getZoomTarget(): HTMLElement {
  return document.documentElement;
}

/** Reads the current zoom factor (e.g. 1.1 for 110%). */
export function readZoomFactor(): number {
  const raw = getZoomTarget().style.zoom;
  const n = parseFloat(raw || "100");
  return Number.isFinite(n) && n > 0 ? n / 100 : 1;
}

/**
 * Default UI zoom for this platform, in percent. Windows already ships a
 * 125% OS scale on most 1080p laptops, so layering our 110% default on top
 * compounds to ~137%; it defaults to 100% there and 110% elsewhere. Used
 * for the initial zoom and for Ctrl+0 / clicking the zoom indicator.
 */
export function defaultZoomPercent(
  nav: Pick<Navigator, "userAgent" | "platform"> | undefined = typeof navigator === "undefined" ? undefined : navigator,
): number {
  if (!nav) return 110;
  const isWindows = /Windows/i.test(nav.userAgent) || /^Win/i.test(nav.platform);
  return isWindows ? 100 : 110;
}
