/**
 * Cross-webview zoom helpers.
 *
 * Tablio scales the UI with CSS `zoom`. Engines disagree on what `zoom` on
 * `<html>` does to the page's own size:
 *
 *   - Older WebKit (the WebKit2GTK the Linux build has used) shrinks the
 *     layout to compensate, so a zoomed `<html>` still fits the window.
 *   - Chromium/WebView2 and current WebKit (macOS 26, Playwright's WebKit)
 *     follow the standardized `zoom`: `height: 100%` is laid out first and
 *     then scaled, so at 110% the page is 10% taller than the window and
 *     the bottom of the UI is cut off (issue #298).
 *
 * Chromium is recognised by its user agent. The two WebKits share one, so
 * `needsZoomCompensation` measures WebKit once. Engines that don't
 * compensate get `zoom` on `<body>` plus the `.zoom-compensated` layout
 * rules; the others keep it on `<html>`.
 */

let cachedTarget: HTMLElement | null = null;
let cachedNeedsCompensation: boolean | null = null;

function measureNeedsCompensation(): boolean {
  if (typeof document === "undefined" || typeof window === "undefined") return false;
  // Chromium reports a zoomed element's box in its own zoomed space, so the
  // measurement below can't be used there.
  if (/Chrome|Edg/.test(navigator.userAgent)) return true;
  const html = document.documentElement;
  const previous = html.style.zoom;
  html.style.zoom = "200%";
  const zoomedHeight = html.getBoundingClientRect().height;
  html.style.zoom = previous;
  // WebKit reports window pixels: one that compensates keeps <html> at the
  // window's height, one that doesn't paints it at twice that.
  return zoomedHeight > window.innerHeight * 1.5;
}

/** True when `zoom` on `<html>` would make the page outgrow the window. */
export function needsZoomCompensation(): boolean {
  if (cachedNeedsCompensation === null) cachedNeedsCompensation = measureNeedsCompensation();
  return cachedNeedsCompensation;
}

/** The element CSS `zoom` and `--app-zoom` are written to (and read from). */
export function getZoomTarget(): HTMLElement {
  if (cachedTarget) return cachedTarget;
  cachedTarget = needsZoomCompensation() ? document.body : document.documentElement;
  return cachedTarget;
}

/** Reads the current zoom factor (e.g. 1.1 for 110%) regardless of which element holds it. */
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
