// Run before the stylesheet so the first paint uses the selected mode.
(() => {
  const key = "novamesh.theme";
  const root = document.documentElement;
  const tint = document.querySelector('meta[name="theme-color"]');
  const system = window.matchMedia("(prefers-color-scheme: dark)");
  const normalize = value => value === "light" || value === "dark" ? value : "auto";
  let mode = "auto";
  let host;
  try {
    if (window.parent !== window) host = window.parent.document.documentElement;
  } catch { /* A cross-origin frame can still follow the system. */ }

  function apply() {
    const parentMode = normalize(host?.getAttribute("data-theme"));
    const auto = parentMode === "auto" ? (system.matches ? "dark" : "light") : parentMode;
    const theme = mode === "auto" ? auto : mode;
    root.dataset.theme = theme;
    tint.content = theme === "dark" ? "#141415" : "#f8f8f7";
    const radio = document.querySelector('input[name="appearance"][value="' + mode + '"]');
    if (radio) radio.checked = true;
  }

  function restore() {
    try { mode = normalize(localStorage.getItem(key)); } catch { /* Storage is optional. */ }
    apply();
  }
  restore();
  document.addEventListener("DOMContentLoaded", apply);
  document.addEventListener("change", event => {
    if (!event.target.matches('.appearance input[name="appearance"]')) return;
    mode = normalize(event.target.value);
    apply();
    try { localStorage.setItem(key, mode); } catch { /* Keep the tab selection. */ }
  });
  window.addEventListener("storage", event => {
    if (event.key === key || event.key === null) restore();
  });
  system.addEventListener("change", apply);

  // Observe only NovaEmby's published theme attribute on the embedding page.
  const observer = new MutationObserver(apply);
  function observe() {
    if (host) observer.observe(host, {attributes: true, attributeFilter: ["data-theme"]});
  }
  observe();
  window.addEventListener("pagehide", () => observer.disconnect());
  window.addEventListener("pageshow", event => {
    if (event.persisted) { observe(); restore(); }
  });
})();
