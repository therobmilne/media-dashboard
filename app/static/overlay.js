/* Media Dashboard — recording-date overlay for Jellyfin's own web UI.
 * Injected into jellyfin-web/index.html (see inject-jellyfin-overlay.py on the
 * NAS). Stamps the recorded date onto each Recording card so identically-
 * titled recordings (sports, live events) are distinguishable while browsing
 * Jellyfin directly, without needing to open this dashboard.
 *
 * Reads its on/off flag from the same toggle as the dashboard's Recordings
 * tab (GET /api/recordings/overlay) — does nothing at all when off.
 */
(function () {
  "use strict";
  var API_BASE = "http://192.168.2.52:8891";
  var REFRESH_MS = 5 * 60 * 1000;
  var dateMap = {};   // Jellyfin item id -> {date, watched}
  var enabled = false;
  var observer = null;

  function fmtDate(iso) {
    if (!iso) return "";
    var d = new Date(iso);
    if (isNaN(d.getTime())) return "";
    return d.toLocaleDateString(undefined, { month: "short", day: "numeric" });
  }

  function fetchJson(path) {
    return fetch(API_BASE + path, { credentials: "omit" }).then(function (r) {
      if (!r.ok) throw new Error("HTTP " + r.status);
      return r.json();
    });
  }

  function loadRecordings() {
    fetchJson("/api/recordings").then(function (data) {
      var next = {};
      (data.items || []).forEach(function (r) {
        if (r.id) next[r.id] = { date: fmtDate(r.recorded), watched: !!r.watched };
      });
      dateMap = next;
      stampAll();
    }).catch(function () { /* dashboard unreachable — badges just won't appear */ });
  }

  function stampCard(card) {
    if (card.dataset.mdStamped) return;
    var id = card.getAttribute("data-id");
    var info = id && dateMap[id];
    if (!info || !info.date) return;
    var container = card.querySelector(".cardImageContainer") || card;
    var badge = document.createElement("div");
    badge.className = "md-overlay-badge";
    badge.textContent = (info.watched ? "✓ " : "") + info.date;
    badge.style.cssText =
      "position:absolute;top:4px;left:4px;z-index:3;pointer-events:none;" +
      "background:rgba(0,0,0,.72);color:#fff;font:600 11px system-ui,sans-serif;" +
      "padding:2px 6px;border-radius:5px;letter-spacing:.02em;";
    container.appendChild(badge);
    card.dataset.mdStamped = "1";
  }

  function stampAll() {
    if (!enabled) return;
    document.querySelectorAll('.card[data-type="Recording"]').forEach(stampCard);
  }

  function start() {
    if (observer) return;
    observer = new MutationObserver(function () { stampAll(); });
    observer.observe(document.body, { childList: true, subtree: true });
    stampAll();
    setInterval(loadRecordings, REFRESH_MS);
  }

  function stop() {
    if (observer) { observer.disconnect(); observer = null; }
    document.querySelectorAll(".md-overlay-badge").forEach(function (b) { b.remove(); });
    document.querySelectorAll('[data-md-stamped]').forEach(function (c) { delete c.dataset.mdStamped; });
  }

  function init() {
    fetchJson("/api/recordings/overlay").then(function (d) {
      enabled = !!d.enabled;
      if (enabled) { loadRecordings(); start(); } else { stop(); }
    }).catch(function () { /* dashboard unreachable at startup — try again next check */ });
  }

  init();
  setInterval(init, REFRESH_MS);   // picks up the toggle being flipped without a page reload
})();
