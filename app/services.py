"""Data-access helpers for the media dashboard.

Talks to Radarr/Sonarr/Jellyfin/Jellystat over the compose network, reads and
writes the Recyclarr + Janitorr YAML configs (round-trip, comments preserved),
and drives the docker engine over the local socket for restart/sync actions.
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import re
import shutil
import sqlite3
import tempfile
import time
import urllib.parse
from datetime import datetime, timedelta, timezone

import guessit
import httpx

log = logging.getLogger("media-dashboard")
from ruamel.yaml import YAML
from ruamel.yaml import YAMLError

RADARR_URL = os.getenv("RADARR_URL", "http://radarr:7878")
RADARR_KEY = os.getenv("RADARR_KEY", "")
SONARR_URL = os.getenv("SONARR_URL", "http://sonarr:8989")
SONARR_KEY = os.getenv("SONARR_KEY", "")
JELLYFIN_URL = os.getenv("JELLYFIN_URL", "http://jellyfin:8096")
JELLYFIN_PUBLIC_URL = os.getenv("JELLYFIN_PUBLIC_URL", JELLYFIN_URL)
JELLYFIN_SERVER_ID = os.getenv("JELLYFIN_SERVER_ID", "")
JELLYFIN_KEY = os.getenv("JELLYFIN_KEY", "")
JELLYSTAT_URL = os.getenv("JELLYSTAT_URL", "http://jellystat:3000")
JELLYSTAT_KEY = os.getenv("JELLYSTAT_KEY", "")
STRM_LOGS_DIR = os.getenv("STRM_LOGS_DIR", "/configs/strm-logs")
DEDUPE_SCHEDULE_FILE = os.path.join(STRM_LOGS_DIR, "dedupe-strm-schedule.json")
DOWNLOAD_PREFERRED_FILE = os.path.join(STRM_LOGS_DIR, "download-preferred-shows.json")
DATA_DIR = os.getenv("DATA_DIR", "/data")
TV_RW_DIR = os.getenv("TV_RW_DIR", "/storage-rw/tv-shows")
VOD_MOVIES_RW_DIR = os.getenv("VOD_MOVIES_RW_DIR", "/storage-rw/vod-movies")
MOVIES_RW_DIR = os.getenv("MOVIES_RW_DIR", "/storage-rw/movies")
STRM_QUARANTINE_DIR = os.getenv("STRM_QUARANTINE_DIR", "/quarantine")
TENTACLE_DB = os.getenv("TENTACLE_DB", "/tentacle-db/tentacle.db")
TENTACLE_URL = os.getenv("TENTACLE_URL", "http://192.168.2.52:8888")
TENTACLE_SECRET = os.getenv("TENTACLE_SECRET", "")
JANITORR_LOGS_DIR = os.getenv("JANITORR_LOGS_DIR", "/configs/janitorr-logs")
SETTINGS_FILE = os.path.join(DATA_DIR, "settings.json")
DELETION_LOG_FILE = os.path.join(DATA_DIR, "deletion-log.jsonl")

DEFAULT_SETTINGS = {
    "recordings_cap_enabled": False,
    "recordings_cap_gb": 200,
    "jellyfin_overlay_enabled": False,
    "orphan_auto_apply_enabled": False,
    "missing_search_auto_enabled": False,
    "missing_search_state": {},   # {seriesId (str): iso timestamp of last auto-search attempt}
    "downloads_auto_fix_enabled": True,   # user explicitly asked for this to be fully automatic by default
    "downloads_auto_cleanup_blocked_enabled": True,  # same default -- these files are 100% dead weight,
                                                       # Radarr/Sonarr already decided never to import them
    "downloads_stall_state": {},  # {downloadId: {sizeleft, since}} -- see update_download_stall_tracking()
}

# ---------------------------------------------------------------- quality groups
# TRaSH's quality ladder has far more entries than a person ever needs to see:
# several are numerically identical in this config (WEBDL/WEBRip at the same
# resolution always share a size target here) and several only ever apply if a
# movie/show is manually switched off its default profile. Grouping collapses
# the true duplicates into one control and tucks the rarely-relevant ones behind
# "Advanced" instead of presenting all 12/8 raw quality names as equals.
RADARR_GROUPS = [
    {"key": "web1080", "label": "1080p", "primary": True,
     "note": "The size for a normal movie download today.",
     "members": ["WEBDL-1080p", "WEBRip-1080p"]},
    {"key": "bluray1080", "label": "1080p Blu-ray", "primary": True,
     "note": "Movies sourced from a Blu-ray disc — usually a bit bigger and cleaner than a web release.",
     "members": ["Bluray-1080p"]},
    {"key": "bluray720", "label": "720p Blu-ray", "primary": True,
     "note": "Lower-resolution Blu-ray releases.",
     "members": ["Bluray-720p"]},
    {"key": "web720", "label": "720p (fallback)", "primary": False,
     "note": "Only used when no 1080p release exists yet for a movie.",
     "members": ["WEBDL-720p", "WEBRip-720p", "HDTV-720p"]},
    {"key": "hdtv1080", "label": "1080p broadcast", "primary": False,
     "note": "Over-the-air broadcast rips — rare for movies.",
     "members": ["HDTV-1080p"]},
    {"key": "remux1080", "label": "1080p Remux", "primary": False,
     "note": "Untouched disc copies — huge files. Only matters if a movie is switched to a Remux profile.",
     "members": ["Remux-1080p"]},
    {"key": "web2160", "label": "4K", "primary": False,
     "note": "Only applies if a movie is manually switched to a 4K profile.",
     "members": ["WEBDL-2160p", "WEBRip-2160p"]},
    {"key": "bluray2160", "label": "4K Blu-ray", "primary": False,
     "note": "4K Blu-ray rips. Only matters on a 4K profile.",
     "members": ["Bluray-2160p"]},
]

SONARR_GROUPS = [
    {"key": "web1080", "label": "1080p", "primary": True,
     "note": "The size for every normal TV download today — Sonarr's default profile only downloads 1080p web releases.",
     "members": ["WEBDL-1080p", "WEBRip-1080p", "HDTV-1080p"]},
    {"key": "web720", "label": "720p", "primary": False,
     "note": "Only used if a specific show is manually switched to a lower-quality profile.",
     "members": ["WEBDL-720p", "WEBRip-720p", "HDTV-720p"]},
    {"key": "bluray1080", "label": "1080p Blu-ray", "primary": False,
     "note": "Blu-ray sourced episodes — rare for TV.",
     "members": ["Bluray-1080p"]},
    {"key": "bluray720", "label": "720p Blu-ray", "primary": False,
     "note": "Rare.",
     "members": ["Bluray-720p"]},
]

QUALITY_GROUPS = {"radarr": RADARR_GROUPS, "sonarr": SONARR_GROUPS}

# ------------------------------------------------------------------ janitorr presets
# Same four free-space thresholds every time; only the day counts change. Named
# so the UI can offer "pick a vibe" buttons instead of 8 raw number fields.
JANITORR_PRESETS = {
    "conservative": {10: 30, 15: 90, 20: 180, 25: 365},
    "balanced": {15: 30, 20: 90, 25: 180, 30: 365},
    "aggressive": {20: 14, 25: 30, 30: 90, 35: 180},
}

RECYCLARR_RADARR_YML = os.getenv("RECYCLARR_RADARR_YML", "/configs/recyclarr/hd-bluray-web.yml")
RECYCLARR_SONARR_YML = os.getenv("RECYCLARR_SONARR_YML", "/configs/recyclarr/web-1080p.yml")
JANITORR_YML = os.getenv("JANITORR_YML", "/configs/janitorr/application.yml")
SCHEDULARR_DB = os.getenv("SCHEDULARR_DB", "/configs/tvsched/schedularr.db")
TVSCHED_ENV = os.getenv("TVSCHED_ENV", "/configs/tvsched-env")
STORAGE_PATH = os.getenv("STORAGE_PATH", "/storage")
DOCKER_SOCK = os.getenv("DOCKER_SOCK", "/var/run/docker.sock")

KEEP_TAG = "janitorr-keep"

yaml = YAML()
yaml.preserve_quotes = True

_norm_re = re.compile(r"[^a-z0-9]+")


def norm(s: str | None) -> str:
    return _norm_re.sub(" ", (s or "").lower()).strip()


def _atomic_write(path: str, write_fn) -> None:
    """Write via a temp file + os.replace instead of truncating path in place.
    write_fn(file_obj) does the actual writing. A crash or kill mid-write (OOM, host
    power loss) now leaves either the old, intact file or the new, intact file --
    never a truncated/corrupt one. Matters most for JANITORR_YML, since a corrupt
    read there means Janitorr fails to start and the whole movie/TV cleanup pipeline
    silently stops until someone notices."""
    directory = os.path.dirname(path) or "."
    fd, tmp_path = tempfile.mkstemp(dir=directory, prefix=".tmp-", suffix=os.path.basename(path))
    try:
        with os.fdopen(fd, "w") as f:
            write_fn(f)
        # mkstemp creates the temp file 0600 owned by our own uid, which loses the
        # original file's ownership/mode on replace -- e.g. Recyclarr reads these
        # YAMLs as uid 1000 while this app runs as root, so without this, its next
        # sync read would silently fail with permission denied.
        try:
            st = os.stat(path)
            os.chmod(tmp_path, st.st_mode)
            os.chown(tmp_path, st.st_uid, st.st_gid)
        except FileNotFoundError:
            pass
        os.replace(tmp_path, path)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(tmp_path)
        raise


def parse_jf_date(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        return datetime.strptime(value[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def age_days(ref: datetime | None) -> float | None:
    if not ref:
        return None
    return (datetime.now(timezone.utc) - ref).total_seconds() / 86400


# ---------------------------------------------------------------- tiny cache
_cache: dict[str, tuple[float, object]] = {}


def cache_get(key: str, ttl: float):
    hit = _cache.get(key)
    if hit and time.monotonic() - hit[0] < ttl:
        return hit[1]
    return None


def cache_put(key: str, value):
    _cache[key] = (time.monotonic(), value)
    return value


def cache_clear(prefix: str = ""):
    for k in [k for k in _cache if k.startswith(prefix)]:
        _cache.pop(k, None)


# ---------------------------------------------------------------- arr client
def _http_timeout(total: float) -> httpx.Timeout:
    """Long read timeout, SHORT connect timeout. With a single flat timeout,
    an upstream that's unreachable-at-the-network-level (host down, dropped
    mount, firewall) stalls the caller for the FULL read timeout before
    failing -- measured live (2026-08-06): the Overview endpoint hung 60.1 s
    on a blackholed Radarr address before surfacing an empty ConnectTimeout.
    A refused connection (service stopped, port closed) was always fast; it's
    specifically the no-response case that needs the separate connect bound.
    5 s is generous for containers one bridge apart."""
    return httpx.Timeout(total, connect=5)


def _arr(url: str, key: str) -> httpx.AsyncClient:
    return httpx.AsyncClient(base_url=url, headers={"X-Api-Key": key}, timeout=_http_timeout(60))


def arr_conn(app: str) -> tuple[str, str]:
    if app == "radarr":
        return RADARR_URL, RADARR_KEY
    if app == "sonarr":
        return SONARR_URL, SONARR_KEY
    raise ValueError(f"unknown app {app!r}")


def _arr_raise_for_status(r) -> None:
    """Radarr/Sonarr put the actually-useful validation reason (e.g. "This
    movie has already been added") in the JSON body of a 400, which
    httpx's own raise_for_status() never looks at -- callers otherwise only
    ever see a generic "400 Bad Request" with no way to tell a real bug from
    an expected validation rejection.

    Unhandled 5xx (Radarr's own RadarrErrorPipeline) use a different shape --
    {"message": ..., "description": <full C# stack trace>} -- surface just
    the message, never the stack trace. Confirmed live (2026-08-05): a "grab
    anyway" 500 that looked totally generic ("Server error '500 Internal
    Server Error'...") was actually Radarr reporting "Failed to connect to
    qBittorrent, check your settings" -- a real, actionable reason the user
    had no way to see before. Status code is kept in the raised message so
    callers checking for "500" (e.g. grab_release's one-retry-on-transient-
    blip logic) keep working the same as before."""
    if r.status_code < 400:
        return
    try:
        body = r.json()
        if isinstance(body, list):
            msgs = [e["errorMessage"] for e in body if isinstance(e, dict) and e.get("errorMessage")]
            if msgs:
                raise RuntimeError("; ".join(msgs))
        elif isinstance(body, dict) and body.get("message"):
            raise RuntimeError(f"{r.status_code}: {body['message']}")
    except (ValueError, KeyError, TypeError):
        pass
    r.raise_for_status()


async def arr_get(app: str, path: str, **params):
    url, key = arr_conn(app)
    async with _arr(url, key) as c:
        r = await c.get(f"/api/v3/{path}", params=params)
        r.raise_for_status()
        return r.json()


async def arr_put(app: str, path: str, body):
    url, key = arr_conn(app)
    async with _arr(url, key) as c:
        r = await c.put(f"/api/v3/{path}", json=body)
        _arr_raise_for_status(r)
        return r.json() if r.text else None


async def arr_delete(app: str, path: str):
    """A 404 here means the file/record is already gone — exactly the state
    the caller wanted, most often because the dashboard's cached duplicates
    list is a few minutes stale (or the recurring host-cron sweep already
    handled it independently). Treat that as success, not failure, instead
    of surfacing a scary error for something that's already resolved."""
    url, key = arr_conn(app)
    async with _arr(url, key) as c:
        r = await c.delete(f"/api/v3/{path}")
        if r.status_code == 404:
            return
        # Same unwrapping as every other write helper here: Radarr/Sonarr put
        # the real reason in the JSON body (found live 2026-08-06: a recurring
        # episodefile delete failure surfaced only as a generic "500 Internal
        # Server Error" while Sonarr's own body said "Unable to delete episode
        # file: Access to the path ... is denied" -- a filesystem-permission
        # problem nobody could see from the dashboard's logs).
        _arr_raise_for_status(r)


async def arr_post(app: str, path: str, body):
    url, key = arr_conn(app)
    async with _arr(url, key) as c:
        r = await c.post(f"/api/v3/{path}", json=body)
        _arr_raise_for_status(r)
        return r.json() if r.text else None


async def keep_tag_id(app: str) -> int:
    tags = await arr_get(app, "tag")
    for t in tags:
        if t["label"] == KEEP_TAG:
            return t["id"]
    created = await arr_post(app, "tag", {"label": KEEP_TAG})
    return created["id"]


# ------------------------------------------------------------------ jellyfin
async def jf_get(path: str, **params):
    async with httpx.AsyncClient(
        base_url=JELLYFIN_URL, headers={"X-Emby-Token": JELLYFIN_KEY}, timeout=_http_timeout(60)
    ) as c:
        r = await c.get(path, params=params)
        r.raise_for_status()
        return r.json()


async def jf_get_bytes(path: str, **params) -> tuple[bytes, str]:
    """Like jf_get but for binary responses (images) -- returns (content, content-type)."""
    async with httpx.AsyncClient(
        base_url=JELLYFIN_URL, headers={"X-Emby-Token": JELLYFIN_KEY}, timeout=_http_timeout(30)
    ) as c:
        r = await c.get(path, params=params)
        r.raise_for_status()
        return r.content, r.headers.get("content-type", "image/jpeg")


def jellyfin_deep_link(item_id: str) -> str:
    return f"{JELLYFIN_PUBLIC_URL}/web/#/details?id={item_id}&serverId={JELLYFIN_SERVER_ID}"


def jellyfin_poster_url(item_id: str, tag: str, image_type: str = "Primary", width: int = 200) -> str:
    # Proxied through this app's own /api/poster endpoint rather than pointing the
    # browser straight at Jellyfin with the API key in the URL -- that key can also
    # delete library items (see jf_delete), so it must never reach the client. The
    # backend fetches from Jellyfin itself (over the internal JELLYFIN_URL) and
    # streams the bytes back; the key never leaves the server.
    return f"/api/poster/{item_id}?tag={tag}&image_type={image_type}&width={width}"


async def jellyfin_index() -> dict:
    """tmdb/tvdb id -> {id, tag} plus a normalized-name fallback, so movies/shows
    from Radarr/Sonarr can be matched to a Jellyfin library item for a poster
    and a click-through link, without needing Jellyfin's own ids."""
    cached = cache_get("jf_index", 1800)
    if cached is not None:
        return cached
    out = {"movies": {}, "series": {}, "movie_names": {}, "series_names": {}}
    for kind, id_field, id_key, name_key in (
        ("Movie", "Tmdb", "movies", "movie_names"),
        ("Series", "Tvdb", "series", "series_names"),
    ):
        data = await jf_get(
            f"/Users/{os.getenv('JELLYFIN_USER_ID', '')}/Items",
            IncludeItemTypes=kind, Recursive="true",
            Fields="ProviderIds,ImageTags", Limit=100000,
        )
        for it in data.get("Items", []):
            tags = it.get("ImageTags") or {}
            # Prefer the real poster; fall back to whatever Jellyfin did fetch
            # rather than showing nothing, when its own metadata scan never
            # pulled Primary art for this item (common on rarer library items).
            image_type = "Primary" if "Primary" in tags else ("Thumb" if "Thumb" in tags else ("Logo" if "Logo" in tags else None))
            if not image_type:
                continue
            entry = {"id": it["Id"], "tag": tags[image_type], "image_type": image_type}
            pid = (it.get("ProviderIds") or {}).get(id_field)
            if pid and str(pid).isdigit():
                out[id_key][int(pid)] = entry
            out[name_key].setdefault(norm(it.get("Name")), entry)
    return cache_put("jf_index", out)


async def jf_delete(item_id: str) -> None:
    """A 404 here means the item is already gone -- most often because a second,
    independent process (TV Schedularr's own age-based sweep, or this app's own
    concurrent recordings-cap sweep) already removed it. Treat that as success,
    same reasoning as arr_delete's identical 404 tolerance below."""
    async with httpx.AsyncClient(
        base_url=JELLYFIN_URL, headers={"X-Emby-Token": JELLYFIN_KEY}, timeout=_http_timeout(60)
    ) as c:
        r = await c.delete(f"/Items/{item_id}")
        if r.status_code == 404:
            return
        r.raise_for_status()


async def jellyfin_favorites() -> dict:
    """Favorite Movie/Series across ALL users (Janitorr's exclude-favorited
    honours any user's star). Returns tmdb ids, tvdb ids and normalized names."""
    cached = cache_get("jf_favs", 300)
    if cached is not None:
        return cached
    fav = {"tmdb": set(), "tvdb": set(), "names": set()}
    users = await jf_get("/Users")
    for u in users:
        data = await jf_get(
            f"/Users/{u['Id']}/Items",
            Filters="IsFavorite", Recursive="true",
            IncludeItemTypes="Movie,Series", Fields="ProviderIds",
        )
        for it in data.get("Items", []):
            pids = it.get("ProviderIds") or {}
            for k, v in pids.items():
                if k.lower() == "tmdb" and str(v).isdigit():
                    fav["tmdb"].add(int(v))
                if k.lower() == "tvdb" and str(v).isdigit():
                    fav["tvdb"].add(int(v))
            fav["names"].add(norm(it.get("Name")))
    return cache_put("jf_favs", fav)


# ----------------------------------------------------------------- jellystat
async def jellystat_history() -> dict:
    """Last-watched maps derived from Jellystat playback activity (>=60s plays,
    same minimum Janitorr uses). Keyed by normalized title."""
    cached = cache_get("js_hist", 300)
    if cached is not None:
        return cached
    movies: dict[str, datetime] = {}
    series: dict[str, datetime] = {}
    async with httpx.AsyncClient(
        base_url=JELLYSTAT_URL, headers={"x-api-token": JELLYSTAT_KEY}, timeout=_http_timeout(60)
    ) as c:
        page, pages = 1, 1
        while page <= pages:
            r = await c.get("/api/getHistory", params={"size": 500, "page": page})
            r.raise_for_status()
            data = r.json()
            pages = int(data.get("pages") or 1)
            for row in data.get("results", []):
                if (row.get("PlaybackDuration") or 0) < 60:
                    continue
                when = parse_jf_date(row.get("ActivityDateInserted"))
                if not when:
                    continue
                if row.get("SeriesName"):
                    key = norm(row["SeriesName"])
                    if key and (key not in series or when > series[key]):
                        series[key] = when
                elif row.get("NowPlayingItemName"):
                    key = norm(row["NowPlayingItemName"])
                    if key and (key not in movies or when > movies[key]):
                        movies[key] = when
            page += 1
    return cache_put("js_hist", {"movies": movies, "series": series})


# ------------------------------------------------------------ recyclarr YAML
def _recyclarr_file(app: str) -> str:
    return RECYCLARR_RADARR_YML if app == "radarr" else RECYCLARR_SONARR_YML


def _recyclarr_qualities_node(doc, app: str):
    instances = doc[app]
    inst = instances[next(iter(instances))]
    return inst["quality_definition"]["qualities"]


def read_recyclarr_qualities(app: str) -> list[dict]:
    try:
        with open(_recyclarr_file(app)) as f:
            doc = yaml.load(f)
        return [
            {"name": q["name"], "preferred": float(q["preferred"]), "max": float(q["max"])}
            for q in _recyclarr_qualities_node(doc, app)
        ]
    except (KeyError, TypeError, ValueError, YAMLError) as e:
        # Same reasoning and same scoped (not blanket-Exception) approach as
        # read_janitorr()'s identical fix -- a malformed/corrupted Recyclarr
        # YAML raised uncaught here too, taking down /api/quality entirely
        # instead of a clean, specific error.
        raise RuntimeError(f"Recyclarr's {app} config file ({_recyclarr_file(app)}) is missing an expected section or has invalid YAML: {e}") from e


def write_recyclarr_qualities(app: str, updates: dict[str, dict]) -> list[str]:
    """updates: {quality name: {preferred, max}}. Returns names actually changed."""
    path = _recyclarr_file(app)
    try:
        with open(path) as f:
            doc = yaml.load(f)
        nodes = _recyclarr_qualities_node(doc, app)
    except (KeyError, TypeError, ValueError, YAMLError) as e:
        # Same gap, write side, as read_recyclarr_qualities() -- round 9's
        # systematic sweep of every YAML read site found this one too. Not a
        # data-integrity risk (the actual disk write below is
        # read-then-atomic-replace, and this fails before ever reaching it,
        # so a malformed file just means the save doesn't happen, not that
        # it happens wrong) but still deserves the same specific message
        # instead of falling through to the generic catch-all.
        raise RuntimeError(f"Recyclarr's {app} config file ({path}) is missing an expected section or has invalid YAML: {e}") from e
    changed = []
    for q in nodes:
        upd = updates.get(q["name"])
        if not upd:
            continue
        pref, mx = round(float(upd["preferred"]), 1), round(float(upd["max"]), 1)
        if float(q["preferred"]) != pref or float(q["max"]) != mx:
            q["preferred"] = int(pref) if pref.is_integer() else pref
            q["max"] = int(mx) if mx.is_integer() else mx
            changed.append(q["name"])
    if changed:
        _atomic_write(path, lambda f: yaml.dump(doc, f))
    return changed


async def push_arr_quality_definitions(app: str, updates: dict[str, dict]) -> list[str]:
    """Apply the same sizes straight to Radarr/Sonarr so the change is live now
    (the YAML keeps Recyclarr's nightly sync in agreement)."""
    defs = await arr_get(app, "qualitydefinition")
    changed = []
    for d in defs:
        upd = updates.get(d.get("title"))
        if not upd:
            continue
        pref, mx = float(upd["preferred"]), float(upd["max"])
        if d.get("preferredSize") != pref or d.get("maxSize") != mx:
            d["preferredSize"], d["maxSize"] = pref, mx
            changed.append(d["title"])
    if changed:
        await arr_put(app, "qualitydefinition/update", defs)
    return changed


def quality_groups_read(app: str, yaml_qualities: list[dict], live: dict[str, dict]) -> list[dict]:
    """Collapse the raw per-quality-name rows into the grouped view: one row per
    QUALITY_GROUPS entry, using its first member's value (they're expected to
    already match — `mixed` flags it if a manual edit made them diverge)."""
    by_name = {q["name"]: q for q in yaml_qualities}
    out = []
    for g in QUALITY_GROUPS[app]:
        members = g["members"]
        vals = [by_name[m] for m in members if m in by_name]
        if not vals:
            continue
        pref, mx = vals[0]["preferred"], vals[0]["max"]
        mixed = any(v["preferred"] != pref or v["max"] != mx for v in vals)
        min_floor = max((live.get(m, {}).get("min") or 0) for m in members)
        live_vals = [live.get(m, {}) for m in members]
        in_sync = all(
            lv.get("preferred") == pref and lv.get("max") == mx for lv in live_vals
        )
        out.append({
            "key": g["key"], "label": g["label"], "note": g["note"], "primary": g["primary"],
            "members": members, "min": min_floor, "preferred": pref, "max": mx,
            "mixed": mixed, "in_sync": in_sync,
        })
    return out


def expand_group_updates(app: str, group_updates: dict[str, dict]) -> dict[str, dict]:
    """{group key: {preferred, max}} -> {quality name: {preferred, max}} so the
    existing per-quality read/write helpers don't need to know about groups."""
    groups_by_key = {g["key"]: g for g in QUALITY_GROUPS[app]}
    updates: dict[str, dict] = {}
    for key, vals in group_updates.items():
        g = groups_by_key.get(key)
        if not g:
            raise ValueError(f"unknown quality group {key!r}")
        for member in g["members"]:
            updates[member] = vals
    return updates


async def arr_quality_definitions(app: str) -> dict[str, dict]:
    defs = await arr_get(app, "qualitydefinition")
    return {
        d["title"]: {
            "min": d.get("minSize"), "preferred": d.get("preferredSize"),
            "max": d.get("maxSize"),
        }
        for d in defs
    }


# ------------------------------------------------------------- janitorr YAML
def read_janitorr() -> dict:
    try:
        with open(JANITORR_YML) as f:
            doc = yaml.load(f)
        app = doc["application"]
        md = app["media-deletion"]

        def tiers(node):
            return {int(k): int(str(v).rstrip("d")) for k, v in node.items()}

        return {
            "enabled": bool(md["enabled"]),
            "dry_run": bool(app["dry-run"]),
            "movie_expiration": tiers(md["movie-expiration"]),
            "season_expiration": tiers(md["season-expiration"]),
            "leaving_soon_days": int(str(app.get("leaving-soon", "7d")).rstrip("d")),
            "exclusion_tags": list(app.get("exclusion-tags", [])),
        }
    except (KeyError, TypeError, ValueError, YAMLError) as e:
        # Confirmed live (2026-08-06) with several deliberately-malformed temp
        # copies of this file (never the real one): a missing top-level key
        # (KeyError), an empty file (TypeError -- yaml.load returns None),
        # and broken YAML syntax (ruamel's own YAMLError) all raise
        # uncaught, and this function is called from BOTH /api/janitorr AND
        # /api/overview -- the latter being the very first thing the SPA
        # loads, so a corrupted Janitorr config wouldn't just break Cleanup
        # Rules, it would take down the whole dashboard's initial page load,
        # including the ability to even SEE what's wrong. Deliberately NOT a
        # blanket except-Exception here: KeyError/TypeError are common
        # enough elsewhere that catching them unscoped would risk masking a
        # real, unrelated bug as "config file corrupted" -- scoped to this
        # one function, where a KeyError specifically DOES mean exactly
        # that.
        raise RuntimeError(f"Janitorr's config file ({JANITORR_YML}) is missing an expected section or has invalid YAML: {e}") from e


def janitorr_preset_match(tiers: dict[int, int]) -> str | None:
    for name, preset in JANITORR_PRESETS.items():
        if tiers == preset:
            return name
    return None


def write_janitorr(movie_exp: dict[int, int], season_exp: dict[int, int]) -> None:
    try:
        with open(JANITORR_YML) as f:
            doc = yaml.load(f)
        md = doc["application"]["media-deletion"]
    except (KeyError, TypeError, ValueError, YAMLError) as e:
        # Same gap, write side, as read_janitorr() -- round 9's systematic
        # sweep of every YAML read site found this one too. Same
        # no-data-integrity-risk reasoning: fails before the atomic write
        # below, so a malformed file means the save doesn't happen, not that
        # it happens wrong.
        raise RuntimeError(f"Janitorr's config file ({JANITORR_YML}) is missing an expected section or has invalid YAML: {e}") from e
    for key, tiers in (("movie-expiration", movie_exp), ("season-expiration", season_exp)):
        node = md[key]
        for k in list(node.keys()):
            del node[k]
        for pct in sorted(tiers):
            node[int(pct)] = f"{int(tiers[pct])}d"
    _atomic_write(JANITORR_YML, lambda f: yaml.dump(doc, f))


# --------------------------------------------------------------- tv-schedularr
def tvsched_settings() -> dict:
    watched, unwatched, enabled = 7, 45, True
    try:
        with open(TVSCHED_ENV) as f:
            for line in f:
                line = line.strip()
                try:
                    if line.startswith("RECORDINGS_WATCHED_MAX_AGE_DAYS="):
                        watched = int(line.split("=", 1)[1])
                    elif line.startswith("RECORDINGS_UNWATCHED_MAX_AGE_DAYS="):
                        unwatched = int(line.split("=", 1)[1])
                    elif line.startswith("RECORDINGS_CLEANUP_ENABLED="):
                        enabled = line.split("=", 1)[1].strip().lower() in ("1", "true", "yes", "on")
                except ValueError:
                    # Confirmed live (2026-08-06): a non-numeric value on
                    # either DAYS line (a hand-edit typo in TV Schedularr's
                    # own .env file, which this app only reads, never
                    # writes) raised uncaught, and this function is called
                    # from /api/overview -- the SPA's initial page load --
                    # so a single bad line there would have taken down the
                    # whole dashboard over a setting only Recordings/Cleanup
                    # Rules actually needs. Skip just this line and keep the
                    # pre-set default for it; every other line still parses
                    # normally.
                    log.warning("tvsched_settings: skipping unparseable line in %s: %r", TVSCHED_ENV, line)
    except FileNotFoundError:
        pass
    return {"watched_days": watched, "unwatched_days": unwatched, "enabled": enabled}


def tvsched_protected_titles() -> tuple[set[str], dict[str, str], bool]:
    """Titles recorded by keep_forever rules (exempt from age expiry), a
    normalized-title -> rule-name map for display, and whether the DB was actually
    read successfully. TV Schedularr writes to this same file independently, so a
    transient lock is expected occasionally -- retried once before giving up. The
    third element matters: an empty `protected` set here is indistinguishable from
    "genuinely nothing is protected" unless the caller also checks it. Safe for
    read-only display (worst case: a protected item briefly shows as unprotected),
    but any caller that DELETES based on this must treat False as "abort, don't
    guess" -- see enforce_recordings_cap.
    """
    protected: set[str] = set()
    rule_of: dict[str, str] = {}
    last_err = None
    for attempt in range(2):
        try:
            con = sqlite3.connect(f"file:{SCHEDULARR_DB}?mode=ro", uri=True)
            rows = con.execute(
                "SELECT r.name, r.keep_forever, t.program_name FROM rule r "
                "LEFT JOIN timerlog t ON t.rule_id = r.id"
            ).fetchall()
            con.close()
            for rule_name, keep_forever, program in rows:
                key = norm(program)
                if not key:
                    continue
                rule_of.setdefault(key, rule_name)
                if keep_forever:
                    protected.add(key)
            return protected, rule_of, True
        except sqlite3.Error as e:
            last_err = e
            if attempt == 0:
                time.sleep(0.2)
    log.error("tvsched_protected_titles: could not read %s after retry — %s", SCHEDULARR_DB, last_err)
    return protected, rule_of, False


# -------------------------------------------------------------- app settings
def read_settings() -> dict:
    try:
        with open(SETTINGS_FILE) as f:
            return {**DEFAULT_SETTINGS, **json.load(f)}
    except (FileNotFoundError, json.JSONDecodeError):
        return dict(DEFAULT_SETTINGS)


def write_settings(updates: dict) -> dict:
    current = read_settings()
    current.update(updates)
    os.makedirs(DATA_DIR, exist_ok=True)
    _atomic_write(SETTINGS_FILE, lambda f: json.dump(current, f, indent=2))
    return current


def log_deletion(kind: str, name: str, size_bytes: int, reason: str, detail: str = "") -> None:
    """Append-only audit trail for everything this app deletes directly
    (recordings, duplicate resolution). Janitorr's own deletions are read
    separately from its own log file — this only covers actions taken here."""
    entry = {
        "ts": datetime.now(timezone.utc).isoformat(),
        "kind": kind, "name": name, "size_bytes": size_bytes,
        "reason": reason, "detail": detail,
    }
    try:
        os.makedirs(DATA_DIR, exist_ok=True)
        with open(DELETION_LOG_FILE, "a") as f:
            f.write(json.dumps(entry) + "\n")
    except OSError as e:
        # Round 9's systematic sweep: called from dozens of places, always
        # AFTER the real delete/resolve/add action has already succeeded --
        # this is a best-effort audit trail for it, not the action itself.
        # Same "don't fail the whole request over a secondary logging write"
        # pattern already used for DOWNLOAD_PREFERRED_AUDIT_LOG below, just
        # not applied here yet. Without this, a disk-full/permission blip on
        # ONLY the log write would make the response look like the actual
        # delete/resolve failed (500, now the generic catch-all) when it
        # actually succeeded -- worse than just losing one audit-log line.
        log.warning("log_deletion: could not write audit entry (%s): %s", entry, e)


def _tail_lines(path: str, chunk: int = 65536) -> list[str]:
    try:
        with open(path, "rb") as f:
            f.seek(0, os.SEEK_END)
            size = f.tell()
            f.seek(max(0, size - chunk))
            data = f.read()
        return data.decode("utf-8", "replace").splitlines()
    except FileNotFoundError:
        return []


def read_deletion_log(limit: int = 200) -> list[dict]:
    lines = _tail_lines(DELETION_LOG_FILE, chunk=262144)
    out = []
    for line in lines:
        line = line.strip()
        if not line:
            continue
        try:
            out.append(json.loads(line))
        except json.JSONDecodeError:
            continue
    return list(reversed(out))[:limit]


def read_janitorr_log(limit: int = 60) -> list[str]:
    """Raw tail of Janitorr's own log, filtered to lines that look like an
    actual deletion rather than the routine heartbeat noise it logs hourly."""
    path = os.path.join(JANITORR_LOGS_DIR, "janitorr.log")
    lines = [l for l in _tail_lines(path, chunk=262144) if l.strip()]
    interesting = [
        l for l in lines
        if re.search(r"\b(deleting|deleted|removed)\b", l, re.I)
        and "not deleting" not in l.lower()
    ]
    return list(reversed(interesting))[:limit]


# --------------------------------------------------------------- strm priority
# Everything below was originally two standalone scripts
# (dedupe-strm-downloads.py / -movies.py) triggered by the Proxmox HOST's own
# cron, every 30 minutes, entirely outside this app or even this container.
# Ported natively so the dashboard fully owns this behavior — same decision
# logic (known-bad registry, reachability check with the required curl
# User-Agent, download-preferred show inversion, season-folder consolidation,
# Jellyfin refresh-after-touch), now run from this app's own background loop
# (see main.py's _dedupe_strm_loop) instead of an external process the app
# can only observe indirectly. The host crontab entries for the old scripts
# have been removed; the scripts themselves are archived, not deleted.
KNOWN_BAD_TV_FILE = os.path.join(STRM_LOGS_DIR, "known-bad-strm.json")
KNOWN_BAD_MOVIES_FILE = os.path.join(STRM_LOGS_DIR, "known-bad-strm-movies.json")


def _known_bad_file(kind: str) -> str:
    return KNOWN_BAD_TV_FILE if kind == "tv" else KNOWN_BAD_MOVIES_FILE


def load_known_bad(kind: str) -> dict:
    try:
        with open(_known_bad_file(kind)) as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        return {}


def save_known_bad(kind: str, data: dict) -> None:
    _atomic_write(_known_bad_file(kind), lambda f: json.dump(data, f, indent=2))


def clear_known_bad(kind: str, key: str) -> bool:
    data = load_known_bad(kind)
    if key not in data:
        return False
    del data[key]
    save_known_bad(kind, data)
    return True


def _load_dedupe_schedule() -> dict:
    try:
        with open(DEDUPE_SCHEDULE_FILE) as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        return {}


def load_download_preferred_shows() -> list[str]:
    try:
        with open(DOWNLOAD_PREFERRED_FILE) as f:
            return sorted(json.load(f))
    except (FileNotFoundError, json.JSONDecodeError):
        return []


async def xtream_account_status() -> dict | None:
    """The IPTV subscription's own status/expiry, straight from the provider
    -- separate from any individual stream's health, but the single biggest
    thing that WOULD explain every strm going bad at once, so worth
    surfacing next to the known-bad list rather than only ever checking
    content one title at a time."""
    creds = _xtream_provider_creds()
    if not creds:
        return None
    cached = cache_get("xtream_account", 3600)
    if cached is not None:
        return cached
    # Negative cache: only SUCCESS was cached before, so with the provider
    # down/unreachable every single Overview load re-attempted this call and
    # ate the full connect/read timeout before giving up -- a down provider
    # made the whole dashboard feel broken. Remember the failure briefly
    # instead; one slow probe per 5 minutes is the ceiling, not one per load.
    if cache_get("xtream_account_unavailable", 300):
        return None
    try:
        async with httpx.AsyncClient(timeout=_http_timeout(15), headers={"User-Agent": creds["user_agent"]}) as c:
            r = await c.get(f"{creds['server_url']}/player_api.php",
                             params={"username": creds["username"], "password": creds["password"]})
            r.raise_for_status()
            info = r.json().get("user_info", {})
    except Exception:
        cache_put("xtream_account_unavailable", True)
        return None
    exp = info.get("exp_date")
    result = {
        "status": info.get("status"),
        "expires": datetime.fromtimestamp(int(exp), tz=timezone.utc).isoformat() if exp else None,
    }
    return cache_put("xtream_account", result)


def _tentacle_source_to_local_path(container_path: str) -> str | None:
    """Tentacle tracks duplicates using ITS OWN container's path conventions,
    which are different strings than this app's mounts even when they
    physically point at the exact same files on the host -- translate so a
    plain os.path.exists() actually means something. Confirmed live
    (2026-08-05) against a real entry: Tentacle's '/media/vod/movies/...'
    is the exact same directory as this app's VOD_MOVIES_RW_DIR mount."""
    mapping = [
        ("/data/media/tv-shows/", TV_RW_DIR),
        ("/data/media/movies/", MOVIES_RW_DIR),
        ("/media/vod/shows/", TV_RW_DIR),
        ("/media/vod/movies/", VOD_MOVIES_RW_DIR),
    ]
    for prefix, local_dir in mapping:
        if container_path.startswith(prefix):
            return os.path.join(local_dir, container_path[len(prefix):])
    return None


async def _tentacle_mark_resolved_external(dup_id: int) -> bool:
    """Tell Tentacle a duplicate row is done, without it re-running its own
    keep_radarr/keep_vod file-deletion logic (which is Tentacle's own /resolve
    endpoint's job when a user resolves through Tentacle's UI -- calling that
    here would be wrong, since this app already did the actual file/Radarr
    work through its own, separate mechanism, and a second delete attempt
    would either double up or 502 on an already-gone file). Uses the same
    shared-secret mechanism as the PPV endpoints (this app has no clean way
    to hold a real Jellyfin admin session, same reasoning TENTACLE_SECRET's
    sibling env vars already document). Best-effort: a failure here just
    means this row stays "stale" until the next successful attempt -- never
    raises, since a status-check function must not break because a write-back
    to another service failed."""
    if not TENTACLE_SECRET:
        return False
    try:
        async with httpx.AsyncClient(timeout=5.0) as client:
            r = await client.post(
                f"{TENTACLE_URL}/api/duplicates/{dup_id}/mark-resolved-external",
                json={"note": "resolved_externally"},
                headers={"X-Tentacle-Secret": TENTACLE_SECRET},
            )
            return r.status_code == 200
    except Exception as e:
        logging.getLogger(__name__).warning(f"Tentacle mark-resolved-external failed for dup {dup_id}: {e}")
        return False


async def tentacle_duplicates_status() -> dict:
    """Cross-check against Tentacle's OWN native duplicate tracking (its
    `duplicates` table -- entirely separate from this app's filesystem scan
    and from the retired standalone scripts' JSON files). The table itself is
    still only ever read directly (same read-only technique already used for
    Tentacle's IPTV provider credentials) -- but a row found here to be
    "stale" (this app's own sweep already resolved it on disk, through a
    completely different mechanism Tentacle has no visibility into) now gets
    reported back through Tentacle's own API, closing the loop instead of
    just flagging the drift every time. Confirmed live 2026-08-11: Tentacle's
    own duplicate count had drifted to 31 (16 genuinely pending + 15 already
    resolved here) purely from this one-way gap -- nothing was double-counted
    or wrong on either side, they just never told each other."""
    try:
        con = sqlite3.connect(f"file:{TENTACLE_DB}?mode=ro", uri=True, timeout=5)
        cur = con.cursor()
        cur.execute("SELECT id, tmdb_id, media_type, sources, resolution, detected_at FROM duplicates")
        rows = cur.fetchall()
        con.close()
    except Exception as e:
        return {"available": False, "error": str(e)}

    pending, stale, resolved = [], [], 0
    for dup_id, tmdb_id, media_type, sources_json, resolution, detected_at in rows:
        if resolution and resolution != "pending":
            resolved += 1
            continue
        try:
            sources = json.loads(sources_json)
        except (json.JSONDecodeError, TypeError):
            continue
        paths = [_tentacle_source_to_local_path(s.get("path", "")) for s in sources]
        paths = [p for p in paths if p]
        still_real = len(paths) >= 2 and all(os.path.exists(p) for p in paths)
        title = next((s.get("path", "").rsplit("/", 2)[-2] for s in sources if s.get("path")), f"tmdb:{tmdb_id}")
        entry = {"id": dup_id, "tmdb_id": tmdb_id, "media_type": media_type, "title": title, "detected_at": detected_at}
        if still_real:
            pending.append(entry)
        else:
            if await _tentacle_mark_resolved_external(dup_id):
                resolved += 1
            else:
                stale.append(entry)

    return {
        "available": True,
        "resolved": resolved,
        "pending": pending,
        "stale": stale,
    }


def _tentacle_movie_dup_pairs() -> list[dict]:
    """Movie duplicate pairs known to Tentacle via TMDB-ID matching, which
    catches real duplicates this app's own folder-name matching structurally
    cannot: Tentacle matches by TMDB ID, so it correctly pairs e.g. Radarr's
    "Star Wars - Episode IV - A New Hope (1977)" with the VOD catalog's
    "Star Wars (1977)" -- same movie, different title string, invisible to
    plain normalized-string matching (confirmed live 2026-08-05: dashboard's
    own scan found 0 movie duplicates while Tentacle correctly found 35).
    Only returns pairs where both sides still exist on disk."""
    try:
        con = sqlite3.connect(f"file:{TENTACLE_DB}?mode=ro", uri=True, timeout=5)
        cur = con.cursor()
        cur.execute("SELECT sources FROM duplicates WHERE media_type='movie' AND (resolution IS NULL OR resolution='pending')")
        rows = cur.fetchall()
        con.close()
    except Exception:
        return []

    pairs = []
    for (sources_json,) in rows:
        try:
            sources = json.loads(sources_json)
        except (json.JSONDecodeError, TypeError):
            continue
        download_path = vod_path = None
        for s in sources:
            local = _tentacle_source_to_local_path(s.get("path", ""))
            if not local:
                continue
            if s.get("source") == "radarr":
                download_path = os.path.dirname(local)
            else:
                vod_path = local
        if not download_path or not vod_path:
            continue
        if not os.path.isfile(vod_path):
            continue
        try:
            has_video = any(os.path.splitext(f)[1].lower() in VIDEXT for f in os.listdir(download_path))
        except OSError:
            has_video = False
        if not has_video:
            continue
        pairs.append({"download_path": download_path, "strm_path": vod_path})
    return pairs


async def strm_priority_status() -> dict:
    schedule = _load_dedupe_schedule()
    tv_bad, movies_bad = load_known_bad("tv"), load_known_bad("movies")
    return {
        "tv": {
            "last_run": schedule.get("tv_last_run"),
            "last_stats": schedule.get("tv_last_stats"),
            "last_recheck": schedule.get("tv_last_recheck"),
            "known_bad": len(tv_bad),
            "known_bad_entries": tv_bad,
            "interval_minutes": schedule.get("tv_interval_minutes", 30),
        },
        "movies": {
            "last_run": schedule.get("movies_last_run"),
            "last_stats": schedule.get("movies_last_stats"),
            "last_recheck": schedule.get("movies_last_recheck"),
            "known_bad": len(movies_bad),
            "known_bad_entries": movies_bad,
            "interval_minutes": schedule.get("movies_interval_minutes", 30),
        },
        "download_preferred_shows": load_download_preferred_shows(),
        "recheck_days": KNOWN_BAD_RECHECK_DAYS,
        "tentacle": await tentacle_duplicates_status(),
    }


def set_dedupe_interval(kind: str, minutes: int) -> None:
    if kind not in ("tv", "movies"):
        raise ValueError(f"unknown kind {kind!r}")
    if not (5 <= minutes <= 1440):
        raise ValueError("interval must be between 5 and 1440 minutes")
    schedule = _load_dedupe_schedule()
    schedule[f"{kind}_interval_minutes"] = minutes
    _atomic_write(DEDUPE_SCHEDULE_FILE, lambda f: json.dump(schedule, f, indent=2))


DOWNLOAD_PREFERRED_AUDIT_LOG = os.path.join(STRM_LOGS_DIR, "download-preferred-audit.log")


def set_download_preferred_show(show: str, preferred: bool) -> None:
    shows = set(load_download_preferred_shows())
    if preferred:
        shows.add(show)
    else:
        shows.discard(show)
    sorted_shows = sorted(shows)
    log.info("download-preferred list changed: %s -> %s (now: %s)", show, preferred, sorted_shows)
    # Persistent, append-only, on the same host-mounted directory as the list
    # itself -- survives this app's own container recreates (unlike `docker
    # logs`, which is why the last two unexplained empty-list incidents left
    # no trace to investigate). If this happens again, this file is where to
    # look first, including for a change stamped from outside this app.
    try:
        with open(DOWNLOAD_PREFERRED_AUDIT_LOG, "a") as f:
            f.write(f"{datetime.now(timezone.utc).isoformat()} {show!r} preferred={preferred} -> {sorted_shows}\n")
    except OSError:
        pass
    _atomic_write(DOWNLOAD_PREFERRED_FILE, lambda f: json.dump(sorted_shows, f, indent=2))


def _resolve_real_stream_url(strm_url: str) -> str:
    """Tentacle's .strm files don't point at the IPTV provider directly -- they
    point at a local rewrite proxy (strm-proxy-rewrite.py, 192.168.2.52:8889)
    with the real provider URL tucked inside a `d=` query parameter. Testing
    the outer proxy URL means testing an extra hop that has nothing to do
    with whether the provider actually still has the content -- confirmed
    live (2026-08-05): the proxy URL for "Eye in the Sky (2015)" failed a
    reachability check while the provider's own get_vod_info API said the
    exact same title was still in its catalog, Active account, valid data.
    Unwrap to the real URL so the check tests the thing that actually
    matters. Falls back to the original URL for any .strm that doesn't match
    this proxy pattern."""
    parsed = urllib.parse.urlparse(strm_url)
    qs = urllib.parse.parse_qs(parsed.query)
    real = qs.get("d", [None])[0]
    return real or strm_url


def _xtream_provider_creds() -> dict | None:
    """Reads Tentacle's own provider config (read-only) so the dedupe sweep
    can ask the actual IPTV provider whether it still has a piece of content,
    instead of only ever being able to test proxied URLs. Best-effort: if
    Tentacle's DB isn't reachable or has no active Xtream provider, callers
    fall back to a plain reachability check on the resolved stream URL."""
    try:
        con = sqlite3.connect(f"file:{TENTACLE_DB}?mode=ro", uri=True, timeout=5)
        cur = con.cursor()
        cur.execute(
            "SELECT server_url, username, password, user_agent FROM providers "
            "WHERE active=1 AND provider_type='xtream' ORDER BY priority LIMIT 1"
        )
        row = cur.fetchone()
        con.close()
        if not row:
            return None
        return {"server_url": row[0], "username": row[1], "password": row[2], "user_agent": row[3] or "curl/7.81.0"}
    except Exception:
        return None


_xtream_id_re = re.compile(r"/(movie|series)/[^/]+/[^/]+/(\d+)\.")


async def _xtream_catalog_check(real_url: str, creds: dict) -> bool | None:
    """Ask the provider itself whether it still has this exact movie, via
    Xtream's get_vod_info API -- authoritative (catalog membership) rather
    than a raw connectivity guess. Movies only: the numeric id embedded in a
    movie's direct-play URL is the same vod_id get_vod_info expects, but for
    series content the embedded id is the individual EPISODE's stream id,
    not the series_id get_series_info actually wants, and there's no cheap
    way to recover the real series_id from the URL alone (confirmed live,
    2026-08-05 -- calling get_series_info with an episode id back as
    series_id returns a nonsensical/empty response, not the episode's own
    entry). TV falls back to the direct connectivity check instead, which
    already proved reliable in practice for this exact case. Returns None
    (not "no") on anything inconclusive -- malformed URL, network error,
    non-movie content -- so callers never treat "couldn't check" the same as
    "provider confirmed this is gone"."""
    m = _xtream_id_re.search(real_url)
    if not m or m.group(1) != "movie":
        return None
    vod_id = m.group(2)
    try:
        async with httpx.AsyncClient(timeout=_http_timeout(15), headers={"User-Agent": creds["user_agent"]}) as c:
            r = await c.get(
                f"{creds['server_url']}/player_api.php",
                params={"username": creds["username"], "password": creds["password"],
                        "action": "get_vod_info", "vod_id": vod_id},
            )
            r.raise_for_status()
            data = r.json()
    except Exception:
        return None
    return bool(isinstance(data, dict) and data.get("info"))


async def _url_reachable(real_url: str) -> bool:
    """Cheap reachability check -- cannot detect corruption partway through
    the file, only whether the content is currently servable at all. Prefers
    asking the provider's own catalog API when Tentacle's stored provider
    credentials resolve cleanly, since that's authoritative about whether the
    content still exists rather than a guess from a single connection
    attempt. Must send a browser/curl-like User-Agent for the raw
    connectivity fallback: the CDN in front of this provider (Cloudflare)
    403s Python's default UA specifically while allowing curl's."""
    creds = _xtream_provider_creds()
    if creds:
        catalog_result = await _xtream_catalog_check(real_url, creds)
        if catalog_result is not None:
            return catalog_result
    try:
        async with httpx.AsyncClient(timeout=_http_timeout(10), follow_redirects=True) as c:
            # Streamed, not .get(): a Range header is a request, not a guarantee
            # -- a provider that ignores it and returns a full 200 with a
            # multi-GB movie body would otherwise get buffered entirely into
            # memory by .get()/.content before this function ever looks at it.
            # This dedupe sweeps can call many times per run, so one
            # non-compliant panel could OOM the container. Read at most one
            # chunk and close; that's all "is this servable at all" needs.
            async with c.stream("GET", real_url, headers={"Range": "bytes=0-65535", "User-Agent": "curl/7.81.0"}) as r:
                if r.status_code not in (200, 206):
                    return False
                async for chunk in r.aiter_bytes(65536):
                    return len(chunk) > 0
                return False
    except Exception:
        return False


async def _strm_reachable(strm_path: str) -> bool:
    try:
        with open(strm_path) as f:
            url = f.read().strip()
    except (OSError, UnicodeDecodeError):
        # UnicodeDecodeError: a .strm file is supposed to be one line of
        # ASCII-safe URL text -- confirmed live (2026-08-06) that raw
        # non-UTF8 bytes raise this uncaught, and it isn't an OSError, so it
        # slipped past every one of the 5 places in this codebase that read
        # .strm content this way (see iptv_backup._classify_strm for the
        # matching fix). Genuinely corrupted content reads the same as
        # unreachable here -- there's nothing else this function can do.
        return False
    return await _url_reachable(_resolve_real_stream_url(url))


KNOWN_BAD_RECHECK_DAYS = 7


async def recheck_known_bad(kind: str) -> dict:
    """Auto-expiry for the known-bad registry: entries older than
    KNOWN_BAD_RECHECK_DAYS since their last check get re-tested against the
    provider, and cleared automatically if the content now checks out. Entries
    with no stored stream_url (created before this field existed) can't be
    re-tested this way and are left alone -- they still show up in the
    dashboard for a manual Clear.  Prevents a known-bad mark from silently
    becoming permanent bookkeeping that never gets reconsidered, which is
    exactly what happened here: the original check tested a proxy URL prone
    to false negatives, and nothing ever re-asked the actual provider."""
    known_bad = load_known_bad(kind)
    now = datetime.now(timezone.utc)
    cleared, rechecked = [], 0
    changed = False
    for key, entry in list(known_bad.items()):
        url = entry.get("stream_url")
        if not url:
            continue
        checked_at = entry.get("checked_at") or entry.get("marked_at")
        if checked_at:
            try:
                age_days = (now - datetime.fromisoformat(checked_at)).total_seconds() / 86400
                if age_days < KNOWN_BAD_RECHECK_DAYS:
                    continue
            except (ValueError, TypeError):
                # TypeError: a NAIVE stored timestamp (e.g. hand-edited or from
                # an older tool) makes the aware-minus-naive subtraction raise --
                # and since this runs before every sweep, one bad entry would
                # otherwise kill every future sweep of this kind, permanently,
                # with only a generic loop-level log line to show for it.
                pass
        rechecked += 1
        ok = await _url_reachable(url)
        changed = True
        if ok:
            del known_bad[key]
            cleared.append(key)
        else:
            entry["checked_at"] = now.isoformat()
    if changed:
        save_known_bad(kind, known_bad)
    return {"rechecked": rechecked, "cleared": cleared}


async def _jellyfin_items_by_path(item_type: str) -> dict[str, str]:
    """Path -> Jellyfin ItemId for every item of this type. Path-keyed (not
    tmdb/tvdb-id-keyed like jellyfin_index()) because this needs to find
    items that may not be in Radarr/Sonarr at all yet -- e.g. Tentacle-only
    shows -- where there's no id to look up by, only the folder path."""
    data = await jf_get(
        f"/Users/{os.getenv('JELLYFIN_USER_ID', '')}/Items",
        IncludeItemTypes=item_type, Recursive="true", Fields="Path", Limit=100000,
    )
    return {it["Path"]: it["Id"] for it in data.get("Items", []) if it.get("Path")}


async def _jellyfin_refresh_item(item_id: str) -> None:
    async with httpx.AsyncClient(
        base_url=JELLYFIN_URL, headers={"X-Emby-Token": JELLYFIN_KEY}, timeout=_http_timeout(90)
    ) as c:
        r = await c.post(
            f"/Items/{item_id}/Refresh",
            params={"Recursive": "true", "MetadataRefreshMode": "FullRefresh",
                    "ImageRefreshMode": "Default", "ReplaceAllMetadata": "true", "ReplaceAllImages": "false"},
        )
        r.raise_for_status()


TV_OWNER_UID = int(os.getenv("TV_OWNER_UID", "1000"))
TV_OWNER_GID = int(os.getenv("TV_OWNER_GID", "1000"))


def normalize_tv_season_ownership() -> dict:
    """Fixes a real race condition, found live 2026-08-06 on "Silo (2023)"
    Season 03: for a hybrid show (VOD .strm + Sonarr-downloaded episodes
    sharing one season folder), whichever of Tentacle's nightly VOD sync
    (runs as root) or Sonarr's own download+import (runs as TV_OWNER_UID)
    creates that season's folder FIRST wins its ownership. A new season of a
    currently-airing show can hit VOD (and get its folder created by
    Tentacle) before Sonarr has grabbed anything for it -- when that
    happens, the folder ends up root-owned and Sonarr can no longer write or
    delete its own files there, which showed up only as a generic 500 on
    every scheduled dedupe sweep, for days, before the real cause was found.

    Deliberately narrow: only touches a season directory that is BOTH
    root-owned AND already contains a real downloaded video file -- that
    combination is the actual conflict signature. A root-owned season
    folder with only .strm files is completely normal (confirmed live:
    Tentacle owns .strm files even in otherwise-correctly-owned season
    folders) and is left alone, including not touching .strm ownership in a
    folder this DOES fix -- only the directory itself and real video files,
    matching exactly what Sonarr actually needs."""
    fixed = []
    try:
        shows = os.listdir(TV_RW_DIR)
    except FileNotFoundError:
        return {"fixed": fixed}

    for show in shows:
        show_path = os.path.join(TV_RW_DIR, show)
        if not os.path.isdir(show_path):
            continue
        try:
            seasons = os.listdir(show_path)
        except OSError:
            continue
        for season in seasons:
            season_path = os.path.join(show_path, season)
            try:
                st = os.stat(season_path)
            except OSError:
                continue
            if not os.path.isdir(season_path) or st.st_uid == TV_OWNER_UID:
                continue

            def _is_real_video(fname: str) -> bool:
                # Extension alone is NOT "a real downloaded video file" (the
                # contract above): a broken symlink or 0-byte placeholder
                # named *.mkv would otherwise flip a root-owned strm-only
                # season into "conflict" and get it chowned (caught by test,
                # 2026-08-06, before it happened on real data). isfile()
                # follows symlinks, so a dangling link is excluded too.
                if os.path.splitext(fname)[1].lower() not in VIDEXT:
                    return False
                fp = os.path.join(season_path, fname)
                try:
                    return os.path.isfile(fp) and os.path.getsize(fp) > 0
                except OSError:
                    return False

            try:
                video_files = [f for f in os.listdir(season_path) if _is_real_video(f)]
            except OSError:
                continue
            if not video_files:
                continue
            try:
                os.chown(season_path, TV_OWNER_UID, TV_OWNER_GID)
                for f in video_files:
                    fp = os.path.join(season_path, f)
                    try:
                        if os.stat(fp).st_uid != TV_OWNER_UID:
                            os.chown(fp, TV_OWNER_UID, TV_OWNER_GID)
                    except OSError as e:
                        log.warning("normalize_tv_season_ownership: could not chown %s: %s", fp, e)
                fixed.append(f"{show}/{season}")
                log.info("normalize_tv_season_ownership: fixed %s/%s (was root-owned with real video files)",
                          show, season)
            except OSError as e:
                log.warning("normalize_tv_season_ownership: could not chown %s: %s", season_path, e)
    return {"fixed": fixed}


def _consolidate_tv_season_dirs(show: str) -> dict:
    """Merges split season folders (e.g. "Season 3" + "Season 03") into the
    single zero-padded folder Tentacle uses, so Jellyfin stops showing
    duplicate season entries. Runs after per-episode resolution for any show
    touched this sweep, once the duplicate video files are already gone."""
    show_path = os.path.join(TV_RW_DIR, show)
    seasons: dict[int, list[str]] = {}
    try:
        for d in os.listdir(show_path):
            dp = os.path.join(show_path, d)
            if os.path.isdir(dp):
                sn = _season_num(d)
                if sn is not None:
                    seasons.setdefault(sn, []).append(d)
    except FileNotFoundError:
        return {"merged": 0, "removed": 0}

    merged, removed = 0, 0
    for sn, dirs in seasons.items():
        if len(dirs) <= 1:
            continue
        padded = f"Season {sn:02d}"
        dirs_full = [os.path.join(show_path, d) for d in dirs]
        target = os.path.join(show_path, padded)
        others = [d for d in dirs_full if os.path.basename(d) != padded]
        if not os.path.isdir(target):
            target = dirs_full[0]
            others = dirs_full[1:]
        for other in others:
            if not os.path.isdir(other):
                continue
            try:
                remaining = os.listdir(other)
            except OSError:
                continue
            for f in remaining:
                src, dst = os.path.join(other, f), os.path.join(target, f)
                if os.path.exists(dst):
                    log.warning("dedupe-strm: '%s' already exists, leaving '%s' in place", dst, src)
                    continue
                try:
                    os.rename(src, dst)
                except OSError as e:
                    log.warning("dedupe-strm: error moving '%s' -> '%s': %s", src, dst, e)
            merged += 1
            try:
                if not os.listdir(other):
                    os.rmdir(other)
                    removed += 1
            except OSError:
                pass
    return {"merged": merged, "removed": removed}


def _bad_key_tv(show: str, season: int, episode: int) -> str:
    return f"{show}|{season}|{episode}"


# LinkoManija is a private tracker Rob keeps torrents seeding on indefinitely
# for ratio -- confirmed live (2026-08-05) that the automatic dedupe sweep
# deleting a download sourced from here breaks the seed (the file goes
# missing while qBittorrent's torrent entry survives), and any later
# "grab anyway" of the same release then collides with that orphaned entry
# since private trackers refuse to merge a duplicate add. Matched by name
# (present on every grab-history record in both apps) rather than the numeric
# Radarr/Sonarr indexer id, which isn't always present (confirmed absent on
# some Sonarr history records) and differs between the two apps anyway.
PROTECTED_INDEXER_NAME = "LinkoManija"


async def _protected_by_indexer(app: str, *, movie_id: int | None = None, episode_id: int | None = None) -> bool:
    """True if the most recent grab for this movie/episode came from
    PROTECTED_INDEXER_NAME. Used only by the automatic sweep -- the manual
    Duplicates page still shows these for Rob to act on himself if he
    chooses to."""
    try:
        if app == "radarr" and movie_id:
            records = await arr_get(app, "history/movie", movieId=movie_id, eventType=1)
        elif app == "sonarr" and episode_id:
            resp = await arr_get(app, "history", episodeId=episode_id, eventType=1, pageSize=1)
            records = resp.get("records", []) if isinstance(resp, dict) else []
        else:
            return False
    except Exception:
        return False
    if not records:
        return False
    indexer = (records[0].get("data") or {}).get("indexer", "") or ""
    return PROTECTED_INDEXER_NAME in indexer


async def dedupe_strm_sweep_tv() -> dict:
    """The automatic half of TV Duplicates: for every episode with both a
    .strm and a download, keep the stream and delete the download via Sonarr
    (recycle bin, 7-day recovery) -- unless the show is on the
    download-preferred list (inverse: quarantine the strm, keep the
    download) or the episode is in the known-bad registry (stream confirmed
    or suspected broken -- keep the download, never touch it). Reuses
    tv_duplicates() for pair-detection so there's exactly one definition of
    "these two files are a duplicate" shared with the manual Duplicates page."""
    pairs = await tv_duplicates()
    known_bad = load_known_bad("tv")
    download_preferred = set(load_download_preferred_shows())
    stats = {"deleted": 0, "strm_quarantined": 0, "skipped_known_bad": 0,
              "skipped_unreachable": 0, "skipped_protected_indexer": 0,
              "dirs_merged": 0, "dirs_removed": 0, "errors": 0}
    touched_shows = set()

    for p in pairs:
        show = p["show"]
        label = f"{show} · S{p['season']:02d}E{p['episode']:02d}"

        if p.get("episode_id") and await _protected_by_indexer("sonarr", episode_id=p["episode_id"]):
            stats["skipped_protected_indexer"] += 1
            continue

        if show in download_preferred:
            try:
                detail = await resolve_tv_duplicate("keep_download", p["strm_path"], None, p["download_path"])
                log_deletion(kind="tv-duplicate", name=label, size_bytes=0,
                             reason="auto-download-preferred", detail=detail)
                stats["strm_quarantined"] += 1
                touched_shows.add(show)
            except Exception as e:
                log.warning("dedupe-strm tv: error quarantining strm for %s: %s", label, e)
                stats["errors"] += 1
            continue

        bk = _bad_key_tv(show, p["season"], p["episode"])
        if bk in known_bad:
            stats["skipped_known_bad"] += 1
            continue

        try:
            with open(p["strm_path"]) as f:
                real_url = _resolve_real_stream_url(f.read().strip())
        except (OSError, UnicodeDecodeError):
            # UnicodeDecodeError: same gap as _strm_reachable above -- raw
            # non-UTF8 bytes in a .strm file raise this uncaught, and it
            # isn't an OSError, so it slipped past this catch (confirmed
            # live 2026-08-06).
            real_url = None
        if real_url is None or not await _url_reachable(real_url):
            now_iso = datetime.now(timezone.utc).isoformat()
            known_bad[bk] = {"reason": "failed reachability check", "source": "auto",
                              "stream_url": real_url, "marked_at": now_iso, "checked_at": now_iso}
            save_known_bad("tv", known_bad)
            stats["skipped_unreachable"] += 1
            continue

        try:
            detail = await resolve_tv_duplicate("keep_strm", p["strm_path"], p["episodefile_id"], p["download_path"])
            log_deletion(kind="tv-duplicate", name=label, size_bytes=p["size_bytes"],
                         reason="auto", detail=detail)
            stats["deleted"] += 1
            touched_shows.add(show)
        except Exception as e:
            log.warning("dedupe-strm tv: error resolving %s: %s", label, e)
            stats["errors"] += 1

    for show in touched_shows:
        merge_stats = _consolidate_tv_season_dirs(show)
        stats["dirs_merged"] += merge_stats["merged"]
        stats["dirs_removed"] += merge_stats["removed"]

    if touched_shows:
        try:
            series_by_path = await _jellyfin_items_by_path("Series")
            for show in touched_shows:
                item_id = series_by_path.get(f"/media/tv-shows/{show}")
                if item_id:
                    try:
                        await _jellyfin_refresh_item(item_id)
                    except Exception as e:
                        log.warning("dedupe-strm tv: error refreshing '%s' in Jellyfin: %s", show, e)
        except Exception as e:
            log.warning("dedupe-strm tv: could not load Jellyfin series map, skipping refresh: %s", e)
        cache_clear("duplicates")
        cache_clear("shows")

    return stats


async def dedupe_strm_sweep_movies() -> dict:
    """Movie counterpart. No download-preferred concept for movies (never
    requested) -- strm always wins unless known-bad or unreachable, in which
    case the LOSING side (the vod-movies/<title> folder) is quarantined
    outright rather than just flagged, since a movie's known-bad state is
    whole-title granularity, not per-episode, so there's no finer-grained
    "leave both in place for now" middle ground the way there is for TV."""
    pairs = await movie_duplicates()
    known_bad = load_known_bad("movies")
    stats = {"strm_wins": 0, "download_wins": 0, "skipped_known_bad": 0,
              "skipped_unreachable": 0, "skipped_protected_indexer": 0, "errors": 0}
    touched_titles = set()

    for p in pairs:
        title = p["title"]

        if p.get("movie_id") and await _protected_by_indexer("radarr", movie_id=p["movie_id"]):
            stats["skipped_protected_indexer"] += 1
            continue

        if title in known_bad:
            stats["skipped_known_bad"] += 1
            continue

        try:
            with open(p["strm_path"]) as f:
                real_url = _resolve_real_stream_url(f.read().strip())
        except (OSError, UnicodeDecodeError):
            # UnicodeDecodeError: same gap as _strm_reachable -- raw non-UTF8
            # bytes in a .strm file raise this uncaught (confirmed live
            # 2026-08-06), and it isn't an OSError, so it slipped past this
            # catch too.
            real_url = None
        if real_url is None or not await _url_reachable(real_url):
            now_iso = datetime.now(timezone.utc).isoformat()
            known_bad[title] = {"reason": "failed reachability check", "source": "auto",
                                 "stream_url": real_url, "marked_at": now_iso, "checked_at": now_iso}
            save_known_bad("movies", known_bad)
            stats["skipped_unreachable"] += 1
            try:
                detail = await resolve_movie_duplicate("keep_download", p["strm_path"], None, p["download_path"])
                log_deletion(kind="movie-duplicate", name=title, size_bytes=0,
                             reason="auto-unreachable", detail=detail)
                stats["download_wins"] += 1
                touched_titles.add(title)
            except Exception as e:
                log.warning("dedupe-strm movies: error quarantining strm for '%s': %s", title, e)
                stats["errors"] += 1
            continue

        try:
            detail = await resolve_movie_duplicate("keep_strm", p["strm_path"], p["moviefile_id"], p["download_path"])
            log_deletion(kind="movie-duplicate", name=title, size_bytes=p["size_bytes"],
                         reason="auto", detail=detail)
            stats["strm_wins"] += 1
            touched_titles.add(title)
        except Exception as e:
            log.warning("dedupe-strm movies: error resolving '%s': %s", title, e)
            stats["errors"] += 1

    if touched_titles:
        try:
            movies_by_path = await _jellyfin_items_by_path("Movie")
            for title in touched_titles:
                for container_path in (f"/media/movies/{title}", f"/media/vod-movies/{title}"):
                    item_id = movies_by_path.get(container_path)
                    if item_id:
                        try:
                            await _jellyfin_refresh_item(item_id)
                        except Exception as e:
                            log.warning("dedupe-strm movies: error refreshing '%s' in Jellyfin: %s", container_path, e)
        except Exception as e:
            log.warning("dedupe-strm movies: could not load Jellyfin movie map, skipping refresh: %s", e)
        cache_clear("duplicates")
        cache_clear("movies")

    return stats


# One lock per kind: a manual "Run now" can land while the 5-minute background
# loop is mid-sweep (confirmed live 2026-08-06 -- two concurrent forced TV
# sweeps both ran full 9-second passes in parallel with no guard). Concurrent
# sweeps of the same kind race on real actions (both try to delete/quarantine
# the same pair -- the 404-tolerance masks it, but quarantine moves error) and,
# worse, interleave whole-file rewrites of the known-bad registry from each
# sweep's own in-memory copy, silently dropping whichever entries the other
# sweep added (a lost known-bad mark is what stands between a broken stream
# and its download being auto-deleted). The locked()-then-acquire pair below
# is atomic on the event loop (no await between them on the uncontended path),
# so two racing requests can't both slip past the check.
_dedupe_locks: dict[str, asyncio.Lock] = {"tv": asyncio.Lock(), "movies": asyncio.Lock()}


def dedupe_lock(kind: str) -> asyncio.Lock:
    """The same per-kind lock, for endpoints that mutate the known-bad
    registry outside a sweep (clear/recheck in main.py)."""
    return _dedupe_locks[kind]


async def run_dedupe_strm_sweep(kind: str, force: bool = False) -> dict:
    """Entry point for both the background loop and a manual "run now" -- if
    not force, respects the configured interval the same way the retired
    standalone scripts' throttle did, using the same shared schedule state."""
    lock = _dedupe_locks[kind]
    if lock.locked():
        return {"skipped": True, "reason": "a sweep for this kind is already running"}
    async with lock:
        return await _run_dedupe_strm_sweep_locked(kind, force)


async def _run_dedupe_strm_sweep_locked(kind: str, force: bool) -> dict:
    schedule = _load_dedupe_schedule()
    interval_min = schedule.get(f"{kind}_interval_minutes", 30)
    last_run = schedule.get(f"{kind}_last_run")
    if not force and last_run:
        elapsed_min = (datetime.now(timezone.utc) - datetime.fromisoformat(last_run)).total_seconds() / 60
        if elapsed_min < interval_min:
            return {"skipped": True, "reason": f"{elapsed_min:.0f}m since last run, interval is {interval_min}m"}

    recheck = await recheck_known_bad(kind)
    if recheck["cleared"]:
        log.info("dedupe-strm %s: auto-cleared known-bad, provider confirmed OK: %s", kind, recheck["cleared"])
        cache_clear("duplicates")

    stats = await (dedupe_strm_sweep_tv() if kind == "tv" else dedupe_strm_sweep_movies())
    schedule = _load_dedupe_schedule()  # recheck_known_bad doesn't touch this file, but re-read for freshness
    schedule[f"{kind}_last_run"] = datetime.now(timezone.utc).isoformat()
    schedule[f"{kind}_last_stats"] = stats
    schedule[f"{kind}_last_recheck"] = recheck
    _atomic_write(DEDUPE_SCHEDULE_FILE, lambda f: json.dump(schedule, f, indent=2))
    return {"skipped": False, "stats": stats, "recheck": recheck}


# -------------------------------------------------------------------- docker
async def docker_request(method: str, path: str, body=None):
    transport = httpx.AsyncHTTPTransport(uds=DOCKER_SOCK)
    async with httpx.AsyncClient(transport=transport, base_url="http://docker", timeout=600) as c:
        r = await c.request(method, path, json=body)
        r.raise_for_status()
        return r


async def docker_restart(container: str):
    await docker_request("POST", f"/containers/{container}/restart?t=15")


async def docker_exec(container: str, cmd: list[str]) -> str:
    r = await docker_request(
        "POST", f"/containers/{container}/exec",
        {"AttachStdout": True, "AttachStderr": True, "Tty": True, "Cmd": cmd},
    )
    exec_id = r.json()["Id"]
    out = await docker_request("POST", f"/exec/{exec_id}/start", {"Detach": False, "Tty": True})
    return out.text[-8000:]


# --------------------------------------------------------------- recordings
async def fetch_recordings() -> list[dict]:
    rules = tvsched_settings()
    # Read-only display path: proceed even if the protection DB read failed (logged
    # inside tvsched_protected_titles) -- worst case a protected item briefly shows
    # unprotected, which is fine for viewing. enforce_recordings_cap checks the same
    # read itself, separately, and refuses to delete anything on that failure.
    protected, rule_of, _ = tvsched_protected_titles()
    user_id = os.getenv("JELLYFIN_USER_ID", "")
    data = await jf_get("/LiveTv/Recordings", userId=user_id, fields="MediaSources,Path,DateCreated")
    items = []
    for r in data.get("Items", []):
        if r.get("Status") == "InProgress":
            continue
        ud = r.get("UserData") or {}
        recorded = parse_jf_date(r.get("DateCreated")) or parse_jf_date(r.get("StartDate"))
        played = bool(ud.get("Played"))
        if played:
            ref = parse_jf_date(ud.get("LastPlayedDate")) or recorded
            max_days = rules["watched_days"]
        else:
            ref = recorded
            max_days = rules["unwatched_days"]
        key = norm(r.get("Name"))
        keep_rule = key in protected
        favorite = bool(ud.get("IsFavorite"))
        a = age_days(ref)
        size = sum((ms.get("Size") or 0) for ms in (r.get("MediaSources") or []))
        days_left = None
        if not keep_rule and not favorite and max_days > 0 and a is not None:
            days_left = round(max_days - a, 1)
        items.append({
            "id": r.get("Id"),
            "name": r.get("Name"),
            "recorded": recorded.isoformat() if recorded else None,
            "watched": played,
            "last_watched": ud.get("LastPlayedDate"),
            "favorite": favorite,
            "keep_rule": keep_rule,
            "rule": rule_of.get(key),
            "size_bytes": size,
            "age_days": round(a, 1) if a is not None else None,
            "days_left": days_left,
            "jellyfin_url": jellyfin_deep_link(r["Id"]) if r.get("Id") else None,
        })
    return items


def recordings_deletion_order(items: list[dict]) -> list[dict]:
    """Oldest-recorded-first among everything eligible for space-cap deletion
    (not favorited, not keep-forever) -- the exact order enforce_recordings_cap
    works through once the cap is exceeded. Returns ALL eligible items in that
    order, not just however many are currently over the cap, so callers can
    show "next in line" before the cap is ever actually hit -- previously
    that only showed up in simulate_recordings_cap's to_delete list once
    already over, so there was zero visibility into what was coming."""
    return sorted(
        (r for r in items if not r["favorite"] and not r["keep_rule"] and r["recorded"]),
        key=lambda r: r["recorded"],
    )


def simulate_recordings_cap(items: list[dict], cap_bytes: float) -> dict:
    """Oldest-recorded-first, skipping anything protected, until total size
    is back under the cap. Mirrors what enforce_recordings_cap() actually
    does, so the preview and the real sweep can never disagree."""
    total = sum(r["size_bytes"] for r in items)
    over = total - cap_bytes
    if over <= 0:
        return {"over_bytes": 0, "to_delete": []}
    to_delete, freed = [], 0
    for r in recordings_deletion_order(items):
        if freed >= over:
            break
        to_delete.append(r)
        freed += r["size_bytes"]
    return {"over_bytes": over, "to_delete": to_delete}


async def enforce_recordings_cap() -> dict:
    settings = read_settings()
    if not settings["recordings_cap_enabled"]:
        return {"enforced": False, "reason": "disabled", "deleted": []}
    # Deletion path: unlike fetch_recordings' display use, this must NOT proceed if
    # the keep-forever protection DB couldn't be read -- an empty `protected` set
    # here would be silently misread as "nothing is protected," and this sweep
    # could then delete something explicitly marked to keep forever.
    _, _, protection_ok = tvsched_protected_titles()
    if not protection_ok:
        log.error("recordings space-cap sweep skipped this cycle — could not verify keep-forever protection")
        return {"enforced": False, "reason": "protection-check-failed", "deleted": []}
    items = await fetch_recordings()
    sim = simulate_recordings_cap(items, settings["recordings_cap_gb"] * 1e9)
    deleted = []
    for r in sim["to_delete"]:
        try:
            await jf_delete(r["id"])
            log_deletion(
                kind="recording", name=r["name"], size_bytes=r["size_bytes"],
                reason="space-cap",
                detail=f"recordings total was over the {settings['recordings_cap_gb']} GB cap",
            )
            deleted.append(r["name"])
        except Exception as e:
            log.warning("space-cap delete failed for %s: %s", r["name"], e)
    return {"enforced": True, "deleted": deleted}


# ------------------------------------------------------------------- library
async def sonarr_episode_files(series_ids: list[int]) -> dict[int, list[dict]]:
    url, key = arr_conn("sonarr")
    sem = asyncio.Semaphore(8)
    results: dict[int, list[dict]] = {}
    async with _arr(url, key) as c:
        async def fetch(sid: int):
            async with sem:
                r = await c.get("/api/v3/episodefile", params={"seriesId": sid})
                r.raise_for_status()
                results[sid] = r.json()
        await asyncio.gather(*(fetch(s) for s in series_ids))
    return results


def disk_stats() -> dict:
    st = os.statvfs(STORAGE_PATH)
    total = st.f_blocks * st.f_frsize
    free = st.f_bavail * st.f_frsize
    return {
        "total_bytes": total, "free_bytes": free,
        "free_pct": round(free / total * 100, 2) if total else 0.0,
    }


# ------------------------------------------------------- missing-content health
# Fixed, generous thresholds rather than a rolling baseline — simpler to reason
# about, and today's real backlog (14 movies / ~294 episodes genuinely missing,
# after the 2026-07-18 cleanup) sits far below both. A real mass-loss event
# (drive failure) would blow past these by an order of magnitude.
MASS_MISSING_MOVIES_THRESHOLD = 100
MASS_MISSING_EPISODES_THRESHOLD = 500


async def _indexer_issues(app: str) -> list[str]:
    """Surface the single most common real reason a search finds nothing new:
    an indexer that's actually down. Radarr/Sonarr already detect and report
    this themselves (IndexerStatusCheck); we just relay it so it's visible
    without opening their own UI."""
    try:
        health = await arr_get(app, "health")
    except Exception:
        return []
    return [h["message"] for h in health if h.get("source") == "IndexerStatusCheck"]


def _parse_arr_date(v: str | None):
    if not v:
        return None
    try:
        return datetime.fromisoformat(v.replace("Z", "+00:00"))
    except ValueError:
        return None


def _movie_release_info(m: dict) -> tuple[bool, str | None, str]:
    """A monitored movie with no file is only genuinely *missing* once it's
    actually acquirable -- an inCinemas-only date is not, in practice (no
    real download for it normally exists yet). Trusts Radarr's own `status`
    field (it already reasons about this from TMDB data) OR a digital/
    physical release date that's actually passed, whichever fires first.

    Otherwise it's just upcoming -- returns a sort key (soonest-known-date
    first, so an already-in-cinemas title with digital/physical still TBA
    correctly sorts ahead of a pure "announced" one) and a ready-to-display
    label. Deliberately never presents a past inCinemas date as if it were
    an "expected" future date -- that read as broken (a date already gone by,
    labeled "expected") when there's simply no digital/physical date yet."""
    now = datetime.now(timezone.utc)
    digital = _parse_arr_date(m.get("digitalRelease"))
    physical = _parse_arr_date(m.get("physicalRelease"))
    cinema = _parse_arr_date(m.get("inCinemas"))
    acquirable = [d for d in (digital, physical) if d]
    released = m.get("status") == "released" or (bool(acquirable) and min(acquirable) <= now)
    if released:
        return True, None, ""

    future = sorted(((k, d) for k, d in (("digital", digital), ("physical", physical)) if d and d > now),
                     key=lambda kd: kd[1])
    if future:
        kind, d = future[0]
        return False, d.isoformat(), f"{kind.capitalize()}: {d.date().isoformat()}"
    if cinema:
        if cinema > now:
            return False, cinema.isoformat(), f"In cinemas {cinema.date().isoformat()}"
        return False, cinema.isoformat(), f"In cinemas since {cinema.date().isoformat()} — digital/physical date TBA"
    return False, None, "TBA"


async def missing_content_health() -> dict:
    movies = await arr_get("radarr", "movie")
    missing_movies = 0
    upcoming_movies = 0
    for m in movies:
        if not (m.get("monitored") and not m.get("hasFile")):
            continue
        released, _, _ = _movie_release_info(m)
        if released:
            missing_movies += 1
        else:
            upcoming_movies += 1
    sonarr_url, sonarr_key = arr_conn("sonarr")
    async with _arr(sonarr_url, sonarr_key) as c:
        r = await c.get("/api/v3/wanted/missing", params={"pageSize": 1})
        r.raise_for_status()
        missing_episodes = r.json().get("totalRecords", 0)
    upcoming_shows = len(await upcoming_shows_list())
    possible_issue = (
        missing_movies > MASS_MISSING_MOVIES_THRESHOLD
        or missing_episodes > MASS_MISSING_EPISODES_THRESHOLD
    )
    settings = read_settings()
    state = settings.get("missing_search_state") or {}
    last_ts = max(state.values()) if state else None
    indexer_issues = {"radarr": await _indexer_issues("radarr"), "sonarr": await _indexer_issues("sonarr")}
    return {
        "missing_movies": missing_movies,
        "missing_episodes": missing_episodes,
        "upcoming_movies": upcoming_movies,
        "upcoming_shows": upcoming_shows,
        "movies_threshold": MASS_MISSING_MOVIES_THRESHOLD,
        "episodes_threshold": MASS_MISSING_EPISODES_THRESHOLD,
        "possible_mass_loss": possible_issue,
        "auto_search_last_run": last_ts,
        "auto_search_shows_attempted": len(state),
        "indexer_issues": indexer_issues,
    }


def _extract_poster(images: list[dict] | None) -> str | None:
    for img in images or []:
        if img.get("coverType") == "poster":
            return img.get("remoteUrl") or img.get("url")
    return None


async def missing_movies_list() -> list[dict]:
    """Only movies that are actually acquirable by now -- see
    _movie_release_info(). Not-yet-released ones live in upcoming_movies_list()
    instead, since there's nothing to search for or fix about those."""
    movies = await arr_get("radarr", "movie")
    out = []
    for m in movies:
        if not (m.get("monitored") and not m.get("hasFile")):
            continue
        released, _, _ = _movie_release_info(m)
        if not released:
            continue
        out.append({"id": m["id"], "title": m["title"], "year": m.get("year"),
                     "quality_profile_id": m.get("qualityProfileId"),
                     "poster_url": _extract_poster(m.get("images"))})
    out.sort(key=lambda m: m["title"].lower())
    return out


async def upcoming_movies_list() -> list[dict]:
    """Monitored movies with no file that genuinely haven't been released
    for acquisition yet -- a watchlist, not a problem to fix."""
    movies = await arr_get("radarr", "movie")
    out = []
    for m in movies:
        if not (m.get("monitored") and not m.get("hasFile")):
            continue
        released, expected, label = _movie_release_info(m)
        if released:
            continue
        out.append({"id": m["id"], "title": m["title"], "year": m.get("year"),
                     "status": m.get("status"), "expected_date": expected, "expected_label": label})
    out.sort(key=lambda m: (m["expected_date"] or "9999-99-99", m["title"].lower()))
    return out


async def upcoming_shows_list() -> list[dict]:
    """Monitored series with a known next-episode air date -- Sonarr computes
    this itself (series.nextAiring), and its own wanted/missing endpoint
    already excludes unaired episodes, so this is purely additive: a watchlist
    view of what's coming, not a fix for anything miscounted as missing."""
    series = await arr_get("sonarr", "series")
    out = [
        {"id": s["id"], "title": s["title"], "next_airing": s.get("nextAiring"),
         "status": s.get("status")}
        for s in series if s.get("monitored") and s.get("nextAiring")
    ]
    out.sort(key=lambda s: s["next_airing"])
    return out


async def missing_episodes_list(limit: int = 300) -> list[dict]:
    sonarr_url, sonarr_key = arr_conn("sonarr")
    out = []
    async with _arr(sonarr_url, sonarr_key) as c:
        page, page_size = 1, min(limit, 200)
        while len(out) < limit:
            r = await c.get("/api/v3/wanted/missing", params={
                "page": page, "pageSize": page_size,
                "sortKey": "series.sortTitle", "sortDirection": "ascending",
                "includeSeries": "true",
            })
            r.raise_for_status()
            data = r.json()
            for ep in data.get("records", []):
                series = ep.get("series") or {}
                out.append({
                    "id": ep["id"],
                    "series": series.get("title", "?"),
                    "series_id": ep.get("seriesId"),
                    "season": ep.get("seasonNumber"),
                    "episode": ep.get("episodeNumber"),
                    "title": ep.get("title"),
                    "air_date": ep.get("airDateUtc"),
                    "poster_url": _extract_poster(series.get("images")),
                })
            if page * page_size >= data.get("totalRecords", 0) or not data.get("records"):
                break
            page += 1
    return out[:limit]


def _quality_name_to_group(app: str) -> dict[str, str]:
    return {member: g["key"] for g in QUALITY_GROUPS[app] for member in g["members"]}


async def _size_limit_context(app: str, runtime_minutes: float | None) -> dict:
    """What's needed to tell whether a rejected candidate is being blocked
    purely by this app's own Quality Sizes 'Limit' (max) setting, and which
    group/slider on that page controls it -- so the diagnosis view can offer
    a direct fix instead of just naming the problem. Empty (no fix offered)
    if runtime is unknown or the live Recyclarr/quality-definition data can't
    be read -- diagnosis should never break just because this extra can't be
    computed."""
    if not runtime_minutes:
        return {}
    try:
        live = await arr_quality_definitions(app)
        yml = read_recyclarr_qualities(app)
    except RuntimeError:
        return {}
    groups = quality_groups_read(app, yml, live)
    return {
        "runtime_minutes": runtime_minutes,
        "name_to_group": _quality_name_to_group(app),
        "groups_by_key": {g["key"]: g for g in groups},
    }


def _candidate_size_limit(c: dict, ctx: dict) -> dict | None:
    """Only ever fires for the fixable case: a release that's otherwise fine
    but exceeds the currently configured Limit (max) for its quality -- the
    one thing this app's Quality Sizes page actually lets you adjust. A
    too-small-for-the-minimum rejection also exists in Radarr/Sonarr, but
    there's no minimum-size control anywhere in this app to offer a fix for,
    so that case is deliberately left alone here (still visible in the plain
    rejection text) rather than showing a slider that can't do anything."""
    if not ctx or not c.get("size_bytes"):
        return None
    group_key = ctx["name_to_group"].get(c.get("quality") or "")
    grp = ctx["groups_by_key"].get(group_key) if group_key else None
    if not grp:
        return None
    mb_per_min = c["size_bytes"] / 1e6 / ctx["runtime_minutes"]
    if mb_per_min <= grp["max"]:
        return None
    return {
        "group_key": grp["key"], "group_label": grp["label"],
        "candidate_mb_per_min": round(mb_per_min, 1),
        "current_min": grp["min"], "current_preferred": grp["preferred"], "current_max": grp["max"],
    }


def _summarize_rejections(releases: list[dict], ctx: dict | None = None) -> dict:
    """Radarr/Sonarr's own interactive search already tells you exactly why
    each candidate release didn't get grabbed -- this just groups that into
    something scannable instead of a wall of near-duplicate release names.
    Kept close to the raw data (reasons verbatim) rather than re-interpreting
    them, since the *arr apps already word these accurately. `ctx`, if given,
    additionally flags candidates rejected purely for being over this app's
    own configured size Limit -- see _candidate_size_limit()."""
    candidates = []
    reasons_seen: dict[str, int] = {}
    for r in releases:
        rejections = r.get("rejections") or []
        for reason in rejections:
            reasons_seen[reason] = reasons_seen.get(reason, 0) + 1
        c = {
            "title": r.get("title"),
            "quality": ((r.get("quality") or {}).get("quality") or {}).get("name"),
            "size_bytes": r.get("size"),
            "seeders": r.get("seeders"),
            "rejected": bool(r.get("rejected")),
            "rejections": rejections,
            "guid": r.get("guid"),
            "indexer_id": r.get("indexerId"),
            "protocol": r.get("protocol"),
        }
        if c["rejected"]:
            c["size_limit"] = _candidate_size_limit(c, ctx) if ctx else None
        candidates.append(c)
    grabbable = [c for c in candidates if not c["rejected"]]
    return {
        "total_found": len(candidates),
        "grabbable_now": len(grabbable),
        "top_reasons": sorted(reasons_seen.items(), key=lambda kv: -kv[1])[:5],
        "candidates": candidates,
    }


async def diagnose_missing_movie(movie_id: int) -> dict:
    releases, movie = await asyncio.gather(
        arr_get("radarr", "release", movieId=movie_id),
        arr_get("radarr", f"movie/{movie_id}"),
    )
    ctx = await _size_limit_context("radarr", movie.get("runtime"))
    return _summarize_rejections(releases, ctx)


async def diagnose_missing_episode(episode_id: int) -> dict:
    releases, episode = await asyncio.gather(
        arr_get("sonarr", "release", episodeId=episode_id),
        arr_get("sonarr", f"episode/{episode_id}"),
    )
    series = await arr_get("sonarr", f"series/{episode['seriesId']}")
    ctx = await _size_limit_context("sonarr", series.get("runtime"))
    return _summarize_rejections(releases, ctx)


async def cancel_missing(items: list[dict]) -> dict:
    """Stop actively searching for specific missing movies/episodes -- an
    explicit 'give up on this one' action, distinct from just leaving it
    sitting in the backlog. Unmonitors only the exact items picked, never a
    whole movie's other seasons or a show's other episodes. Verified live
    (2026-08-07) against Radarr's /movie/editor bulk endpoint (round-tripped
    a real movie's monitored flag off then back on); Sonarr's episode/monitor
    bulk endpoint was already in use elsewhere in this file."""
    movie_ids = [it["id"] for it in items if it["kind"] == "movie"]
    episode_ids = [it["id"] for it in items if it["kind"] == "episode"]
    if movie_ids:
        await arr_put("radarr", "movie/editor", {"movieIds": movie_ids, "monitored": False})
    if episode_ids:
        await arr_put("sonarr", "episode/monitor", {"episodeIds": episode_ids, "monitored": False})
    return {"ok": True, "movies_cancelled": len(movie_ids), "episodes_cancelled": len(episode_ids)}


async def grab_release(app: str, guid: str, indexer_id: int) -> dict:
    """The deliberate, per-item 'compromise anyway' action: force-grabs a
    specific release Radarr/Sonarr's own automatic search rejected (wrong
    size, low seeders, CAM/TELESYNC, whatever) -- never done automatically
    or in bulk, always one title the user has actually looked at and
    accepted the tradeoff on.

    One retry on a bare connection/5xx blip: confirmed live (2026-08-05) that
    Radarr's own /api/v3/release can 500 on a release object it's about to
    drop from its short-lived internal cache, immediately followed by a
    clean 200 on retry -- the cache eviction race is on Radarr's side, not
    anything wrong with the guid itself. NOT a substitute for the caller
    re-fetching a fresh guid first (see missing_diagnose in main.py) --
    that's the real fix for a genuinely stale release; this only covers a
    transient blip on an otherwise-fresh one."""
    try:
        await arr_post(app, "release", {"guid": guid, "indexerId": indexer_id})
    except Exception as e:
        if "500" not in str(e):
            raise
        log.warning("grab_release: got a 500 for guid=%s, retrying once: %s", guid[:60], e)
        await asyncio.sleep(1)
        try:
            await arr_post(app, "release", {"guid": guid, "indexerId": indexer_id})
        except Exception as e2:
            # A download-client-shaped failure (as opposed to e.g. a stale-guid
            # 404, which is unrelated) on PROTECTED_INDEXER_NAME almost always
            # means the torrent is already sitting in qBittorrent from an
            # earlier grab -- confirmed live (2026-08-05) for a LinkoManija
            # release. Private trackers refuse to merge a duplicate add, so
            # this recurs every time until the old torrent is dealt with;
            # worth explaining rather than leaving Radarr's generic message.
            msg = str(e2)
            if "qbittorrent" in msg.lower() or "download client" in msg.lower():
                try:
                    indexer = await arr_get(app, f"indexer/{indexer_id}")
                    indexer_name = indexer.get("name", "") if indexer else ""
                except Exception:
                    indexer_name = ""
                if PROTECTED_INDEXER_NAME in indexer_name:
                    raise RuntimeError(
                        f"{msg} — this release is from {PROTECTED_INDEXER_NAME}, which you keep "
                        "seeding indefinitely for ratio. The torrent is most likely already in "
                        "qBittorrent from an earlier grab (private trackers won't let a duplicate "
                        "be re-added) — check qBittorrent for an existing torrent for this release "
                        "before trying again."
                    ) from e2
            raise
    return {"ok": True}


async def bulk_grab_anyway(kind: str, ids: list[int]) -> dict:
    """The group-level counterpart to grab_release's single-item 'compromise
    anyway' -- used by the per-series 'Grab anyway for N' button in Missing
    Content. grab_release's own docstring says that action is "never done...
    in bulk"; this is the deliberate exception, but the same principle still
    holds at the new granularity: the user has explicitly picked a whole
    series (not "everything missing") and confirmed the tradeoff for all of
    it in one dialog, not had it happen silently.

    Diagnoses each item fresh right before grabbing (release guids are
    short-lived -- see grab_release's docstring and missing_diagnose in
    main.py) and grabs whichever candidate Radarr/Sonarr's own release
    search ranked first, trusting their ordering rather than re-scoring
    candidates ourselves. One item failing (nothing found, stale guid, a
    download-client conflict) doesn't stop the rest."""
    app_name = "radarr" if kind == "movie" else "sonarr"
    diagnose = diagnose_missing_movie if kind == "movie" else diagnose_missing_episode
    results = []
    for id_ in ids:
        try:
            diag = await diagnose(id_)
            candidates = diag.get("candidates", [])
            pick = next((c for c in candidates if not c["rejected"]), None) or (candidates[0] if candidates else None)
            if not pick:
                results.append({"id": id_, "ok": False, "error": "no releases found"})
                continue
            await grab_release(app_name, pick["guid"], pick["indexer_id"])
            results.append({"id": id_, "ok": True, "title": pick.get("title")})
        except Exception as e:
            results.append({"id": id_, "ok": False, "error": str(e)})
    return {"results": results}


# ------------------------------------------------------------------ downloads
# Unified live view of Radarr's + Sonarr's own download queues -- deliberately
# built on THEIR queue API rather than talking to qBittorrent/SABnzbd
# directly. Radarr/Sonarr already normalize both clients into one shape
# (protocol, progress, client-reported errors) and already know which
# movie/episode each download belongs to, which is exactly what's needed to
# search for a replacement -- qBittorrent/SABnzbd have no concept of that.
DOWNLOAD_STALL_MINUTES = 30
# A "queued" torrent can legitimately sit at zero progress for a while --
# qBittorrent's own queueing (max_active_downloads=3 here) leaves items at
# status "queued" with size/sizeleft stuck at 0 until a slot frees up
# (confirmed live 2026-08-08). But that has no natural upper bound: a torrent
# with zero seeders / an unresolvable magnet reports the exact identical
# "queued", size=0 signature and will sit there FOREVER, indistinguishable
# from healthy queueing by data alone -- only elapsed time tells them apart.
# Confirmed live (2026-08-10): a Kenny Vs Spenny torrent sat "queued" at
# size=0 for 42+ hours straight, completely invisible to stall detection
# because "queued" was excluded from it entirely -- this was the actual
# mechanism behind "it keeps reappearing, never resolves itself." Four hours
# is comfortably longer than any realistic wait behind 3 concurrent slots,
# but still catches genuinely dead torrents like this one.
DOWNLOAD_QUEUED_STALL_MINUTES = 240
# Radarr/Sonarr's tracked-download states once a file has actually finished
# downloading and moved into import processing. A "warning"/"error" status at
# these stages (e.g. "Not an upgrade for existing file") is an IMPORT
# decision, not a stuck download -- auto-cancelling and re-grabbing something
# that already finished downloading would be actively harmful, so these are
# never eligible for stall tracking or the stuck-download fix at all.
_IMPORT_STAGE_STATES = {"importPending", "importBlocked", "imported", "importing"}
# Statuses shown as phase="waiting" (not actively transferring data right
# now). "queued" IS still eligible for stall tracking, just with the more
# lenient DOWNLOAD_QUEUED_STALL_MINUTES threshold above -- only "paused"
# (something intentionally paused it) and "delay" (Radarr/Sonarr's own
# delay-profile wait) are excluded from stall tracking entirely, since
# neither one is ever expected to resolve on its own.
_WAITING_STATUSES = {"queued", "paused", "delay"}
_NOT_TRYING_STATUSES = {"paused", "delay"}


async def _queue_records(app: str) -> list[dict]:
    kwargs = {"includeUnknownMovieItems": "true"} if app == "radarr" else {"includeUnknownSeriesItems": "true"}
    out = []
    page, page_size = 1, 200
    while True:
        data = await arr_get(app, "queue", page=page, pageSize=page_size, **kwargs)
        records = data.get("records", [])
        out.extend(records)
        if page * page_size >= data.get("totalRecords", 0) or not records:
            break
        page += 1
    return out


def _download_item(app: str, r: dict, stall_state: dict) -> dict:
    size = r.get("size") or 0
    sizeleft = r.get("sizeleft") or 0
    progress = round((size - sizeleft) / size * 100, 1) if size else None
    download_id = r.get("downloadId") or str(r["id"])
    status = r.get("status")
    tracked_state = r.get("trackedDownloadState")
    tracked_status = r.get("trackedDownloadStatus")
    eligible = tracked_state not in _IMPORT_STAGE_STATES and status not in _NOT_TRYING_STATUSES
    msgs = [m for sm in (r.get("statusMessages") or []) for m in sm.get("messages", [])]
    reason = r.get("errorMessage") or (msgs[0] if msgs else None)
    stalled_minutes = 0.0
    if eligible:
        since = (stall_state.get(download_id) or {}).get("since")
        if since:
            try:
                stalled_minutes = (datetime.now(timezone.utc) - datetime.fromisoformat(since)).total_seconds() / 60
            except ValueError:
                pass
    # Radarr/Sonarr's own explicit fault signals fire immediately rather than
    # waiting for the stall timer to independently reach the same conclusion.
    # Confirmed live (2026-08-08): a zero-connection torrent shows up as
    # trackedDownloadStatus "ok" (not "error") but status "warning" with
    # errorMessage "The download is stalled with no connections" -- Radarr
    # had already diagnosed this; checking only trackedDownloadStatus missed
    # it for up to the full 30 minutes.
    is_hard_fault = eligible and (
        tracked_status == "error" or status == "failed" or (status == "warning" and bool(reason))
    )
    stall_threshold = DOWNLOAD_QUEUED_STALL_MINUTES if status == "queued" else DOWNLOAD_STALL_MINUTES
    is_stalled = eligible and stalled_minutes >= stall_threshold
    stuck = is_hard_fault or is_stalled
    if stuck and not reason:
        reason = f"No download progress for over {stall_threshold} minutes"

    importing = tracked_state in _IMPORT_STAGE_STATES
    # A finished download (100%) whose import Radarr/Sonarr has already
    # permanently declined -- confirmed live (2026-08-09): 48 completed Tom
    # Green Show episodes sat for 5+ hours with reason "Not a Custom Format
    # upgrade for existing episode file(s)" (a better copy already exists).
    # These will NEVER import; they just sit taking up disk space until
    # someone removes them. Previously this reason was computed but then
    # discarded whenever an item wasn't "stuck", so the dashboard had no way
    # to tell these apart from a normal, seconds-away-from-finishing import.
    if importing:
        phase = "import_blocked" if reason else "importing"
    elif stuck:
        phase = "stuck"
    elif status in _WAITING_STATUSES:
        phase = "waiting"
    else:
        phase = "downloading"
    # `phase` is the single source of truth for classification -- earlier
    # revisions also carried separate `stuck`/`import_blocked` booleans with
    # their own `_reason` fields alongside it, three representations of the
    # same fact that had to be kept in sync by hand. `reason` is only ever
    # meaningful for these two phases, so it's blanked out otherwise rather
    # than carrying stale text a caller might accidentally display.
    reason = reason if phase in ("stuck", "import_blocked") else None

    return {
        "queue_id": r["id"], "app": app, "download_id": download_id,
        "kind": "movie" if app == "radarr" else "episode",
        "movie_id": r.get("movieId"), "episode_id": r.get("episodeId"),
        "title": r.get("title"), "protocol": r.get("protocol"),
        "download_client": r.get("downloadClient"), "indexer": r.get("indexer"),
        "size_bytes": size, "sizeleft_bytes": sizeleft, "progress_pct": progress,
        "timeleft": r.get("timeleft"), "status": status,
        "tracked_status": tracked_status, "tracked_state": tracked_state,
        "phase": phase, "reason": reason,
        "stalled_minutes": round(stalled_minutes, 1),
    }


_PHASE_SORT_ORDER = {"stuck": 0, "import_blocked": 1, "downloading": 2, "waiting": 3, "importing": 4}


async def fetch_downloads() -> list[dict]:
    """Read-only snapshot for the live-polling UI (and the sidebar badge
    count). Classifies `phase` using whatever the background stall-tracking
    loop last determined but never itself writes settings.json -- a UI
    refreshing every few seconds shouldn't be hammering the settings file
    with atomic rewrites; that write happens only in the slower background
    loop (update_download_stall_tracking), decoupled from this."""
    stall_state = read_settings().get("downloads_stall_state") or {}
    out = []
    for app in ("radarr", "sonarr"):
        try:
            records = await _queue_records(app)
        except Exception:
            log.exception("fetch_downloads: %s queue fetch failed", app)
            continue
        out.extend(_download_item(app, r, stall_state) for r in records)
    out.sort(key=lambda d: (_PHASE_SORT_ORDER.get(d["phase"], 9), -(d["progress_pct"] or 0)))
    return out


async def update_download_stall_tracking() -> dict:
    """Background-loop-only: advances the stall clock for every active
    (non-importing) queue item whose sizeleft hasn't moved since the last
    check, resets it the moment real progress is seen, and prunes entries for
    downloads no longer in either queue at all (completed, removed, imported)
    so this doesn't grow settings.json forever."""
    stall_state = dict(read_settings().get("downloads_stall_state") or {})
    now_iso = datetime.now(timezone.utc).isoformat()
    seen: set[str] = set()
    for app in ("radarr", "sonarr"):
        try:
            records = await _queue_records(app)
        except Exception:
            log.exception("update_download_stall_tracking: %s queue fetch failed", app)
            continue
        for r in records:
            if r.get("trackedDownloadState") in _IMPORT_STAGE_STATES or r.get("status") in _NOT_TRYING_STATUSES:
                continue
            download_id = r.get("downloadId") or str(r["id"])
            seen.add(download_id)
            sizeleft = r.get("sizeleft") or 0
            prev = stall_state.get(download_id)
            if not (prev and prev.get("sizeleft") == sizeleft):
                stall_state[download_id] = {"sizeleft": sizeleft, "since": now_iso}
            # else: unchanged since last check -- leave its existing "since" ticking
    pruned = {k: v for k, v in stall_state.items() if k in seen}
    write_settings({"downloads_stall_state": pruned})
    return {"tracked": len(pruned)}


# Serializes every resolve, whether from the manual "Fix now" button or the
# 5-min auto-fix sweep -- without this, a click landing in the same instant
# as a sweep could both see the item still in the queue and both cancel+grab
# a replacement, leaving two downloads for the one movie/episode.
_download_resolve_lock = asyncio.Lock()


async def resolve_stuck_download(app: str, queue_id: int, movie_id: int | None, episode_id: int | None,
                                  failed_protocol: str | None) -> dict:
    """Cancels a stuck queue item -- removed from the download client, and
    blocklisted so Radarr/Sonarr won't just re-grab the identical release --
    then immediately searches for a replacement, preferring the OPPOSITE
    protocol from whatever just failed (avoids repeating whatever caused it:
    a dead torrent swarm, a bad usenet post) and falling back to the
    same-protocol best if nothing of the preferred kind is available."""
    await arr_delete(app, f"queue/{queue_id}?removeFromClient=true&blocklist=true")
    if app == "radarr":
        releases = await arr_get("radarr", "release", movieId=movie_id)
    else:
        releases = await arr_get("sonarr", "release", episodeId=episode_id)
    candidates = [r for r in releases if not r.get("rejected")]
    prefer = "usenet" if failed_protocol == "torrent" else "torrent"
    pick = next((r for r in candidates if r.get("protocol") == prefer), None) \
        or (candidates[0] if candidates else None)
    if not pick:
        return {"ok": False, "error": "no alternative release found on any indexer right now"}
    await grab_release(app, pick["guid"], pick["indexerId"])
    return {"ok": True, "picked_protocol": pick.get("protocol"), "picked_title": pick.get("title")}


async def resolve_stuck_download_by_id(app: str, queue_id: int, reason: str = "manual") -> dict:
    """Shared by both the manual 'Fix now' button and the automatic sweep --
    re-fetches the queue item fresh rather than trusting whatever the caller
    already had (same reasoning as grab_release's own guid freshness note:
    the queue can change between when the UI last rendered and when the user
    clicks), then logs the outcome to the same audit trail as every other
    action this app takes automatically."""
    async with _download_resolve_lock:
        records = await _queue_records(app)
        r = next((x for x in records if x["id"] == queue_id), None)
        if not r:
            return {"ok": False, "title": None, "error": "not found in queue (already resolved?)"}
        title = r.get("title") or str(queue_id)
        protocol = r.get("protocol")
        res = await resolve_stuck_download(app, queue_id, r.get("movieId"), r.get("episodeId"), protocol)
        detail = (f"cancelled a stuck {protocol} download; replaced with a {res.get('picked_protocol')} release: {res.get('picked_title')}"
                  if res.get("ok") else f"cancelled a stuck {protocol} download; no replacement found: {res.get('error')}")
        log_deletion(kind="download-fix", name=title, size_bytes=r.get("size") or 0, reason=reason, detail=detail)
        stall_state = dict(read_settings().get("downloads_stall_state") or {})
        if stall_state.pop(r.get("downloadId") or str(queue_id), None) is not None:
            write_settings({"downloads_stall_state": stall_state})
        return {**res, "title": title}


async def check_and_fix_stuck_downloads() -> dict:
    """The background sweep: always advances stall tracking (so the `phase`
    the UI shows stays accurate even with auto-fix switched off), but only
    actually cancels/replaces anything when the user has the toggle on."""
    await update_download_stall_tracking()
    if not read_settings().get("downloads_auto_fix_enabled"):
        return {"enabled": False, "fixed": []}
    items = await fetch_downloads()
    fixed = []
    for it in items:
        if it["phase"] != "stuck":
            continue
        try:
            fixed.append(await resolve_stuck_download_by_id(it["app"], it["queue_id"], reason="auto"))
        except Exception as e:
            log.exception("download auto-fix failed for queue item %s", it["queue_id"])
            fixed.append({"ok": False, "title": it["title"], "error": str(e)})
    return {"enabled": True, "fixed": fixed}


async def attempt_manual_import(app: str, download_id: str, episode_id: int | None = None,
                                 movie_id: int | None = None) -> dict:
    """Tries to force-import a completed download that Radarr/Sonarr's own
    automated pipeline permanently declined to import. Their Manual Import
    lookup (the same one powering the "Manual Import" screen in their UI)
    often *can* identify the right file even when the automated pipeline
    can't -- it matches against the download's own folder/release name,
    not just the internal filename. This submits the same "ManualImport"
    command a human would trigger by hand there, but only when the match
    is completely unambiguous: exactly one candidate file, matching the
    episode/movie this dashboard already expected from the original grab.
    Anything less certain (season packs, multiple files, no confident
    match) is left alone -- returns ok:False so the caller can fall back
    to leaving the file for a human to sort out in Radarr/Sonarr's UI.

    Confirmed live (2026-08-10) against a batch of obfuscated-filename Tom
    Green Show releases: Sonarr's manual-import lookup correctly identified
    series/episode/quality for every one even though the automated import
    had rejected all of them -- turned out to be an "Obfuscated" custom
    format scored -10000 in the quality profile (a deliberate quality-
    profile rule), not an actual matching failure."""
    candidates = await arr_get(app, "manualimport", downloadId=download_id)
    if len(candidates) != 1:
        return {"ok": False, "reason": f"{len(candidates)} candidate files found — needs manual review"}
    item = candidates[0]

    file: dict = {
        "path": item["path"],
        "quality": item.get("quality"),
        "languages": item.get("languages") or [],
        "releaseGroup": item.get("releaseGroup"),
        "downloadId": download_id,
    }
    if app == "sonarr":
        series = item.get("series")
        episodes = item.get("episodes") or []
        if not series or len(episodes) != 1:
            return {"ok": False, "reason": "series/episode not confidently matched — needs manual review"}
        if episode_id is not None and episodes[0]["id"] != episode_id:
            return {"ok": False, "reason": "matched episode doesn't match what was originally grabbed"}
        if item.get("releaseType") not in (None, "singleEpisode"):
            return {"ok": False, "reason": f"{item.get('releaseType')} release — needs manual review"}
        file["seriesId"] = series["id"]
        file["episodeIds"] = [episodes[0]["id"]]
    elif app == "radarr":
        movie = item.get("movie")
        if not movie:
            return {"ok": False, "reason": "movie not confidently matched — needs manual review"}
        if movie_id is not None and movie["id"] != movie_id:
            return {"ok": False, "reason": "matched movie doesn't match what was originally grabbed"}
        file["movieId"] = movie["id"]
    else:
        raise ValueError(f"unknown app {app!r}")

    if not file.get("quality"):
        return {"ok": False, "reason": "quality could not be determined — needs manual review"}

    result = await arr_post(app, "command", {"name": "ManualImport", "importMode": "auto", "files": [file]})
    command_id = result["id"]

    for _ in range(20):
        await asyncio.sleep(0.5)
        status = await arr_get(app, f"command/{command_id}")
        if status["status"] == "completed":
            return {"ok": True, "title": item["name"]}
        if status["status"] in ("failed", "aborted", "cancelled"):
            return {"ok": False, "reason": status.get("exception") or f"import {status['status']}"}
    return {"ok": False, "reason": "still running after 10s — check Radarr/Sonarr directly"}


async def remove_download(app: str, queue_id: int, title: str, size_bytes: int = 0,
                           download_id: str | None = None, delete_file: bool = True,
                           reason: str = "manual") -> dict:
    """Removes a queue item WITHOUT blocklisting or searching for a
    replacement -- distinct from resolve_stuck_download, which is for
    downloads that failed and need a substitute. This is for the opposite
    case: a finished download Radarr/Sonarr already permanently declined to
    import (a better file already exists), or the user simply changing their
    mind about something mid-download. Either way, no replacement is wanted.

    Unlike resolve_stuck_download_by_id, this deliberately does NOT re-fetch
    the queue first: there's no search happening afterward that needs fresh
    data, so a stale title/size for the audit log entry is harmless, and
    title/size_bytes/download_id are cheap for the caller to supply -- it
    already has them from its own fetch_downloads() call. Confirmed live
    (2026-08-09): the earlier always-re-fetch version cost 49 redundant
    full-queue Radarr/Sonarr API calls during a single bulk cleanup."""
    await arr_delete(app, f"queue/{queue_id}?removeFromClient={'true' if delete_file else 'false'}&blocklist=false")
    detail = f"removed from the download queue{' and deleted the file' if delete_file else ' (file left in place)'}"
    log_deletion(kind="download-fix", name=title, size_bytes=size_bytes, reason=reason, detail=detail)
    if download_id:
        stall_state = dict(read_settings().get("downloads_stall_state") or {})
        if stall_state.pop(download_id, None) is not None:
            write_settings({"downloads_stall_state": stall_state})
    return {"ok": True, "title": title}


async def cleanup_blocked_imports() -> dict:
    """Background sweep counterpart to check_and_fix_stuck_downloads, for the
    other class of download that needs help: finished ones Radarr/Sonarr will
    never import. Separate toggle from the main auto-fix, since touching an
    already-completed file is a materially different action from cancelling
    an in-progress one.

    Tries attempt_manual_import first -- covers the common case (a single
    unambiguous file Radarr/Sonarr's own matcher rejected, e.g. obfuscated
    filenames) automatically, with no user action needed. Only falls back
    to dequeuing when that's not possible (ambiguous match, season pack,
    etc.), and even then deliberately leaves the file on disk
    (delete_file=False) rather than deleting it, since a human can still
    fix genuinely-ambiguous cases by hand via that app's Manual Import
    screen -- auto-deleting here would destroy an otherwise-good download
    before anyone gets the chance. Confirmed live 2026-08-09/10 against a
    batch of Tom Green Show episodes from an obfuscated-filename release
    group: every single-episode one imported cleanly via manual-import."""
    if not read_settings().get("downloads_auto_cleanup_blocked_enabled"):
        return {"enabled": False, "removed": []}
    items = await fetch_downloads()
    removed = []
    for it in items:
        if it["phase"] != "import_blocked":
            continue
        try:
            imported = await attempt_manual_import(it["app"], it["download_id"], it.get("episode_id"), it.get("movie_id"))
            if imported["ok"]:
                log_deletion(kind="download-fix", name=it["title"], size_bytes=it["size_bytes"], reason="auto",
                             detail="automatically imported — Radarr/Sonarr's own matcher had rejected it, but the file/episode match was unambiguous")
                removed.append({"ok": True, "title": it["title"], "imported": True})
                continue
        except Exception:
            log.exception("manual-import attempt failed for queue item %s", it["queue_id"])
        try:
            removed.append(await remove_download(
                it["app"], it["queue_id"], it["title"], it["size_bytes"], it["download_id"],
                delete_file=False, reason="auto",
            ))
        except Exception as e:
            log.exception("blocked-import cleanup failed for queue item %s", it["queue_id"])
            removed.append({"ok": False, "title": it["title"], "error": str(e)})
    return {"enabled": True, "removed": removed}


async def trigger_missing_search() -> dict:
    """Deliberately a manual, one-time action — not run on any schedule.
    Community reports (Radarr/Sonarr issue trackers) confirm scheduled/
    automatic backlog searches can hammer indexer rate limits; the intended
    use here is a single click after actually restoring a failed drive, not
    a standing job."""
    await arr_post("radarr", "command", {"name": "MissingMoviesSearch"})
    await arr_post("sonarr", "command", {"name": "MissingEpisodeSearch"})
    return {"triggered": True}


# ---------------------------------------------- rate-limited missing-episode backlog
# The blanket "search everything missing" above is deliberately never scheduled
# (see its docstring — indexer rate limits). This is the safer alternative for
# the standing backlog: one show at a time, at most once per COOLDOWN per show,
# using Sonarr's own SeriesSearch (scoped to a single series, not the whole
# library) so a normal run only ever issues the handful of indexer queries one
# show needs, not hundreds at once. State survives restarts (stored in
# settings.json, not in-memory) so the cooldown can't be reset just by the
# container bouncing.
MISSING_SEARCH_COOLDOWN_HOURS = 24


async def auto_missing_search_next() -> dict:
    settings = read_settings()
    if not settings.get("missing_search_auto_enabled"):
        return {"triggered": False, "reason": "disabled"}

    sonarr_url, sonarr_key = arr_conn("sonarr")
    missing_by_series: dict[int, int] = {}
    async with _arr(sonarr_url, sonarr_key) as c:
        page, page_size = 1, 200
        while True:
            r = await c.get("/api/v3/wanted/missing", params={"page": page, "pageSize": page_size})
            r.raise_for_status()
            data = r.json()
            for rec in data.get("records", []):
                sid = rec.get("seriesId")
                if sid is not None:
                    missing_by_series[sid] = missing_by_series.get(sid, 0) + 1
            if page * page_size >= data.get("totalRecords", 0):
                break
            page += 1

    if not missing_by_series:
        return {"triggered": False, "reason": "nothing missing"}

    state = dict(settings.get("missing_search_state") or {})
    now = datetime.now(timezone.utc)
    cutoff = now - timedelta(hours=MISSING_SEARCH_COOLDOWN_HOURS)

    def last_attempt(sid: int) -> datetime | None:
        raw = state.get(str(sid))
        if not raw:
            return None
        try:
            return datetime.fromisoformat(raw)
        except ValueError:
            return None

    eligible = [sid for sid in missing_by_series if (last_attempt(sid) or cutoff) <= cutoff]
    if not eligible:
        return {"triggered": False, "reason": "all shows in cooldown"}

    # Never-attempted shows first, then whoever's cooldown expired longest ago —
    # so a big backlog rotates through every show over time instead of always
    # re-hitting the same one at the top of some fixed order.
    chosen = min(eligible, key=lambda sid: last_attempt(sid) or datetime.min.replace(tzinfo=timezone.utc))

    series = await arr_get("sonarr", f"series/{chosen}")
    await arr_post("sonarr", "command", {"name": "SeriesSearch", "seriesId": chosen})

    state[str(chosen)] = now.isoformat()
    write_settings({"missing_search_state": state})
    log.info("auto missing-search: triggered SeriesSearch for %s (%d missing episodes)",
              series.get("title", chosen), missing_by_series[chosen])
    return {
        "triggered": True,
        "series_id": chosen,
        "series_title": series.get("title"),
        "missing_episodes": missing_by_series[chosen],
    }


# ---------------------------------------------------------- strm/download duplicates
# Read-only mirror of the detection logic in the two host cron scripts
# (dedupe-strm-downloads.py / -movies.py, which already run every 30 min).
# This lets Rob see and act on a duplicate manually — right now, per item,
# in either direction — instead of only ever through the automatic sweep.
VIDEXT = (".mkv", ".mp4", ".avi", ".m2ts", ".ts", ".m4v")
_ep_key_re = re.compile(r"[Ss](\d{1,2})[Ee](\d{1,2})(?![Ee0-9])")
_season_dir_re = re.compile(r"[Ss]eason\s*0*(\d+)$")


def _season_num(dirname: str) -> int | None:
    m = _season_dir_re.match(dirname)
    return int(m.group(1)) if m else None


def _ep_key(fname: str) -> tuple[int, int] | None:
    m = _ep_key_re.search(fname)
    return (int(m.group(1)), int(m.group(2))) if m else None


async def tv_duplicates() -> list[dict]:
    all_series = await arr_get("sonarr", "series")
    by_path = {s["path"]: s for s in all_series}
    out = []
    try:
        shows = sorted(os.listdir(TV_RW_DIR))
    except FileNotFoundError:
        return out
    for show in shows:
        show_path = os.path.join(TV_RW_DIR, show)
        if not os.path.isdir(show_path):
            continue
        series = by_path.get(f"/data/media/tv-shows/{show}")
        episodefiles = await arr_get("sonarr", "episodefile", seriesId=series["id"]) if series else []
        by_full = {ef["path"]: ef for ef in episodefiles}
        # episodefile objects don't carry their own episodeId (confirmed live
        # 2026-08-05) -- only the reverse (episode.episodeFileId) exists, so
        # build that mapping here once per series rather than per-episode.
        episodes = await arr_get("sonarr", "episode", seriesId=series["id"]) if series else []
        ef_to_episode_id = {e["episodeFileId"]: e["id"] for e in episodes if e.get("episodeFileId")}

        seasons: dict[int, list[str]] = {}
        for d in os.listdir(show_path):
            dp = os.path.join(show_path, d)
            if os.path.isdir(dp) and _season_num(d) is not None:
                seasons.setdefault(_season_num(d), []).append(d)

        for sn, dirs in seasons.items():
            eps: dict[tuple[int, int], dict[str, list[str]]] = {}
            for d in dirs:
                dp = os.path.join(show_path, d)
                try:
                    files = os.listdir(dp)
                except OSError:
                    continue
                for f in files:
                    key = _ep_key(f)
                    if not key:
                        continue
                    ext = os.path.splitext(f)[1].lower()
                    kind = "strm" if ext == ".strm" else ("vid" if ext in VIDEXT else None)
                    if kind:
                        eps.setdefault(key, {}).setdefault(kind, []).append(os.path.join(dp, f))
            for (se, ep), kinds in eps.items():
                if "strm" not in kinds or "vid" not in kinds:
                    continue
                for vid_path in kinds["vid"]:
                    container_path = "/data/media/tv-shows/" + os.path.relpath(vid_path, TV_RW_DIR)
                    ef = by_full.get(container_path)
                    size = ef.get("size", 0) if ef else (os.path.getsize(vid_path) if os.path.exists(vid_path) else 0)
                    out.append({
                        "show": show, "season": se, "episode": ep,
                        "strm_path": kinds["strm"][0],
                        "download_path": vid_path,
                        "episodefile_id": ef["id"] if ef else None,
                        "episode_id": ef_to_episode_id.get(ef["id"]) if ef else None,
                        "size_bytes": size,
                        "resolvable": True,
                        "poster_url": _extract_poster(series.get("images")) if series else None,
                        "note": None if (series and ef)
                                else "no Sonarr record for this file — \"keep stream\" will remove it directly from disk instead of through Sonarr",
                    })
    return out


async def movie_duplicates() -> list[dict]:
    all_movies = await arr_get("radarr", "movie")
    by_path = {m["path"]: m for m in all_movies}
    try:
        movies_dirs = {norm(d): d for d in os.listdir(MOVIES_RW_DIR) if os.path.isdir(os.path.join(MOVIES_RW_DIR, d))}
        vod_dirs = {norm(d): d for d in os.listdir(VOD_MOVIES_RW_DIR) if os.path.isdir(os.path.join(VOD_MOVIES_RW_DIR, d))}
    except FileNotFoundError:
        return []
    out = []
    for key in sorted(set(movies_dirs) & set(vod_dirs)):
        movie_folder, vod_folder = movies_dirs[key], vod_dirs[key]
        movie_path = os.path.join(MOVIES_RW_DIR, movie_folder)
        vod_path = os.path.join(VOD_MOVIES_RW_DIR, vod_folder)
        try:
            has_video = any(os.path.splitext(f)[1].lower() in VIDEXT for f in os.listdir(movie_path))
        except OSError:
            has_video = False
        if not has_video:
            continue
        strm_files = [f for f in os.listdir(vod_path) if f.lower().endswith(".strm")]
        if not strm_files:
            continue
        movie = by_path.get(f"/data/media/movies/{movie_folder}")
        movie_file = movie.get("movieFile") if movie else None
        size = movie_file.get("size", 0) if movie_file else sum(
            os.path.getsize(os.path.join(movie_path, f)) for f in os.listdir(movie_path)
            if os.path.splitext(f)[1].lower() in VIDEXT
        )
        out.append({
            "title": movie_folder,
            "strm_path": os.path.join(vod_path, strm_files[0]),
            "download_path": movie_path,
            "moviefile_id": movie_file["id"] if movie_file else None,
            "movie_id": movie["id"] if movie else None,
            "size_bytes": size,
            "resolvable": True,
            "poster_url": _extract_poster(movie.get("images")) if movie else None,
            "note": None if movie_file
                    else "no Radarr record for this file — \"keep stream\" will remove it directly from disk instead of through Radarr",
        })

    seen_download_paths = {os.path.normpath(o["download_path"]) for o in out}
    for pair in _tentacle_movie_dup_pairs():
        download_path = pair["download_path"]
        if os.path.normpath(download_path) in seen_download_paths:
            continue
        movie_folder = os.path.basename(download_path)
        movie = by_path.get(f"/data/media/movies/{movie_folder}")
        movie_file = movie.get("movieFile") if movie else None
        try:
            size = movie_file.get("size", 0) if movie_file else sum(
                os.path.getsize(os.path.join(download_path, f)) for f in os.listdir(download_path)
                if os.path.splitext(f)[1].lower() in VIDEXT
            )
        except OSError:
            size = 0
        out.append({
            "title": movie_folder,
            "strm_path": pair["strm_path"],
            "download_path": download_path,
            "moviefile_id": movie_file["id"] if movie_file else None,
            "movie_id": movie["id"] if movie else None,
            "size_bytes": size,
            "resolvable": True,
            "poster_url": _extract_poster(movie.get("images")) if movie else None,
            "note": None if movie_file
                    else "no Radarr record for this file — \"keep stream\" will remove it directly from disk instead of through Radarr",
            "via_tentacle": True,
        })
        seen_download_paths.add(os.path.normpath(download_path))
    return out


def _validate_simple_name(name: str) -> str:
    """A folder name must be exactly one path segment. add_orphan_movie/_series build
    a new Radarr/Sonarr library path directly from this client-supplied string with
    no other check -- reject anything that could traverse outside the intended
    movies/tv-shows root (a leading "..", an embedded "/", etc)."""
    if not name or name in (".", "..") or "/" in name or "\\" in name or name.startswith(".."):
        raise ValueError(f"invalid folder name: {name!r}")
    return name


def _confine_to(path: str, base_dir: str) -> str:
    """Resolve path and verify it's genuinely inside base_dir -- raises ValueError
    otherwise. These duplicate-resolve/quarantine functions accept strm_path/
    download_path straight from the request body with no other cross-check against
    what the app itself last reported for these items, so this is the one guard
    standing between a crafted request and moving an arbitrary file the app can
    reach. Symlink- and ../-safe: os.path.realpath resolves both before comparing."""
    real_base = os.path.realpath(base_dir)
    real_path = os.path.realpath(path)
    if real_path != real_base and not real_path.startswith(real_base + os.sep):
        raise ValueError(f"path is outside the allowed directory: {path!r}")
    return real_path


def _quarantine_strm(strm_path: str, base_dir: str, subdir: str) -> str:
    if not strm_path or not os.path.exists(strm_path):
        raise ValueError("stream file no longer exists on disk")
    real_path = _confine_to(strm_path, base_dir)
    rel = os.path.relpath(real_path, base_dir)
    dest = _confine_to(os.path.join(STRM_QUARANTINE_DIR, subdir, rel), STRM_QUARANTINE_DIR)
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    shutil.move(real_path, dest)
    return dest


def _quarantine_orphan(path: str, base_dir: str, subdir: str) -> str:
    """Same reversible move-aside as _quarantine_strm, for a download that has
    no Radarr/Sonarr record to delete it through — used only when the arr app
    genuinely has no file record for this item (verified before falling back
    here, never guessed)."""
    if not path or not os.path.exists(path):
        raise ValueError("download no longer exists on disk")
    real_path = _confine_to(path, base_dir)
    rel = os.path.relpath(real_path, base_dir)
    dest = _confine_to(os.path.join(STRM_QUARANTINE_DIR, subdir, rel), STRM_QUARANTINE_DIR)
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    shutil.move(real_path, dest)
    return dest


async def resolve_tv_duplicate(action: str, strm_path: str | None, episodefile_id: int | None,
                                download_path: str | None = None) -> str:
    if action == "keep_strm":
        if episodefile_id:
            # Fetch the episode BEFORE deleting the file — Sonarr has no reliable
            # "stop wanting this back" behavior on its own (same confirmed gap as
            # Radarr: the file being gone doesn't mean Sonarr stops treating it as
            # missing). Without this, "Search for missing content" would re-grab
            # a download we just deliberately routed to the stream, recreating
            # the exact duplicate this action was meant to resolve.
            eps = await arr_get("sonarr", "episode", episodeFileId=episodefile_id)
            episode_id = eps[0]["id"] if eps else None
            await arr_delete("sonarr", f"episodefile/{episodefile_id}")
            if episode_id:
                await arr_put("sonarr", "episode/monitor", {"episodeIds": [episode_id], "monitored": False})
                return "deleted the downloaded episode via Sonarr and unmonitored it, so it won't be re-grabbed (kept the stream)"
            return "deleted the downloaded episode via Sonarr (kept the stream) — couldn't find the episode record to unmonitor it"
        dest = _quarantine_orphan(download_path, TV_RW_DIR, "tv-orphan-downloads")
        return f"Sonarr had no record of this file, so it was moved aside directly (kept the stream) -> {dest}"
    if action == "keep_download":
        dest = _quarantine_strm(strm_path, TV_RW_DIR, "tv")
        return f"moved the stream file aside (kept the download) -> {dest}"
    raise ValueError(f"unknown action {action!r}")


async def resolve_movie_duplicate(action: str, strm_path: str | None, moviefile_id: int | None,
                                   download_path: str | None = None) -> str:
    if action == "keep_strm":
        if moviefile_id:
            # Same reasoning as the TV branch above — fetch the movie id from
            # the moviefile record before deleting, then unmonitor so Radarr's
            # "Search for missing content" can't re-grab it and recreate the
            # duplicate.
            #
            # A 404 here (found live, 2026-07-31) means the automatic dedupe
            # sweep already resolved this exact duplicate in the ~30 minutes
            # since the dashboard's cached list was built — it deletes the
            # moviefile AND unmonitors in the same pass, so there's nothing
            # left to do. That's the desired end state already reached, not
            # a failure; arr_get has no built-in 404 tolerance the way
            # arr_delete does, so it has to be handled explicitly right here.
            try:
                mf = await arr_get("radarr", f"moviefile/{moviefile_id}")
            except httpx.HTTPStatusError as e:
                if e.response.status_code == 404:
                    return "already resolved — the automatic stream/download sweep got to this one first (kept the stream)"
                raise
            movie_id = mf.get("movieId") if mf else None
            await arr_delete("radarr", f"moviefile/{moviefile_id}")
            # Radarr deletes the file but doesn't reliably clean up the now-empty
            # movies/<title> folder itself — do it here so a resolved duplicate
            # doesn't leave an empty folder behind for someone to notice later.
            if download_path and os.path.isdir(download_path):
                try:
                    if not os.listdir(download_path):
                        os.rmdir(download_path)
                except OSError:
                    pass
            if movie_id:
                await arr_put("radarr", "movie/editor", {"movieIds": [movie_id], "monitored": False})
                return "deleted the downloaded movie via Radarr and unmonitored it, so it won't be re-grabbed (kept the stream)"
            return "deleted the downloaded movie via Radarr (kept the stream) — couldn't find the movie record to unmonitor it"
        dest = _quarantine_orphan(download_path, MOVIES_RW_DIR, "movies-orphan-downloads")
        return f"Radarr had no record of this file, so it was moved aside directly (kept the stream) -> {dest}"
    if action == "keep_download":
        dest = _quarantine_strm(strm_path, VOD_MOVIES_RW_DIR, "movies")
        return f"moved the stream file aside (kept the download) -> {dest}"
    raise ValueError(f"unknown action {action!r}")


# ---------------------------------------------------------- orphaned content
# Folders with real content (video or strm) but no matching Radarr/Sonarr
# record at all -- the same failure mode "The Outsider (2020)" hit
# (2026-07-31): content fully present and playable, but invisible to Sonarr
# because it was never added, so nothing tracked or protected it, and it
# could never be resolved by the dedupe sweeps either (both require a
# Sonarr/Radarr match to safely act). Detection is automatic; adding to the
# library is not -- title matching is inherently ambiguous (wrong year,
# remakes, near-duplicate titles), so a human confirms the match per item,
# the same interaction pattern already used for duplicate resolution.
_folder_title_re = re.compile(r"^(.*?)\s*\((\d{4})\)\s*$")


def _parse_folder_title(folder: str) -> tuple[str, int | None]:
    # guessit understands real scene/release naming ("Show.Name.2020.1080p.
    # WEB-DL.x264-GROUP") that the old "Title (Year)" regex couldn't parse at
    # all -- it would fall back to treating the whole folder name as the
    # title, with no year, which sank lookup accuracy for anything that
    # wasn't already in Radarr/Sonarr's own folder convention. guessit is a
    # strict superset here: "Title (Year)" still parses the same way, so the
    # regex stays only as a fallback for whatever guessit can't handle.
    info = guessit.guessit(folder)
    title = info.get("title")
    year = info.get("year")
    if title:
        return str(title).strip(), int(year) if year else None
    m = _folder_title_re.match(folder)
    if m:
        return m.group(1).strip(), int(m.group(2))
    return folder.strip(), None


async def _probe_runtime_minutes(path: str) -> float | None:
    """Real duration (minutes) of the largest video file under path, via
    ffprobe -- an actual content-level signal, not just a filename guess.
    Returns None (never a false mismatch) if there's no video file or ffprobe
    fails; callers must treat None as 'unverified', not as 'wrong'."""
    def find_video() -> str | None:
        if os.path.isfile(path):
            return path
        best, best_size = None, -1
        for _root, _dirs, files in os.walk(path):
            for f in files:
                if os.path.splitext(f)[1].lower() not in VIDEXT:
                    continue
                fp = os.path.join(_root, f)
                try:
                    size = os.path.getsize(fp)
                except OSError:
                    continue
                if size > best_size:
                    best, best_size = fp, size
        return best

    video = await asyncio.to_thread(find_video)
    if not video:
        return None
    try:
        proc = await asyncio.create_subprocess_exec(
            "ffprobe", "-v", "error", "-show_entries", "format=duration",
            "-of", "default=noprint_wrappers=1:nokey=1", video,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL,
        )
        out, _ = await proc.communicate()
        return float(out.decode().strip()) / 60
    except (OSError, ValueError):
        return None


def _runtime_matches(probed_minutes: float | None, expected_minutes: int | None) -> bool | None:
    """None = couldn't check either side (unverified, not a mismatch). A
    generous +/-20% (min 8 min) tolerance absorbs intro/outro cuts, extended
    editions, and Sonarr's per-series runtime being a typical-episode
    average rather than an exact per-file number."""
    if not probed_minutes or not expected_minutes:
        return None
    tolerance = max(8.0, expected_minutes * 0.20)
    return abs(probed_minutes - expected_minutes) <= tolerance


async def _lookup_suggestion(app: str, folder: str) -> dict | None:
    title, year = _parse_folder_title(folder)
    term = f"{title} {year}" if year else title
    path = "movie/lookup" if app == "radarr" else "series/lookup"
    id_field = "tmdbId" if app == "radarr" else "tvdbId"
    try:
        results = await arr_get(app, path, term=term)
    except Exception:
        return None
    if not results:
        return None
    candidates = results
    if year:
        exact = [r for r in results if r.get("year") == year]
        if len(exact) == 1:
            candidates = exact
    r = candidates[0]
    poster_url = next(
        (img.get("remoteUrl") for img in (r.get("images") or []) if img.get("coverType") == "poster" and img.get("remoteUrl")),
        None,
    )
    return {
        "title": r["title"],
        "year": r.get("year"),
        "id_field": id_field,
        "id": r.get(id_field),
        "confident": len(candidates) == 1,
        "expected_runtime_minutes": r.get("runtime"),
        "overview": r.get("overview"),
        "poster_url": poster_url,
    }


def _confidence(suggestion: dict | None) -> str:
    """'high' is the only tier auto-apply is allowed to act on -- title/year
    matched to exactly one candidate AND the file's real, ffprobe-measured
    runtime actually matches that candidate's known runtime. A runtime
    mismatch is a stronger, more literal signal than a fuzzy title match, so
    it overrides 'confident' downward rather than being ignored."""
    if not suggestion:
        return "none"
    verified = suggestion.get("runtime_verified")
    if verified is False:
        return "low"
    if suggestion["confident"] and verified is True:
        return "high"
    if suggestion["confident"] or verified is True:
        return "medium"
    return "low"


async def _has_real_video(path: str, recursive: bool = False) -> bool:
    """Deliberately video files only, never .strm. The tv-shows/movies
    folders hold a huge deliberately-untracked IPTV catalog (Tentacle
    indexes far more than what's actually added to Sonarr/Radarr) -- a
    .strm-only folder with no Radarr/Sonarr record is completely normal,
    not a problem. A REAL downloaded video file only gets there via an
    actual download event; sitting untracked is the genuinely suspicious
    combination, matching how "The Outsider (2020)" looked before its real
    file was found and quarantined."""
    def check():
        if not recursive:
            try:
                return any(os.path.splitext(f)[1].lower() in VIDEXT for f in os.listdir(path))
            except OSError:
                return False
        for _root, _dirs, files in os.walk(path):
            if any(os.path.splitext(f)[1].lower() in VIDEXT for f in files):
                return True
        return False
    return await asyncio.to_thread(check)


async def orphaned_content() -> dict:
    # Belt-and-suspenders cap on top of the real-video-file filter above --
    # if something unexpected still produces a large candidate list (a
    # filter regression, a bulk-download event), this keeps the endpoint
    # fast and keeps a bug from turning into hundreds of outbound lookup
    # calls hammering Radarr/Sonarr, instead of silently doing that again.
    MAX_LOOKUPS = 20

    # "movies"/"tv" are only genuine add-to-library candidates -- content
    # with no tracked record anywhere. Old-format duplicate folders (see
    # _duplicate_of) are a separate, much larger, separate-cleanup-project
    # finding (87 movies / 12 TV as of 2026-07-31): no "add" action applies
    # to them, so they're summarized as a count only, not itemized here,
    # to keep this section focused on what it can actually act on.
    out = {"movies": [], "tv": [], "truncated": False, "duplicate_leftovers": {"movies": 0, "tv": 0}}

    def _duplicate_of(folder: str, tracked_titles_norm: dict[str, str]) -> str | None:
        # Old-convention folders (pre-dating this Sonarr/Radarr-managed setup,
        # or a manual drop) commonly keep the raw release-name structure --
        # "Family Guy - Season 7", "Breaking Bad" with no year -- while the
        # real, actively-managed copy lives under Sonarr/Radarr's own
        # "Title (Year)" folder elsewhere. Those aren't orphans that need
        # adding, they're redundant leftovers duplicating already-tracked
        # content; offering an "add to library" button on them would create
        # a second, wrong-path entry instead of surfacing the real problem.
        nf = norm(folder)
        for title_norm, title in tracked_titles_norm.items():
            # Length guard: short/generic titles (e.g. a show literally
            # called "24") would otherwise false-positive against any
            # unrelated folder that happens to start with the same word
            # (e.g. "24 Hours in Police Custody"). This is a suggestion
            # a human reviews, not an automatic action, so it only needs
            # to avoid the worst, cheapest-to-prevent false positives.
            if len(title_norm) >= 4 and nf.startswith(title_norm):
                return title
        return None

    all_movies = await arr_get("radarr", "movie")
    movie_paths = {m["path"] for m in all_movies}
    movie_titles_norm = {norm(m["title"]): m["title"] for m in all_movies}
    tracked_tmdb_ids = {m["tmdbId"] for m in all_movies if m.get("tmdbId")}
    try:
        movie_dirs = sorted(d for d in os.listdir(MOVIES_RW_DIR) if os.path.isdir(os.path.join(MOVIES_RW_DIR, d)))
    except FileNotFoundError:
        movie_dirs = []
    movie_candidates = []
    for d in movie_dirs:
        if f"/data/media/movies/{d}" in movie_paths:
            continue
        if not await _has_real_video(os.path.join(MOVIES_RW_DIR, d)):
            continue
        if _duplicate_of(d, movie_titles_norm):
            out["duplicate_leftovers"]["movies"] += 1
            continue
        movie_candidates.append(d)

    all_series = await arr_get("sonarr", "series")
    series_paths = {s["path"] for s in all_series}
    series_titles_norm = {norm(s["title"]): s["title"] for s in all_series}
    tracked_tvdb_ids = {s["tvdbId"] for s in all_series if s.get("tvdbId")}
    try:
        tv_dirs = sorted(d for d in os.listdir(TV_RW_DIR) if os.path.isdir(os.path.join(TV_RW_DIR, d)))
    except FileNotFoundError:
        tv_dirs = []
    tv_candidates = []
    for d in tv_dirs:
        if f"/data/media/tv-shows/{d}" in series_paths:
            continue
        if not await _has_real_video(os.path.join(TV_RW_DIR, d), recursive=True):
            continue
        if _duplicate_of(d, series_titles_norm):
            out["duplicate_leftovers"]["tv"] += 1
            continue
        tv_candidates.append(d)

    # Each list is sliced to MAX_LOOKUPS independently below, so truncation
    # must be judged the same way -- checking the combined count instead (as
    # this used to) fires false positives whenever movies+tv together exceed
    # 20 but neither list actually does, telling the user "more to see" when
    # nothing was really cut.
    out["truncated"] = len(movie_candidates) > MAX_LOOKUPS or len(tv_candidates) > MAX_LOOKUPS

    async def _build(d: str, app: str, base_dir: str, recursive: bool, tracked_ids: set) -> dict | None:
        suggestion = await _lookup_suggestion(app, d)
        if suggestion:
            # The folder itself is untracked (no Radarr/Sonarr path points at
            # it) and its name didn't match _duplicate_of()'s title-prefix
            # heuristic, but the title/year lookup can still resolve to a
            # TMDB/TVDB id Radarr/Sonarr already has under a DIFFERENT folder
            # name or path -- e.g. "Bill and Ted's Excellent Adventure (1989)
            # [1080p]" vs the tracked "Bill & Ted's Excellent Adventure"
            # (found live: Radarr rejected the add with "This movie has
            # already been added"). Checking the id directly catches what
            # the naive title-string check misses, before an add is ever
            # attempted instead of after it fails.
            if suggestion["id"] in tracked_ids:
                return None
            probed = await _probe_runtime_minutes(os.path.join(base_dir, d))
            suggestion["runtime_verified"] = _runtime_matches(probed, suggestion.get("expected_runtime_minutes"))
            suggestion["confidence"] = _confidence(suggestion)
        return {"folder": d, "suggestion": suggestion}

    for d in movie_candidates[:MAX_LOOKUPS]:
        built = await _build(d, "radarr", MOVIES_RW_DIR, recursive=False, tracked_ids=tracked_tmdb_ids)
        if built is None:
            out["duplicate_leftovers"]["movies"] += 1
        else:
            out["movies"].append(built)
    for d in tv_candidates[:MAX_LOOKUPS]:
        built = await _build(d, "sonarr", TV_RW_DIR, recursive=True, tracked_ids=tracked_tvdb_ids)
        if built is None:
            out["duplicate_leftovers"]["tv"] += 1
        else:
            out["tv"].append(built)

    return out


async def auto_apply_orphans() -> dict:
    """The automatic half of Untracked Content -- only ever acts on
    confidence == 'high' (title+year unique match AND ffprobe-verified
    runtime). Everything else is left exactly as before: sitting in the
    manual review list for a human to confirm, same as the app already did
    for every item until now."""
    settings = read_settings()
    if not settings.get("orphan_auto_apply_enabled"):
        return {"applied": [], "reason": "disabled"}

    data = await orphaned_content()
    applied = []
    for kind, items, add_fn in (
        ("movie", data["movies"], add_orphan_movie),
        ("tv", data["tv"], add_orphan_series),
    ):
        for it in items:
            s = it.get("suggestion")
            if not s or s.get("confidence") != "high":
                continue
            try:
                detail = await add_fn(it["folder"], s["id"])
                log_deletion(kind=f"{kind}-auto-add", name=it["folder"], size_bytes=0,
                             reason="auto", detail=detail)
                applied.append({"kind": kind, "folder": it["folder"], "detail": detail})
            except Exception as e:
                log.warning("auto-add failed for %s: %s", it["folder"], e)
    if applied:
        cache_clear("orphans")
        cache_clear("movies")
        cache_clear("shows")
    return {"applied": applied}


async def check_orphans_and_maybe_apply() -> dict:
    """The manual "Check for untracked content" button's actual entry point.
    Runs one scan (orphaned_content()); if auto-apply is on, high-confidence
    matches are added immediately in the same request instead of just being
    displayed pre-checked for a human to also click "Add" on -- that
    redundant extra click was the whole point of turning auto-apply on in
    the first place. Everything else still lands in the review list exactly
    as before. Deliberately duplicates auto_apply_orphans()'s small apply
    loop rather than calling it (which would re-run orphaned_content() a
    second time -- expensive, since it's a real TMDB/TVDB lookup + ffprobe
    pass per item) so a manual check only ever does one scan."""
    settings = read_settings()
    data = await orphaned_content()
    if not settings.get("orphan_auto_apply_enabled"):
        return {**data, "applied": []}

    applied = []
    remaining = {"movies": [], "tv": []}
    for kind, items, add_fn, bucket_key in (
        ("movie", data["movies"], add_orphan_movie, "movies"),
        ("tv", data["tv"], add_orphan_series, "tv"),
    ):
        for it in items:
            s = it.get("suggestion")
            if s and s.get("confidence") == "high":
                try:
                    detail = await add_fn(it["folder"], s["id"])
                    log_deletion(kind=f"{kind}-auto-add", name=it["folder"], size_bytes=0,
                                 reason="auto", detail=detail)
                    applied.append({"kind": kind, "folder": it["folder"], "detail": detail})
                    continue
                except Exception as e:
                    log.warning("auto-add failed for %s: %s", it["folder"], e)
                    # fall through: keep it in the review list so the failure is visible
            remaining[bucket_key].append(it)
    if applied:
        cache_clear("orphans")
        cache_clear("movies")
        cache_clear("shows")
    return {**data, "movies": remaining["movies"], "tv": remaining["tv"], "applied": applied}


async def bulk_add_orphans(items: list[dict]) -> list[dict]:
    """items: [{kind, folder, id}, ...] -- the select-all/bulk path for the
    manual review list, reusing the exact same per-item add functions as the
    single-item button so behavior can never drift between the two."""
    results = []
    for it in items:
        try:
            if it["kind"] == "movie":
                detail = await add_orphan_movie(it["folder"], it["id"])
            elif it["kind"] == "tv":
                detail = await add_orphan_series(it["folder"], it["id"])
            else:
                raise ValueError(f"unknown kind {it['kind']!r}")
            results.append({"folder": it["folder"], "ok": True, "detail": detail})
        except Exception as e:
            results.append({"folder": it["folder"], "ok": False, "error": str(e)})
    cache_clear("orphans")
    cache_clear("movies")
    cache_clear("shows")
    return results


async def add_orphan_movie(folder: str, tmdb_id: int) -> str:
    folder = _validate_simple_name(folder)
    lookup = await arr_get("radarr", "movie/lookup", term=f"tmdb:{tmdb_id}")
    if not lookup:
        raise ValueError("could not look up that TMDB id")
    match = lookup[0]
    body = {
        "title": match["title"],
        "tmdbId": tmdb_id,
        "titleSlug": match["titleSlug"],
        "images": match.get("images", []),
        "qualityProfileId": 1,
        "path": f"/data/media/movies/{folder}",
        "rootFolderPath": "/data/media/movies",
        "monitored": True,
        "addOptions": {"searchForMovie": False},
    }
    result = await arr_post("radarr", "movie", body)
    await arr_post("radarr", "command", {"name": "RescanMovie", "movieId": result["id"]})
    return f"added '{match['title']}' to Radarr and rescanned — existing files recognized"


async def add_orphan_series(folder: str, tvdb_id: int) -> str:
    folder = _validate_simple_name(folder)
    lookup = await arr_get("sonarr", "series/lookup", term=f"tvdb:{tvdb_id}")
    if not lookup:
        raise ValueError("could not look up that TVDB id")
    match = lookup[0]
    body = {
        "title": match["title"],
        "tvdbId": tvdb_id,
        "titleSlug": match["titleSlug"],
        "images": match.get("images", []),
        "qualityProfileId": 1,
        "path": f"/data/media/tv-shows/{folder}",
        "rootFolderPath": "/data/media/tv-shows",
        "monitored": True,
        "seasonFolder": True,
        "seasons": match["seasons"],
        "addOptions": {"searchForMissingEpisodes": False, "monitor": "existing"},
    }
    result = await arr_post("sonarr", "series", body)
    await arr_post("sonarr", "command", {"name": "RescanSeries", "seriesId": result["id"]})
    return f"added '{match['title']}' to Sonarr and rescanned — existing files recognized"
