"""Media Dashboard — friendly control panel for Recyclarr sizes + Janitorr
cleanup thresholds, with per-item expiry countdowns for movies, TV seasons and
DVR recordings. Runs on CT100 next to the rest of the stack."""
from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import sqlite3

import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, Response
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

import iptv_backup
import services as svc

log = logging.getLogger("media-dashboard")
logging.basicConfig(level=logging.INFO)
# httpx logs one INFO line per outbound request; a single dedupe sweep makes
# hundreds of Sonarr/Radarr calls every 30 minutes, which measured out to
# ~1.5 MB/day of docker log growth with no rotation configured (json-file
# driver keeps everything until the container is recreated). The compose file
# now also caps log size, but the noise itself drowns the log lines that
# actually matter, so keep httpx at WARNING either way.
logging.getLogger("httpx").setLevel(logging.WARNING)

RECORDINGS_CAP_CHECK_INTERVAL_S = 900   # 15 min — the size cap is a background safety net, not time-critical
ORPHAN_AUTO_APPLY_INTERVAL_S = 21600     # 6 h — a folder scan + arr lookups; no need to run more often
MISSING_SEARCH_AUTO_INTERVAL_S = 3600    # 1 h wake-up, but auto_missing_search_next() itself enforces the
                                          # real per-show 24h cooldown (state persisted in settings.json), so
                                          # most wake-ups are a cheap no-op rather than a real trigger
DEDUPE_STRM_CHECK_INTERVAL_S = 300       # 5 min wake-up; run_dedupe_strm_sweep() enforces the real
                                          # user-configured interval (default 30 min, same as the
                                          # host-cron schedule this replaced), so most wake-ups are a
                                          # cheap no-op rather than a real sweep


async def _recordings_cap_loop():
    while True:
        await asyncio.sleep(RECORDINGS_CAP_CHECK_INTERVAL_S)
        try:
            result = await svc.enforce_recordings_cap()
            if result["deleted"]:
                log.info("recordings space-cap sweep deleted: %s", result["deleted"])
                svc.cache_clear("recordings")
        except Exception:
            log.exception("recordings space-cap sweep failed")


async def _orphan_auto_apply_loop():
    while True:
        await asyncio.sleep(ORPHAN_AUTO_APPLY_INTERVAL_S)
        try:
            result = await svc.auto_apply_orphans()
            if result["applied"]:
                log.info("orphan auto-apply added: %s", [a["folder"] for a in result["applied"]])
        except Exception:
            log.exception("orphan auto-apply sweep failed")


TV_OWNERSHIP_CHECK_INTERVAL_S = 21600  # 6 h -- a rare race condition (found live 2026-08-06 on
                                        # "Silo (2023)" Season 03: Tentacle's VOD sync can win the
                                        # race to create a hybrid show's new season folder before
                                        # Sonarr does, leaving it root-owned and unwritable to
                                        # Sonarr), not time-critical to catch within minutes


async def _tv_ownership_loop():
    while True:
        await asyncio.sleep(TV_OWNERSHIP_CHECK_INTERVAL_S)
        try:
            result = await asyncio.to_thread(svc.normalize_tv_season_ownership)
            if result["fixed"]:
                log.info("tv-ownership sweep fixed: %s", result["fixed"])
        except Exception:
            log.exception("tv-ownership sweep failed")


async def _missing_search_auto_loop():
    while True:
        await asyncio.sleep(MISSING_SEARCH_AUTO_INTERVAL_S)
        try:
            result = await svc.auto_missing_search_next()
            if result["triggered"]:
                log.info("auto missing-search triggered for %s", result.get("series_title"))
        except Exception:
            log.exception("auto missing-search failed")


DOWNLOAD_STUCK_CHECK_INTERVAL_S = 300  # 5 min -- matches the stall threshold's own granularity;
                                        # checking more often can't detect a stall any faster since
                                        # the threshold itself is a wall-clock duration, not a tick count


async def _download_stuck_check_loop():
    while True:
        await asyncio.sleep(DOWNLOAD_STUCK_CHECK_INTERVAL_S)
        try:
            result = await svc.check_and_fix_stuck_downloads()
            if result["fixed"]:
                log.info("download auto-fix: %s", [f.get("title") for f in result["fixed"]])
        except Exception:
            log.exception("download stuck-check sweep failed")
        try:
            result = await svc.cleanup_blocked_imports()
            if result["removed"]:
                log.info("download blocked-import cleanup: %s", [f.get("title") for f in result["removed"]])
        except Exception:
            log.exception("download blocked-import cleanup failed")


async def _dedupe_strm_loop():
    while True:
        await asyncio.sleep(DEDUPE_STRM_CHECK_INTERVAL_S)
        for kind in ("tv", "movies"):
            try:
                result = await svc.run_dedupe_strm_sweep(kind)
                if not result["skipped"] and any(v for k, v in result["stats"].items() if k != "errors"):
                    log.info("dedupe-strm %s sweep: %s", kind, result["stats"])
            except Exception:
                log.exception("dedupe-strm %s sweep failed", kind)


IPTV_BACKUP_SNAPSHOT_INTERVAL_S = 86400  # daily -- a snapshot must always exist before the user
                                          # needs one, since the whole point is not having to
                                          # remember to click it right before touching Tentacle


IPTV_BACKUP_SNAPSHOT_MIN_AGE_S = 72000   # 20 h -- "roughly daily": young enough that a snapshot
                                          # still lands every day, old enough that an app
                                          # restart/redeploy doesn't add a redundant one (restart
                                          # churn was eating the 14-snapshot history: six same-day
                                          # snapshots observed after one afternoon of deploys)


async def _iptv_backup_snapshot_loop():
    while True:
        try:
            # to_thread: both helpers are 100% blocking (sqlite reads + file
            # I/O). Measured fast today (~3 ms), but sqlite's busy_timeout
            # means a Tentacle sync holding the DB could legally stall the
            # call for up to 5 s -- that wait belongs on a worker thread,
            # not the event loop (same standard as every other loop here).
            age = await asyncio.to_thread(iptv_backup.latest_snapshot_age_seconds)
            if age is not None and age < IPTV_BACKUP_SNAPSHOT_MIN_AGE_S:
                log.info("iptv-backup: newest snapshot is %.1f h old — skipping (daily cadence)", age / 3600)
            else:
                snap = await asyncio.to_thread(iptv_backup.take_snapshot)
                log.info("iptv-backup: daily snapshot taken (%d provider(s))", len(snap["providers"]))
        except Exception:
            log.exception("iptv-backup: daily snapshot failed")
        await asyncio.sleep(IPTV_BACKUP_SNAPSHOT_INTERVAL_S)


@contextlib.asynccontextmanager
async def lifespan(app: FastAPI):
    # A repair status stuck on "running" at startup is always stale (the repair
    # only ever runs inside this process) -- clear it, or it would 409-block
    # every future repair and leave the UI polling a frozen progress bar.
    try:
        iptv_backup.mark_repair_interrupted()
    except Exception:
        log.exception("could not check/clear stale repair status")
    tasks = [
        asyncio.create_task(_recordings_cap_loop()),
        asyncio.create_task(_orphan_auto_apply_loop()),
        asyncio.create_task(_missing_search_auto_loop()),
        asyncio.create_task(_download_stuck_check_loop()),
        asyncio.create_task(_dedupe_strm_loop()),
        asyncio.create_task(_iptv_backup_snapshot_loop()),
        asyncio.create_task(_tv_ownership_loop()),
    ]
    yield
    for task in tasks:
        task.cancel()
    for task in tasks:
        with contextlib.suppress(asyncio.CancelledError):
            await task


app = FastAPI(title="Media Dashboard", lifespan=lifespan)

# Lets the Jellyfin-web injection script (recording-dates overlay) read the
# on/off flag across origins — read-only, no sensitive data in this response.
app.add_middleware(
    CORSMiddleware,
    allow_origins=[os.getenv("JELLYFIN_PUBLIC_URL", "https://jellyfin.robmilne.ca")],
    allow_methods=["GET"],
    allow_headers=["*"],
)


@app.exception_handler(RecursionError)
async def recursion_error_handler(request: Request, exc: RecursionError):
    # Confirmed live (2026-08-06): a tiny (~4 KB) pathologically deep-nested
    # JSON body (thousands of levels of nested arrays where a plain dict/list
    # field was expected) makes pydantic correctly reject it -- but FastAPI's
    # OWN default validation-error handler then recurses while formatting the
    # error message (jsonable_encoder walking the same nested structure to
    # describe where the mismatch is), hitting Python's recursion limit
    # itself and crashing with an unhandled 500 before the request ever
    # reaches application code. Affects every endpoint with a dict/list
    # pydantic field, not any one route, so the fix has to be global rather
    # than a per-endpoint try/except. Registered here as a first line of
    # defense for a RecursionError raised directly from route/application
    # code; the middleware below is the one that actually has to catch THIS
    # specific case, since the recursion happens inside FastAPI's own
    # validation-error handler, not in a route -- Starlette doesn't re-dispatch
    # a second exception raised BY an exception handler to another handler at
    # the same layer, so this decorator alone doesn't reliably catch it.
    log.warning("recursion-error handler: %s %s -- request body too deeply nested", request.method, request.url.path)
    return JSONResponse(status_code=400, content={"detail": "Request body is too deeply nested."})


async def catch_all_exception_handler(request: Request, exc: Exception):
    # The permanent version of the fix pattern used 15+ times across this
    # audit (rounds 3-8): every prior handler above/below exists because a
    # SPECIFIC exception type from a SPECIFIC I/O call site was found, one at
    # a time, via live testing (httpx errors, sqlite errors, JSON decode
    # errors, YAML/config parse errors, ...). Standard FastAPI/Starlette
    # practice (confirmed via research 2026-08-06) is to also register a
    # catch-all for whatever ISN'T covered by a specific handler -- so that
    # discovering the *next* uncaught exception type from the *next* I/O call
    # site is no longer necessary: this closes the entire bug class
    # permanently, for exception types that don't exist in this codebase yet,
    # not just the ones already found. Deliberately generic in what it tells
    # the client (never leak internals/stack traces over the network) while
    # logging the real exception with a full traceback server-side via
    # log.exception, so it's still fully diagnosable from the logs.
    log.exception("unhandled exception: %s %s", request.method, request.url.path)
    return JSONResponse(status_code=500, content={"detail": "An unexpected error occurred. Check the server logs for details."})


app.add_exception_handler(Exception, catch_all_exception_handler)


@app.middleware("http")
async def catch_unhandled_exceptions(request: Request, call_next):
    # The actual catch for exceptions raised from WITHIN Starlette's own
    # exception-handling machinery, not from route code -- this middleware
    # wraps OUTSIDE that dispatch, so it still sees them (confirmed live
    # 2026-08-06 for RecursionError specifically: the
    # @app.exception_handler(RecursionError) above did NOT catch a
    # RecursionError raised by FastAPI's OWN validation-error formatter; only
    # a middleware sitting outside Starlette's dispatch does). Handles
    # RecursionError with its own precise message first (more useful than the
    # generic one below), then falls back to the same permanent catch-all
    # reasoning as catch_all_exception_handler for anything else that
    # similarly slips past every registered handler.
    try:
        return await call_next(request)
    except RecursionError:
        log.warning("recursion-error middleware: %s %s -- request body too deeply nested", request.method, request.url.path)
        return JSONResponse(status_code=400, content={"detail": "Request body is too deeply nested."})
    except Exception:
        log.exception("unhandled exception (middleware-level catch-all): %s %s", request.method, request.url.path)
        return JSONResponse(status_code=500, content={"detail": "An unexpected error occurred. Check the server logs for details."})


async def upstream_error_handler(request: Request, exc: Exception):
    # Confirmed live (2026-08-06, deliberately redirecting RADARR_URL at an
    # unroutable address to test this without touching the real Radarr
    # container): with an upstream (Radarr/Sonarr/Jellyfin/Jellystat)
    # genuinely unreachable, arr_get()/jf_get()/etc. raise a raw httpx
    # exception (ConnectError, TimeoutException, HTTPStatusError) that
    # nothing catches at dozens of call sites across this app -- including
    # missing_content_health(), which /api/overview always calls, meaning a
    # single upstream outage 500'd not just the directly-affected tab but
    # the SPA's own initial page load (loadCore() always fetches
    # /api/overview first). A per-call-site try/except isn't practical given
    # how many places call these helpers unguarded; this is the global
    # backstop, matching the same reasoning as the RecursionError handler
    # above. 502 (Bad Gateway) is the correct status here -- this app is
    # acting as a proxy/aggregator, and the failure is an upstream one, not
    # this app's own.
    #
    # Also registered for json.JSONDecodeError (confirmed live 2026-08-06,
    # same session, via a throwaway container serving 200 OK + an HTML body
    # in place of Radarr): r.json() in arr_get()/jf_get() raises this when an
    # upstream returns a non-JSON 200 -- a real scenario (a reverse proxy or
    # auth wall serving an HTML page, a truncated response), and a
    # completely different exception hierarchy from httpx.HTTPError that the
    # handler below didn't originally cover. Same failure class from the
    # caller's point of view ("the upstream didn't give us what we asked
    # for"), so it shares this handler and message rather than needing its
    # own.
    #
    # Confirmed live (2026-08-06, same session): httpx.ReadTimeout (and some
    # other httpx exception types) have an EMPTY str() -- str(exc) == "" --
    # so without this fallback, both the log line and the user-facing
    # message read as "...or returned an error: " with nothing after the
    # colon, which is worse than useless for diagnosing a real outage: it
    # doesn't even say whether it was a timeout, a refused connection, or a
    # bad response. The exception's own class name is always meaningful
    # (ReadTimeout, ConnectError, HTTPStatusError, JSONDecodeError, ...) even
    # when its message text is blank.
    reason = str(exc) or type(exc).__name__
    log.warning("upstream service error: %s %s -- %s", request.method, request.url.path, reason)
    return JSONResponse(
        status_code=502,
        content={"detail": f"An upstream service (Radarr/Sonarr/Jellyfin/Jellystat) is unreachable or returned an error: {reason}"},
    )


app.add_exception_handler(httpx.HTTPError, upstream_error_handler)
app.add_exception_handler(json.JSONDecodeError, upstream_error_handler)


async def tentacle_db_error_handler(request: Request, exc: sqlite3.OperationalError):
    # Same architectural gap as upstream_error_handler above, found the same
    # way (confirmed live 2026-08-06 by pointing TENTACLE_DB at a nonexistent
    # path and calling the affected functions directly -- never touched the
    # real Tentacle container/DB): several IPTV Backup endpoints
    # (list_providers, restore_preview, strm_repair_scan,
    # strm_repair_verify_sample, and the repair-start lock's own
    # sync_running() check) open the Tentacle DB with no try/except around
    # the connect/query at all, so a Tentacle DB that's briefly unavailable
    # (container restart, bind-mount hiccup) 500s instead of degrading
    # gracefully. A separate handler rather than folding into
    # upstream_error_handler because the wording needs to be accurate --
    # this is a local dependency, not a network service.
    reason = str(exc) or type(exc).__name__
    log.warning("tentacle db error: %s %s -- %s", request.method, request.url.path, reason)
    return JSONResponse(
        status_code=502,
        content={"detail": f"Tentacle's database is unavailable or busy right now: {reason}"},
    )


app.add_exception_handler(sqlite3.OperationalError, tentacle_db_error_handler)


STATIC_DIR = os.path.join(os.path.dirname(__file__), "static")


# ------------------------------------------------------------------- models
class GroupRow(BaseModel):
    key: str
    preferred: float
    max: float


class QualityUpdate(BaseModel):
    app: str  # radarr | sonarr
    groups: list[GroupRow]


class TierUpdate(BaseModel):
    linked: bool = True                 # True = movies & TV seasons share one set of rules
    movie_expiration: dict[int, int]    # {free-% threshold: max age days}
    season_expiration: dict[int, int] | None = None   # only used when linked=False


class RecordingDelete(BaseModel):
    id: str


class RecordingsCapUpdate(BaseModel):
    recordings_cap_enabled: bool
    recordings_cap_gb: float


class OverlayUpdate(BaseModel):
    enabled: bool


class DuplicateItem(BaseModel):
    kind: str          # "tv" | "movie"
    action: str         # "keep_strm" | "keep_download"
    label: str
    size_bytes: int = 0
    strm_path: str | None = None
    download_path: str | None = None
    episodefile_id: int | None = None
    moviefile_id: int | None = None


class DuplicateResolve(BaseModel):
    items: list[DuplicateItem]


class OrphanAdd(BaseModel):
    kind: str    # "movie" | "tv"
    folder: str
    id: int      # tmdbId for movie, tvdbId for tv


class IptvRestoreRequest(BaseModel):
    snapshot: str
    source_provider_id: int
    target_provider_id: int
    include_fuzzy_channels: bool = False


class IptvRepairRequest(BaseModel):
    source_provider_id: int
    target_provider_id: int
    include_diff_creds: bool = False


class OrphanBulkAdd(BaseModel):
    items: list[OrphanAdd]


class OrphanAutoSettings(BaseModel):
    enabled: bool


class MissingAutoSettings(BaseModel):
    enabled: bool


class DedupeIntervalUpdate(BaseModel):
    kind: str
    minutes: int


class DownloadPreferredUpdate(BaseModel):
    show: str
    preferred: bool


class DedupeRun(BaseModel):
    kind: str


class KnownBadClear(BaseModel):
    kind: str
    key: str


class GrabRelease(BaseModel):
    kind: str
    guid: str
    indexer_id: int


class CancelMissingItem(BaseModel):
    kind: str
    id: int


class CancelMissing(BaseModel):
    items: list[CancelMissingItem]


class BulkGrabMissing(BaseModel):
    kind: str
    ids: list[int]


class ResolveDownload(BaseModel):
    app: str
    queue_id: int


class RemoveDownload(BaseModel):
    app: str
    queue_id: int
    title: str
    size_bytes: int = 0
    download_id: str | None = None
    delete_file: bool = True


class ManualImportDownload(BaseModel):
    app: str
    download_id: str
    episode_id: int | None = None
    movie_id: int | None = None


class DownloadsAutoFixSettings(BaseModel):
    enabled: bool


class DownloadsCleanupSettings(BaseModel):
    enabled: bool


class ProtectUpdate(BaseModel):
    app: str
    id: int
    protect: bool


class ProfileUpdate(BaseModel):
    app: str
    id: int
    profile_id: int


# ----------------------------------------------------------------- overview
@app.get("/api/overview")
async def overview():
    disk = svc.disk_stats()
    try:
        jan = svc.read_janitorr()
    except RuntimeError as e:
        # Confirmed live (2026-08-06): read_janitorr() raises RuntimeError
        # for a malformed/corrupted janitorr.yml -- and since this endpoint
        # is the very first thing the SPA loads (loadCore()), an unguarded
        # call here would take down the whole dashboard's initial page load
        # over a problem that's really only Cleanup Rules' concern.
        raise HTTPException(500, str(e))
    tiers = jan["movie_expiration"]
    free = disk["free_pct"]
    applicable = [t for t in sorted(tiers) if free < t]
    active = applicable[0] if applicable else None
    return {
        "disk": disk,
        "janitorr": jan,
        "active_tier": active,
        "active_max_age_days": tiers.get(active) if active else None,
        "status_label": f"<{active}% tier" if active else "Idle",
        "recordings_rules": svc.tvsched_settings(),
        "strm_priority": {**(await svc.strm_priority_status()), "xtream_account": await svc.xtream_account_status()},
        "missing_health": await svc.missing_content_health(),
    }


@app.post("/api/actions/missing-search")
async def missing_search():
    return await svc.trigger_missing_search()


@app.post("/api/actions/missing-search-auto-settings")
async def missing_search_auto_settings(body: MissingAutoSettings):
    svc.write_settings({"missing_search_auto_enabled": body.enabled})
    return {"ok": True}


@app.get("/api/missing/movies")
async def missing_movies():
    return await svc.missing_movies_list()


@app.get("/api/missing/episodes")
async def missing_episodes():
    return await svc.missing_episodes_list()


@app.get("/api/upcoming/movies")
async def upcoming_movies():
    return await svc.upcoming_movies_list()


@app.get("/api/upcoming/shows")
async def upcoming_shows():
    return await svc.upcoming_shows_list()


@app.get("/api/missing/diagnose")
async def missing_diagnose(kind: str, id: int):
    if kind == "movie":
        return await svc.diagnose_missing_movie(id)
    if kind == "episode":
        return await svc.diagnose_missing_episode(id)
    raise HTTPException(400, "kind must be movie or episode")


@app.post("/api/missing/grab")
async def missing_grab(body: GrabRelease):
    app_name = "radarr" if body.kind == "movie" else "sonarr"
    try:
        return await svc.grab_release(app_name, body.guid, body.indexer_id)
    except Exception as e:
        raise HTTPException(400, str(e))


@app.post("/api/missing/cancel")
async def missing_cancel(body: CancelMissing):
    for it in body.items:
        if it.kind not in ("movie", "episode"):
            raise HTTPException(400, "kind must be movie or episode")
    try:
        return await svc.cancel_missing([it.model_dump() for it in body.items])
    except Exception as e:
        raise HTTPException(400, str(e))


@app.post("/api/missing/grab-bulk")
async def missing_grab_bulk(body: BulkGrabMissing):
    if body.kind not in ("movie", "episode"):
        raise HTTPException(400, "kind must be movie or episode")
    return await svc.bulk_grab_anyway(body.kind, body.ids)


# ---------------------------------------------------------------- downloads
@app.get("/api/downloads")
async def downloads():
    return await svc.fetch_downloads()


@app.post("/api/downloads/resolve")
async def downloads_resolve(body: ResolveDownload):
    if body.app not in ("radarr", "sonarr"):
        raise HTTPException(400, "app must be radarr or sonarr")
    try:
        return await svc.resolve_stuck_download_by_id(body.app, body.queue_id)
    except Exception as e:
        raise HTTPException(400, str(e))


@app.post("/api/downloads/auto-fix-settings")
async def downloads_auto_fix_settings(body: DownloadsAutoFixSettings):
    svc.write_settings({"downloads_auto_fix_enabled": body.enabled})
    return {"ok": True}


@app.post("/api/downloads/remove")
async def downloads_remove(body: RemoveDownload):
    if body.app not in ("radarr", "sonarr"):
        raise HTTPException(400, "app must be radarr or sonarr")
    try:
        return await svc.remove_download(
            body.app, body.queue_id, body.title, body.size_bytes, body.download_id, body.delete_file,
        )
    except Exception as e:
        raise HTTPException(400, str(e))


@app.post("/api/downloads/manual-import")
async def downloads_manual_import(body: ManualImportDownload):
    if body.app not in ("radarr", "sonarr"):
        raise HTTPException(400, "app must be radarr or sonarr")
    try:
        return await svc.attempt_manual_import(body.app, body.download_id, body.episode_id, body.movie_id)
    except Exception as e:
        raise HTTPException(400, str(e))


@app.post("/api/downloads/cleanup-settings")
async def downloads_cleanup_settings(body: DownloadsCleanupSettings):
    svc.write_settings({"downloads_auto_cleanup_blocked_enabled": body.enabled})
    return {"ok": True}


# ------------------------------------------------------------------ quality
@app.get("/api/quality")
async def quality():
    out = {}
    for a in ("radarr", "sonarr"):
        try:
            yml = svc.read_recyclarr_qualities(a)
        except RuntimeError as e:
            raise HTTPException(500, str(e))
        live = await svc.arr_quality_definitions(a)
        out[a] = svc.quality_groups_read(a, yml, live)
    return out


@app.post("/api/quality")
async def quality_save(body: QualityUpdate):
    if body.app not in ("radarr", "sonarr"):
        raise HTTPException(400, "app must be radarr or sonarr")
    live = await svc.arr_quality_definitions(body.app)
    try:
        expanded = svc.expand_group_updates(body.app, {g.key: {"preferred": g.preferred, "max": g.max} for g in body.groups})
    except ValueError as e:
        raise HTTPException(400, str(e))
    for name, vals in expanded.items():
        lv = live.get(name)
        if lv is None:
            raise HTTPException(400, f"unknown quality {name!r}")
        lo = lv.get("min") or 0
        if vals["preferred"] < lo:
            raise HTTPException(400, f"{name}: preferred {vals['preferred']} below minimum {lo}")
        if vals["max"] <= vals["preferred"]:
            raise HTTPException(400, f"{name}: max must be above preferred")
    try:
        yml_changed = svc.write_recyclarr_qualities(body.app, expanded)
    except RuntimeError as e:
        raise HTTPException(500, str(e))
    live_changed = await svc.push_arr_quality_definitions(body.app, expanded)
    svc.cache_clear()
    return {"yaml_changed": yml_changed, "live_changed": live_changed}


# ----------------------------------------------------------- janitorr tiers
@app.get("/api/janitorr")
async def janitorr_read():
    try:
        jan = svc.read_janitorr()
    except RuntimeError as e:
        raise HTTPException(500, str(e))
    linked = jan["movie_expiration"] == jan["season_expiration"]
    return {
        **jan,
        "linked": linked,
        "preset": svc.janitorr_preset_match(jan["movie_expiration"]) if linked else None,
        "presets": svc.JANITORR_PRESETS,
    }


@app.post("/api/janitorr")
async def janitorr_save(body: TierUpdate):
    season = body.movie_expiration if body.linked else (body.season_expiration or body.movie_expiration)
    for name, tiers in (("movie", body.movie_expiration), ("TV season", season)):
        if not tiers:
            raise HTTPException(400, f"{name} rules must not be empty")
        for pct, days in tiers.items():
            if not (1 <= pct <= 99):
                raise HTTPException(400, f"{name}: threshold {pct}% out of range")
            if not (1 <= days <= 3650):
                raise HTTPException(400, f"{name}: {days} days out of range")
    try:
        svc.write_janitorr(body.movie_expiration, season)
    except RuntimeError as e:
        raise HTTPException(500, str(e))
    restarted = True
    try:
        await svc.docker_restart("janitorr")
    except Exception as e:  # config is saved either way; surface the restart problem
        log.warning("janitorr restart failed: %s", e)
        restarted = False
    svc.cache_clear()
    return {"saved": True, "janitorr_restarted": restarted}


# ------------------------------------------------------------------ library
@app.get("/api/profiles")
async def profiles():
    out = {}
    for a in ("radarr", "sonarr"):
        cached = svc.cache_get(f"profiles_{a}", 300)
        if cached is None:
            plist = await svc.arr_get(a, "qualityprofile")
            cached = svc.cache_put(
                f"profiles_{a}", [{"id": p["id"], "name": p["name"]} for p in plist]
            )
        out[a] = cached
    return out


@app.get("/api/movies")
async def movies():
    cached = svc.cache_get("movies", 300)
    if cached is not None:
        return cached
    raw, favs, hist, tag_id, jfidx = (
        await svc.arr_get("radarr", "movie"),
        await svc.jellyfin_favorites(),
        await svc.jellystat_history(),
        await svc.keep_tag_id("radarr"),
        await svc.jellyfin_index(),
    )
    items = []
    for m in raw:
        if not m.get("hasFile") or not m.get("movieFile"):
            continue
        added = svc.parse_jf_date(m["movieFile"].get("dateAdded"))
        watched = hist["movies"].get(svc.norm(m["title"]))
        ref = max(x for x in (added, watched) if x) if (added or watched) else None
        fav = m.get("tmdbId") in favs["tmdb"] or svc.norm(m["title"]) in favs["names"]
        jf = jfidx["movies"].get(m.get("tmdbId")) or jfidx["movie_names"].get(svc.norm(m["title"]))
        items.append({
            "id": m["id"],
            "title": m["title"],
            "year": m.get("year"),
            "size_bytes": m.get("sizeOnDisk", 0),
            "profile_id": m.get("qualityProfileId"),
            "keep_tag": tag_id in (m.get("tags") or []),
            "favorite": fav,
            "added": added.isoformat() if added else None,
            "last_watched": watched.isoformat() if watched else None,
            "age_days": round(svc.age_days(ref), 1) if ref else None,
            "poster_url": svc.jellyfin_poster_url(jf["id"], jf["tag"], jf["image_type"]) if jf else None,
            "jellyfin_url": svc.jellyfin_deep_link(jf["id"]) if jf else None,
        })
    return svc.cache_put("movies", {"keep_tag_id": tag_id, "items": items})


@app.get("/api/shows")
async def shows():
    cached = svc.cache_get("shows", 300)
    if cached is not None:
        return cached
    raw, favs, hist, tag_id, jfidx = (
        await svc.arr_get("sonarr", "series"),
        await svc.jellyfin_favorites(),
        await svc.jellystat_history(),
        await svc.keep_tag_id("sonarr"),
        await svc.jellyfin_index(),
    )
    with_files = [s for s in raw if (s.get("statistics") or {}).get("sizeOnDisk", 0) > 0]
    files = await svc.sonarr_episode_files([s["id"] for s in with_files])
    items = []
    for s in with_files:
        seasons: dict[int, dict] = {}
        for f in files.get(s["id"], []):
            path = f.get("path") or ""
            if path.endswith(".strm"):
                continue  # streams are Tentacle's, not Janitorr's problem
            n = f.get("seasonNumber", 0)
            d = svc.parse_jf_date(f.get("dateAdded"))
            sn = seasons.setdefault(n, {"season": n, "size_bytes": 0, "files": 0, "latest": None})
            sn["size_bytes"] += f.get("size", 0)
            sn["files"] += 1
            if d and (sn["latest"] is None or d > sn["latest"]):
                sn["latest"] = d
        if not seasons:
            continue
        watched = hist["series"].get(svc.norm(s["title"]))
        fav = s.get("tvdbId") in favs["tvdb"] or svc.norm(s["title"]) in favs["names"]
        jf = jfidx["series"].get(s.get("tvdbId")) or jfidx["series_names"].get(svc.norm(s["title"]))
        season_rows = []
        for sn in sorted(seasons.values(), key=lambda x: x["season"]):
            ref_candidates = [x for x in (sn["latest"], watched) if x]
            ref = max(ref_candidates) if ref_candidates else None
            season_rows.append({
                "season": sn["season"],
                "size_bytes": sn["size_bytes"],
                "files": sn["files"],
                "added": sn["latest"].isoformat() if sn["latest"] else None,
                "age_days": round(svc.age_days(ref), 1) if ref else None,
            })
        items.append({
            "id": s["id"],
            "title": s["title"],
            "year": s.get("year"),
            "profile_id": s.get("qualityProfileId"),
            "keep_tag": tag_id in (s.get("tags") or []),
            "favorite": fav,
            "last_watched": watched.isoformat() if watched else None,
            "size_bytes": sum(r["size_bytes"] for r in season_rows),
            "seasons": season_rows,
            "poster_url": svc.jellyfin_poster_url(jf["id"], jf["tag"], jf["image_type"]) if jf else None,
            "jellyfin_url": svc.jellyfin_deep_link(jf["id"]) if jf else None,
        })
    return svc.cache_put("shows", {"keep_tag_id": tag_id, "items": items})


@app.get("/api/recordings")
async def recordings():
    cached = svc.cache_get("recordings", 120)
    if cached is not None:
        return cached
    items = await svc.fetch_recordings()
    settings = svc.read_settings()
    total = sum(r["size_bytes"] for r in items)
    cap_bytes = settings["recordings_cap_gb"] * 1e9
    sim = svc.simulate_recordings_cap(items, cap_bytes) if settings["recordings_cap_enabled"] else None
    # Rank within the space-cap deletion order (1 = next to go) regardless of
    # whether the cap is currently exceeded -- lets the UI show "next in
    # line" proactively instead of only once it's already too late to see
    # it coming. None for anything never eligible (favorited/keep-forever).
    order = svc.recordings_deletion_order(items)
    rank_by_id = {r["id"]: i + 1 for i, r in enumerate(order)}
    for r in items:
        r["space_rank"] = rank_by_id.get(r["id"])
    return svc.cache_put("recordings", {
        "rules": svc.tvsched_settings(),
        "items": items,
        "space": {
            "total_bytes": total,
            "cap_enabled": settings["recordings_cap_enabled"],
            "cap_gb": settings["recordings_cap_gb"],
            "cap_bytes": cap_bytes,
            "over_cap": bool(sim and sim["over_bytes"] > 0),
            "free_until_cap_bytes": max(0.0, cap_bytes - total) if settings["recordings_cap_enabled"] else None,
            "next_to_free": sim["to_delete"] if sim else [],
            "deletion_order": order[:5],
        },
    })


@app.post("/api/recordings/delete")
async def delete_recording(body: RecordingDelete):
    items = await svc.fetch_recordings()
    match = next((r for r in items if r["id"] == body.id), None)
    try:
        await svc.jf_delete(body.id)
    except Exception as e:
        # jf_delete already treats a 404 (item genuinely gone) as success --
        # this only fires for a REAL error, e.g. a malformed id. Confirmed
        # live (2026-08-06): Jellyfin returns 400, not 404, for a
        # syntactically-invalid item id, which jf_delete's 404-tolerance
        # doesn't catch -- that raised all the way to an unhandled 500
        # ("Internal Server Error") with no useful message, instead of a
        # normal, catchable error the frontend's existing try/catch already
        # knows how to display.
        raise HTTPException(400, str(e))
    svc.log_deletion(
        kind="recording", name=match["name"] if match else body.id,
        size_bytes=match["size_bytes"] if match else 0,
        reason="manual", detail="deleted from the Recordings tab",
    )
    svc.cache_clear("recordings")
    return {"ok": True}


@app.get("/api/recordings/settings")
async def recordings_settings():
    return svc.read_settings()


@app.post("/api/recordings/settings")
async def recordings_settings_save(body: RecordingsCapUpdate):
    if not (1 <= body.recordings_cap_gb <= 20000):
        raise HTTPException(400, "size cap out of range")
    svc.write_settings({
        "recordings_cap_enabled": body.recordings_cap_enabled,
        "recordings_cap_gb": body.recordings_cap_gb,
    })
    svc.cache_clear("recordings")
    return {"ok": True}


@app.get("/api/recordings/overlay")
async def recordings_overlay():
    return {"enabled": svc.read_settings()["jellyfin_overlay_enabled"]}


@app.post("/api/recordings/overlay")
async def recordings_overlay_save(body: OverlayUpdate):
    svc.write_settings({"jellyfin_overlay_enabled": body.enabled})
    return {"ok": True}


@app.post("/api/recordings/enforce-cap")
async def recordings_enforce_cap():
    result = await svc.enforce_recordings_cap()
    svc.cache_clear("recordings")
    return result


# ------------------------------------------------------------- duplicates
@app.get("/api/duplicates")
async def duplicates():
    cached = svc.cache_get("duplicates", 180)
    if cached is not None:
        return cached
    tv, movies = await svc.tv_duplicates(), await svc.movie_duplicates()
    return svc.cache_put("duplicates", {"tv": tv, "movies": movies})


@app.post("/api/duplicates/resolve")
async def duplicates_resolve(body: DuplicateResolve):
    results = []
    for item in body.items:
        try:
            if item.kind == "tv":
                detail = await svc.resolve_tv_duplicate(item.action, item.strm_path, item.episodefile_id, item.download_path)
            elif item.kind == "movie":
                detail = await svc.resolve_movie_duplicate(item.action, item.strm_path, item.moviefile_id, item.download_path)
            else:
                raise ValueError(f"unknown kind {item.kind!r}")
            svc.log_deletion(
                kind=f"{item.kind}-duplicate", name=item.label,
                size_bytes=item.size_bytes if item.action == "keep_strm" else 0,
                reason="duplicate-resolve", detail=detail,
            )
            results.append({"label": item.label, "ok": True, "detail": detail})
        except Exception as e:
            results.append({"label": item.label, "ok": False, "error": str(e)})
    svc.cache_clear("duplicates")
    svc.cache_clear("movies")
    svc.cache_clear("shows")
    return {"results": results}


@app.get("/api/dedupe-strm")
async def dedupe_strm():
    return await svc.strm_priority_status()


@app.post("/api/dedupe-strm/interval")
async def dedupe_strm_interval(body: DedupeIntervalUpdate):
    try:
        svc.set_dedupe_interval(body.kind, body.minutes)
    except ValueError as e:
        raise HTTPException(400, str(e))
    return {"ok": True}


@app.post("/api/dedupe-strm/download-preferred")
async def dedupe_strm_download_preferred(body: DownloadPreferredUpdate):
    svc.set_download_preferred_show(body.show, body.preferred)
    return {"ok": True}


@app.post("/api/dedupe-strm/run")
async def dedupe_strm_run(body: DedupeRun):
    if body.kind not in ("tv", "movies"):
        raise HTTPException(400, "kind must be tv or movies")
    result = await svc.run_dedupe_strm_sweep(body.kind, force=True)
    return result


@app.post("/api/tv-ownership/run")
async def tv_ownership_run():
    return await asyncio.to_thread(svc.normalize_tv_season_ownership)


@app.post("/api/dedupe-strm/known-bad/clear")
async def dedupe_strm_known_bad_clear(body: KnownBadClear):
    if body.kind not in ("tv", "movies"):
        raise HTTPException(400, "kind must be tv or movies")
    # Same lock as the sweep itself: the sweep holds its own load->mutate->save
    # copy of this registry for its whole run, so a Clear landing mid-sweep
    # would be silently overwritten by the sweep's stale copy (lost update).
    # A rare 409 the user can retry beats a click that silently didn't stick.
    lock = svc.dedupe_lock(body.kind)
    if lock.locked():
        raise HTTPException(409, "A stream/download sweep is running right now — try again in a moment.")
    async with lock:
        cleared = svc.clear_known_bad(body.kind, body.key)
    return {"ok": cleared}


@app.post("/api/dedupe-strm/known-bad/recheck")
async def dedupe_strm_known_bad_recheck(body: DedupeRun):
    if body.kind not in ("tv", "movies"):
        raise HTTPException(400, "kind must be tv or movies")
    # Lock for the same lost-update reason as Clear above -- recheck does its
    # own load->probe->save pass over the same registry file.
    lock = svc.dedupe_lock(body.kind)
    if lock.locked():
        raise HTTPException(409, "A stream/download sweep is running right now — try again in a moment.")
    async with lock:
        result = await svc.recheck_known_bad(body.kind)
    if result["cleared"]:
        svc.cache_clear("duplicates")
    return result


# --------------------------------------------------------- orphaned content
@app.get("/api/orphans")
async def orphans():
    cached = svc.cache_get("orphans", 300)
    if cached is not None:
        return cached
    return svc.cache_put("orphans", await svc.orphaned_content())


@app.post("/api/orphans/check")
async def orphans_check():
    """The manual "Check for untracked content" button. Always a fresh scan
    (unlike GET /api/orphans, this is never served from the 5-minute cache)
    since it can also apply changes when auto-apply is on."""
    result = await svc.check_orphans_and_maybe_apply()
    svc.cache_put("orphans", {k: result[k] for k in ("movies", "tv", "truncated", "duplicate_leftovers")})
    return result


@app.post("/api/orphans/add")
async def orphans_add(body: OrphanAdd):
    try:
        if body.kind == "movie":
            detail = await svc.add_orphan_movie(body.folder, body.id)
        elif body.kind == "tv":
            detail = await svc.add_orphan_series(body.folder, body.id)
        else:
            raise ValueError(f"unknown kind {body.kind!r}")
        svc.cache_clear("orphans")
        svc.cache_clear("movies")
        svc.cache_clear("shows")
        return {"ok": True, "detail": detail}
    except Exception as e:
        return {"ok": False, "error": str(e)}


@app.post("/api/orphans/bulk-add")
async def orphans_bulk_add(body: OrphanBulkAdd):
    results = await svc.bulk_add_orphans([i.model_dump() for i in body.items])
    return {"results": results}


@app.post("/api/orphans/auto-settings")
async def orphans_auto_settings(body: OrphanAutoSettings):
    svc.write_settings({"orphan_auto_apply_enabled": body.enabled})
    return {"ok": True}


@app.get("/api/deletion-log")
async def deletion_log():
    return {
        "app": svc.read_deletion_log(200),
        "janitorr": svc.read_janitorr_log(60),
    }


# ------------------------------------------------------------ item settings
@app.post("/api/item/protect")
async def protect(body: ProtectUpdate):
    if body.app not in ("radarr", "sonarr"):
        raise HTTPException(400, "app must be radarr or sonarr")
    tag_id = await svc.keep_tag_id(body.app)
    editor = "movie/editor" if body.app == "radarr" else "series/editor"
    ids_key = "movieIds" if body.app == "radarr" else "seriesIds"
    try:
        await svc.arr_put(body.app, editor, {
            ids_key: [body.id], "tags": [tag_id],
            "applyTags": "add" if body.protect else "remove",
        })
    except Exception as e:
        # Confirmed live (2026-08-06): a stale/nonexistent id (e.g. the item
        # was deleted between the page loading and this click) makes
        # Radarr/Sonarr's own editor endpoint return ITS OWN 500 ("Expected
        # query to return 1 rows but returned 0"), which _arr_raise_for_status
        # correctly unwraps into a RuntimeError -- but with nothing here to
        # catch it, that turned into an unhandled 500 from THIS app's own API
        # with no useful message, instead of a normal, catchable error the
        # frontend's existing try/catch already knows how to display.
        raise HTTPException(400, str(e))
    svc.cache_clear("movies" if body.app == "radarr" else "shows")
    return {"ok": True}


@app.post("/api/item/profile")
async def set_profile(body: ProfileUpdate):
    if body.app not in ("radarr", "sonarr"):
        raise HTTPException(400, "app must be radarr or sonarr")
    editor = "movie/editor" if body.app == "radarr" else "series/editor"
    ids_key = "movieIds" if body.app == "radarr" else "seriesIds"
    try:
        await svc.arr_put(body.app, editor, {ids_key: [body.id], "qualityProfileId": body.profile_id})
    except Exception as e:
        # Same gap as protect() above -- a stale/nonexistent id makes
        # Radarr/Sonarr's own editor endpoint 500, and nothing here caught
        # the resulting RuntimeError before this fix.
        raise HTTPException(400, str(e))
    svc.cache_clear("movies" if body.app == "radarr" else "shows")
    return {"ok": True}


# ------------------------------------------------------------------ actions
@app.post("/api/actions/recyclarr-sync")
async def recyclarr_sync():
    out = await svc.docker_exec("recyclarr", ["recyclarr", "sync"])
    return {"output": out}


@app.post("/api/actions/refresh")
async def refresh():
    svc.cache_clear()
    return {"ok": True}


# --------------------------------------------------------------------- media
@app.get("/api/poster/{item_id}")
async def poster(item_id: str, tag: str, image_type: str = "Primary", width: int = 200):
    # Proxies Jellyfin's image endpoint so the API key (which can also delete
    # library items) never has to be embedded in a URL sent to the browser.
    cache_key = f"poster_{item_id}_{tag}_{image_type}_{width}"
    cached = svc.cache_get(cache_key, 3600)
    if cached is not None:
        content, content_type = cached
        return Response(content=content, media_type=content_type)
    try:
        content, content_type = await svc.jf_get_bytes(
            f"/Items/{item_id}/Images/{image_type}", tag=tag, fillWidth=width, quality=85,
        )
    except Exception:
        raise HTTPException(404, "image not found")
    svc.cache_put(cache_key, (content, content_type))
    return Response(content=content, media_type=content_type)


# -------------------------------------------------------------- iptv backup
@app.get("/api/iptv-backup/providers")
def iptv_backup_providers():
    return iptv_backup.list_providers()


@app.get("/api/iptv-backup/snapshots")
def iptv_backup_snapshots():
    return iptv_backup.list_snapshots()


@app.post("/api/iptv-backup/snapshot")
def iptv_backup_snapshot_now():
    try:
        return iptv_backup.take_snapshot()
    except Exception as e:
        raise HTTPException(400, str(e))


@app.get("/api/iptv-backup/restore-preview")
def iptv_backup_restore_preview(snapshot: str, source_provider_id: int, target_provider_id: int):
    try:
        return iptv_backup.restore_preview(snapshot, source_provider_id, target_provider_id)
    except ValueError as e:
        raise HTTPException(400, str(e))


@app.post("/api/iptv-backup/restore")
def iptv_backup_restore(body: IptvRestoreRequest):
    try:
        return iptv_backup.restore_apply(
            body.snapshot, body.source_provider_id, body.target_provider_id,
            include_fuzzy_channels=body.include_fuzzy_channels,
        )
    except Exception as e:
        # Was (ValueError, RuntimeError) only -- but restore_apply's own
        # retry-on-lock loop re-raises a raw sqlite3.OperationalError if
        # Tentacle starts a NEW sync in the narrow window after this
        # function's own upfront sync_running() check (or if the retry's
        # single 0.3s backoff isn't enough). Same class of bug as
        # protect()/set_profile()/delete_recording() above, found the same
        # way: an exception type nothing here was listening for turning into
        # an unhandled 500 instead of a normal, catchable error.
        raise HTTPException(400, str(e))


@app.get("/api/iptv-backup/strm-scan")
def iptv_backup_strm_scan(source_provider_id: int, target_provider_id: int):
    try:
        return iptv_backup.strm_repair_scan(source_provider_id, target_provider_id)
    except ValueError as e:
        raise HTTPException(400, str(e))


@app.get("/api/iptv-backup/strm-verify-sample")
async def iptv_backup_strm_verify_sample(source_provider_id: int, target_provider_id: int):
    try:
        return await iptv_backup.strm_repair_verify_sample(source_provider_id, target_provider_id)
    except ValueError as e:
        raise HTTPException(400, str(e))


# Strong references to fire-and-forget tasks: asyncio only keeps a weak
# reference to tasks, so an unreferenced create_task() result can be
# garbage-collected mid-flight and silently vanish.
_bg_tasks: set[asyncio.Task] = set()

# repair_running()/sync_running() are blocking (JSON file read, live SQLite
# query against Tentacle's DB -- the latter can legally stall up to its 5s
# busy-timeout under real contention, exactly the "Tentacle sync in
# progress" case this guard exists to catch). Every other blocking call in
# this codebase runs via asyncio.to_thread so it can't freeze the single
# uvicorn worker's event loop for everyone; this endpoint was the one
# holdout. But the two checks + begin_repair_status() write must still
# execute as one atomic unit -- that's the actual anti-double-start
# mechanism (a second POST racing this one must see repair_running()==True
# before it can write its own). Threading each call individually would
# reopen exactly that race, since to_thread yields the event loop at each
# await. A lock around the whole section keeps it atomic while still
# getting the blocking work off the event loop.
_repair_start_lock = asyncio.Lock()


@app.post("/api/iptv-backup/strm-repair")
async def iptv_backup_strm_repair(body: IptvRepairRequest):
    async with _repair_start_lock:
        if await asyncio.to_thread(iptv_backup.repair_running):
            raise HTTPException(409, "A repair is already running.")
        if await asyncio.to_thread(iptv_backup.sync_running):
            raise HTTPException(409, "Tentacle has a sync running right now — wait for it to finish first.")
        # Written before the task exists, so a second POST racing this one sees
        # repair_running() == True immediately instead of starting a duplicate.
        await asyncio.to_thread(iptv_backup.begin_repair_status, body.source_provider_id, body.target_provider_id)
    task = asyncio.create_task(iptv_backup.strm_repair_apply(
        body.source_provider_id, body.target_provider_id, include_diff_creds=body.include_diff_creds,
    ))
    _bg_tasks.add(task)
    task.add_done_callback(_bg_tasks.discard)
    return {"started": True}


@app.get("/api/iptv-backup/strm-repair/status")
def iptv_backup_strm_repair_status():
    return iptv_backup.load_repair_status()


@app.get("/api/iptv-backup/strm-repair/audit-log")
def iptv_backup_strm_repair_audit_log():
    return iptv_backup.read_repair_audit_log()


# ------------------------------------------------------------------- static
@app.get("/")
async def index():
    return FileResponse(os.path.join(STATIC_DIR, "index.html"), headers={"Cache-Control": "no-cache"})


app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")
