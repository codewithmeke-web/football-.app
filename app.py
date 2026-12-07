import os
import re
import secrets
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from functools import wraps
from threading import Lock, Thread

import psycopg2
import requests
from psycopg2.extras import DictCursor
from flask import Flask, request, redirect, url_for, session, flash, render_template_string, abort
from werkzeug.security import generate_password_hash, check_password_hash

# Football Hub — Flask application
# Render start command: gunicorn app:app

app = Flask(__name__)
app.secret_key = os.environ.get("SECRET_KEY", "")
if not app.secret_key:
    if os.environ.get("RENDER"):
        raise RuntimeError("Set a strong SECRET_KEY environment variable on Render.")
    app.secret_key = "local-development-only-change-before-deploy"
app.config.update(
    PERMANENT_SESSION_LIFETIME=timedelta(days=30),
    SESSION_COOKIE_HTTPONLY=True,
    SESSION_COOKIE_SAMESITE="Lax",
    SESSION_COOKIE_SECURE=bool(os.environ.get("RENDER")),
)

DATABASE_URL = (os.environ.get("DATABASE_URL_POOLED", "").strip()
                or os.environ.get("DATABASE_URL", "").strip())
FOOTBALL_API_KEY = os.environ.get("FOOTBALL_API_KEY", "").strip()
API_BASE = "https://api.football-data.org/v4"
COMPETITION = "PL"
API_CACHE_SECONDS = 900
_api_cache = {}
_api_lock = Lock()
_scores_sync_time = 0


class ReturningDictCursor(DictCursor):
    def execute(self, query, vars=None):
        super().execute(query, vars)
        return self


@contextmanager
def get_db():
    if not DATABASE_URL:
        raise RuntimeError("DATABASE_URL is missing from Render environment variables.")
    conn = psycopg2.connect(DATABASE_URL, cursor_factory=ReturningDictCursor, connect_timeout=10)
    try:
        with conn:
            with conn.cursor() as db:
                yield db
    finally:
        conn.close()


def init_db():
    """Create missing tables and apply additive migrations only; never erase user data."""
    with get_db() as db:
        db.execute("""CREATE TABLE IF NOT EXISTS users (
            id BIGSERIAL PRIMARY KEY, username TEXT UNIQUE NOT NULL,
            email TEXT UNIQUE NOT NULL, password_hash TEXT NOT NULL,
            role TEXT NOT NULL DEFAULT 'viewer')""")
        db.execute("""CREATE TABLE IF NOT EXISTS matches (
            id BIGSERIAL PRIMARY KEY, home_team TEXT NOT NULL, away_team TEXT NOT NULL,
            home_score INTEGER NOT NULL, away_score INTEGER NOT NULL,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)""")
        db.execute("""CREATE TABLE IF NOT EXISTS follows (
            user_id BIGINT NOT NULL REFERENCES users(id), team_id BIGINT NOT NULL,
            team_name TEXT NOT NULL, crest TEXT, PRIMARY KEY(user_id, team_id))""")
        db.execute("""CREATE TABLE IF NOT EXISTS predictions (
            id BIGSERIAL PRIMARY KEY, user_id BIGINT NOT NULL REFERENCES users(id),
            match_id BIGINT NOT NULL, home_team TEXT NOT NULL, away_team TEXT NOT NULL,
            kickoff TEXT, pick TEXT NOT NULL CHECK(pick IN ('HOME','DRAW','AWAY')),
            points INTEGER, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            UNIQUE(user_id, match_id))""")
        db.execute("""CREATE TABLE IF NOT EXISTS news (
            id BIGSERIAL PRIMARY KEY, title TEXT NOT NULL, body TEXT NOT NULL,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)""")
        db.execute("""CREATE TABLE IF NOT EXISTS leagues (
            id BIGSERIAL PRIMARY KEY, name TEXT NOT NULL,
            owner_id BIGINT NOT NULL REFERENCES users(id),
            visibility TEXT NOT NULL CHECK(visibility IN ('public','private')),
            invite_code TEXT UNIQUE NOT NULL, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)""")
        db.execute("""CREATE TABLE IF NOT EXISTS league_members (
            league_id BIGINT NOT NULL REFERENCES leagues(id) ON DELETE CASCADE,
            user_id BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            joined_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY(league_id,user_id))""")
        db.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS last_login_at TIMESTAMPTZ")
        admin_username = os.environ.get("ADMIN_USERNAME", "").strip()
        admin_password = os.environ.get("ADMIN_PASSWORD", "")
        if admin_username and admin_password:
            existing = db.execute("SELECT id FROM users WHERE username=%s", (admin_username,)).fetchone()
            if not existing:
                db.execute("""INSERT INTO users(username,email,password_hash,role)
                    VALUES(%s,%s,%s,'admin') ON CONFLICT(username) DO NOTHING""",
                    (admin_username, f"{admin_username}@football.local", generate_password_hash(admin_password)))


init_db()


@app.before_request
def start_timer():
    request.start_time = time.perf_counter()


@app.after_request
def log_request_time(response):
    elapsed = time.perf_counter() - getattr(request, "start_time", time.perf_counter())
    print(f"PERFORMANCE: {request.method} {request.endpoint or 'unknown'} took {elapsed:.3f}s")
    return response


def login_required(view):
    @wraps(view)
    def wrapped(*args, **kwargs):
        if "user_id" not in session:
            flash("Please log in first.", "warning")
            return redirect(url_for("login", next=request.path))
        return view(*args, **kwargs)
    return wrapped


def admin_required(view):
    @wraps(view)
    def wrapped(*args, **kwargs):
        if "user_id" not in session:
            flash("Please log in first.", "warning")
            return redirect(url_for("login"))
        if session.get("role") != "admin":
            abort(403)
        return view(*args, **kwargs)
    return wrapped


def _refresh_api_cache(key, path, params):
    """Refresh an expired API entry in the background so navigation can use stale data."""
    try:
        response = requests.get(f"{API_BASE}{path}", headers={"X-Auth-Token": FOOTBALL_API_KEY},
                                params=params, timeout=8)
        response.raise_for_status()
        data = response.json()
        with _api_lock:
            _api_cache[key] = {"time": time.time(), "data": data, "refreshing_at": 0}
    except (requests.RequestException, ValueError) as exc:
        app.logger.warning("Background football data refresh failed: %s", type(exc).__name__)
        with _api_lock:
            if key in _api_cache:
                _api_cache[key]["refreshing_at"] = 0


def football_api(path, params=None):
    if not FOOTBALL_API_KEY:
        return None, "Football API key is not configured in Render."
    params = params or {}
    key = (path, tuple(sorted(params.items())))
    now = time.time()
    with _api_lock:
        cached = _api_cache.get(key)
        if cached:
            if now - cached["time"] < API_CACHE_SECONDS:
                return cached["data"], None
            if now - cached.get("refreshing_at", 0) > 60:
                cached["refreshing_at"] = now
                Thread(target=_refresh_api_cache, args=(key, path, params), daemon=True).start()
            return cached["data"], None
    try:
        response = requests.get(f"{API_BASE}{path}", headers={"X-Auth-Token": FOOTBALL_API_KEY},
                                params=params, timeout=7)
        if response.status_code == 403:
            return None, "Your football-data.org plan may not include this data."
        if response.status_code == 429:
            return None, "The football data request limit was reached. Please try again later."
        response.raise_for_status()
        data = response.json()
        with _api_lock:
            _api_cache[key] = {"time": time.time(), "data": data, "refreshing_at": 0}
        return data, None
    except requests.RequestException as exc:
        app.logger.warning("Football API request failed: %s", type(exc).__name__)
        return None, "Football data is temporarily unavailable. Please try again shortly."
    except ValueError:
        return None, "The football data provider returned an unreadable response."


def sync_prediction_scores(matches):
    """Recalculate only predictions for finished matches present in the API response."""
    finished = []
    for match in matches:
        if match.get("status") != "FINISHED":
            continue
        score = (match.get("score") or {}).get("fullTime") or {}
        home, away = score.get("home"), score.get("away")
        if home is None or away is None:
            continue
        actual = "DRAW" if home == away else ("HOME" if home > away else "AWAY")
        finished.append((actual, int(match["id"])))
    if not finished:
        return
    with get_db() as db:
        for actual, match_id in finished:
            db.execute("""UPDATE predictions SET points=CASE WHEN pick=%s THEN 3 ELSE 0 END
                         WHERE match_id=%s AND points IS DISTINCT FROM
                         CASE WHEN pick=%s THEN 3 ELSE 0 END""",
                       (actual, match_id, actual))


def get_fixtures():
    today = datetime.now(timezone.utc).date()
    season = today.year if today.month >= 7 else today.year - 1
    data, error = football_api(f"/competitions/{COMPETITION}/matches", {"season": season})
    matches = (data or {}).get("matches", [])
    global _scores_sync_time
    now = time.time()
    if matches and now - _scores_sync_time >= 60:
        try:
            sync_prediction_scores(matches)
            _scores_sync_time = now
        except Exception as exc:
            app.logger.exception("Prediction score sync failed: %s", exc)
    return matches, error


PAGE = """<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1"><title>{{ title }} | Football Hub</title>
<style>
:root{--bg:#071522;--panel:#10283a;--line:#203e53;--green:#20b978;--muted:#a9bdcb}
*{box-sizing:border-box}html{min-height:100%;overflow-x:hidden;overscroll-behavior-x:none}body{margin:0;min-height:100vh;min-height:100dvh;background:var(--bg);color:#f4f7fb;font-family:Arial,sans-serif;padding-bottom:calc(88px + env(safe-area-inset-bottom));overflow-x:hidden;overflow-y:auto;overscroll-behavior-y:contain;-webkit-overflow-scrolling:touch;touch-action:pan-y}.wrap{padding-bottom:22px;min-height:calc(100vh - 100px)}#pageContent.page-enter{animation:pageEnter .16s ease-out}@keyframes pageEnter{from{opacity:.88;transform:translateY(3px)}to{opacity:1;transform:translateY(0)}}
.wrap{width:min(1150px,94%);margin:22px auto}.panel{background:var(--panel);border:1px solid var(--line);border-radius:15px;padding:18px;margin:16px 0}
h2{font-size:20px;margin:0 0 14px}h3{margin:8px 0}a{color:#65dca5}input,select,textarea{width:100%;padding:12px;margin:6px 0 12px;border:1px solid #35536a;border-radius:9px;background:#071a29;color:white}
textarea{min-height:120px}label{font-size:13px;color:#b8cad7}button,.btn{display:inline-block;border:0;border-radius:9px;padding:11px 15px;background:var(--green);color:#041b13;font-weight:800;text-decoration:none;cursor:pointer}
.secondary{background:#29465b;color:#fff}table{width:100%;border-collapse:collapse;font-size:13px}th,td{text-align:left;padding:9px 7px;border-bottom:1px solid #294457;white-space:nowrap}th{color:#9fb5c5;font-size:11px;text-transform:uppercase}
.grid{display:grid;grid-template-columns:1fr 1fr;gap:16px}.result,.fixture{display:flex;justify-content:space-between;align-items:center;gap:10px;padding:12px 0;border-bottom:1px solid #294457}
.score,td strong{color:#43df98}.small,.muted{font-size:12px;color:var(--muted)}.tag{display:inline-block;padding:5px 8px;border-radius:20px;background:#193d50;color:#bcebd4;font-size:11px}
.flash{padding:12px;border-radius:9px;margin:12px 0;background:#23445a}.flash.success{background:#164c39}.flash.warning{background:#604a1e}.flash.error{background:#612d35}.auth{max-width:460px;margin:35px auto}
.hero{min-height:210px;border-radius:18px;padding:25px;display:flex;align-items:end;background:linear-gradient(90deg,rgba(3,14,25,.94),rgba(3,14,25,.2)),url('https://images.unsplash.com/photo-1522778119026-d647f0596c20?auto=format&fit=crop&w=1600&q=85') center/cover}.hero h1{font-size:clamp(28px,5vw,46px);margin:0 0 8px}.home-upcoming-scroll{max-height:390px;overflow-y:auto;overscroll-behavior:contain;padding-right:4px}.home-table-wrap{overflow-x:auto}.home-table{font-size:13px}.home-table th,.home-table td{padding:9px 8px}.home-table th:first-child,.home-table td:first-child{width:34px}.home-table th:last-child,.home-table td:last-child{text-align:right;width:48px}.home-club{font-weight:700;color:#f4f7fb}.password-meter{height:7px;background:#29465b;border-radius:8px;overflow:hidden;margin:5px 0 8px}.password-meter span{display:block;height:100%;width:0;background:#d45c63;transition:width .2s,background .2s}.password-hint{font-size:12px;color:var(--muted);margin:4px 0 12px}.news{white-space:pre-wrap;line-height:1.5;color:#d5e2eb}
.bottom-nav{position:fixed;bottom:0;left:0;width:100%;z-index:9999;display:grid;grid-template-columns:repeat(5,minmax(0,1fr));background:#0c2031;border-top:1px solid var(--line);padding:9px 4% calc(9px + env(safe-area-inset-bottom));touch-action:manipulation;transform:translateZ(0);will-change:transform}.bottom-nav a{display:flex;flex-direction:column;align-items:center;justify-content:center;gap:4px;min-width:0;color:#dce8f1;text-decoration:none;font-size:11px;font-weight:700;touch-action:manipulation;-webkit-tap-highlight-color:transparent}.bottom-nav a.active{color:var(--green)}.nav-icon{font-size:19px}
.matches-phone{max-width:500px;margin:auto;min-width:0}.day-heading{margin:18px 2px 8px;padding:8px 10px;border-left:3px solid var(--green);background:#10283a;border-radius:0 8px 8px 0;font-size:13px;font-weight:800;color:#dce8f1}.match-row{min-width:0}.match-team{min-width:0;overflow-wrap:anywhere}.match-centre{min-width:70px;display:flex;flex-direction:column;align-items:center;justify-content:center;gap:3px;text-align:center}.match-centre strong{font-size:16px;line-height:1.1}.match-time{font-size:11px;color:var(--muted);white-space:nowrap}.match-state{font-size:10px;font-weight:800;color:var(--green);letter-spacing:.4px}.tabs{display:flex;justify-content:center;gap:20px;border-bottom:1px solid #8884;margin:10px 0 16px}.tab{background:transparent;color:#a9bdcb;border-radius:0;border-bottom:3px solid transparent}.tab.active{color:var(--green);border-bottom-color:var(--green);background:transparent}.slider{display:flex;width:100%;min-width:0;overflow-x:auto;overflow-y:hidden;scroll-snap-type:x mandatory;scroll-snap-stop:always;scrollbar-width:none;overscroll-behavior-x:contain;touch-action:pan-x pan-y;-webkit-overflow-scrolling:touch}.slider::-webkit-scrollbar{display:none}.slide{flex:0 0 100%;width:100%;min-width:100%;max-width:100%;scroll-snap-align:start;min-height:1px}.week{display:flex;justify-content:space-between;align-items:center;margin:16px 0}.week a{font-size:25px;text-decoration:none}.match-row{display:flex;align-items:center;justify-content:space-between;gap:7px;padding:14px 8px;margin-bottom:9px;border:1px solid #8884;border-radius:12px;color:inherit;text-decoration:none}.match-team{flex:1;font-size:12px;font-weight:bold}.match-team:last-child{text-align:right}.match-score{min-width:65px;text-align:center;font-weight:bold}.fantasy-card{background:#10283a;border:1px solid #294457;border-radius:12px;padding:12px;margin:12px 0}.fantasy-tabs{display:grid;grid-template-columns:repeat(3,1fr);gap:4px}.fantasy-tabs button{font-size:11px;padding:11px 3px}.fantasy-tabs button:not(.active){background:#29465b;color:#fff}.fantasy-grid{display:grid;grid-template-columns:1fr 60px 1fr;gap:5px;text-align:center;align-items:center}.percentages{display:grid;grid-template-columns:repeat(3,1fr);gap:6px;margin-top:10px;text-align:center;font-size:12px;font-weight:800}.percent-track{height:6px;display:flex;overflow:hidden;border-radius:10px;background:#29465b;margin-top:7px}.percent-track span{display:block;height:100%}.percent-track .home-share{background:#20b978}.percent-track .draw-share{background:#e1b64b}.percent-track .away-share{background:#5a9de0}.radio-grid{display:grid;grid-template-columns:repeat(3,1fr);gap:6px;margin-top:10px}.radio-grid label{text-align:center;display:flex;align-items:center;justify-content:center;gap:5px;padding:8px 2px;border:1px solid #35536a;border-radius:8px;font-size:11px}.radio-grid input{width:auto;margin:0;accent-color:var(--green)}.stats-grid{display:grid;grid-template-columns:repeat(2,1fr);gap:9px}.stat{background:#203e53;border-radius:9px;padding:14px;text-align:center}.stat strong{display:block;font-size:22px;color:var(--green)}.mc-section{margin:12px 0;padding:13px;border:1px solid #8884;border-radius:12px}.mc-section summary{font-weight:bold;cursor:pointer}.mc-score{display:flex;justify-content:space-between;gap:8px;text-align:center;align-items:center}.mc-team{flex:1;font-weight:bold}.mc-big{font-size:25px;font-weight:bold}.mc-stat{display:grid;grid-template-columns:1fr 1.3fr 1fr;gap:6px;padding:8px 0;border-bottom:1px solid #8883;text-align:center}.mc-lineups{display:grid;grid-template-columns:1fr 1fr;gap:10px}.mc-player{background:#8882;border-radius:6px;padding:6px;margin:4px 0;font-size:12px}
@media(max-width:760px){.grid{grid-template-columns:1fr}.hero{min-height:190px;padding:18px}.wrap{width:94%}}@media(max-width:380px){.fantasy-tabs button{font-size:10px}.fantasy-grid{grid-template-columns:1fr 48px 1fr}}
/* Responsive phone layout: enlarge useful content without changing page zoom or behaviour. */
@media (max-width: 760px) {
  body { padding-bottom: calc(82px + env(safe-area-inset-bottom)); }
  .wrap { width: min(100% - 24px, 560px); margin: 12px auto 18px; padding-bottom: 18px; min-height: calc(100dvh - 112px); }
  .panel { padding: clamp(15px, 4vw, 20px); margin: 12px 0; }
  h2 { font-size: clamp(21px, 5vw, 25px); }
  .matches-phone { max-width: 560px; min-height: calc(100dvh - 145px); display: flex; flex-direction: column; }
  .matches-phone > .slider { flex: 1 0 auto; }
  .matches-phone .slide:first-child { display: flex; flex-direction: column; }
  .matches-phone .slide:first-child .match-row { flex: 1 0 68px; }
  .matches-phone .tabs { gap: clamp(24px, 12vw, 64px); margin: 8px 0 14px; }
  .matches-phone .tab { font-size: 16px; padding: 12px 18px; }
  .matches-phone .week { margin: 10px 0 18px; }
  .matches-phone .week strong { font-size: 17px; }
  .matches-phone .week a { font-size: 32px; padding: 0 10px; }
  .matches-phone .day-heading { font-size: 14px; padding: 10px 12px; margin-top: 16px; }
  .matches-phone .match-row { min-height: 68px; gap: 10px; padding: 16px 11px; margin-bottom: 10px; }
  .matches-phone .match-team { font-size: clamp(13px, 3.5vw, 15px); line-height: 1.25; }
  .matches-phone .match-centre { min-width: 76px; }
  .matches-phone .match-centre strong { font-size: 18px; }
  .matches-phone .match-time { font-size: 12px; }
  .fantasy-tabs { gap: 6px; margin: 12px 0; }
  .fantasy-tabs button { min-height: 46px; padding: 12px 5px; font-size: clamp(11px, 3vw, 13px); }
  #fantasySlider { min-height: calc(100dvh - 225px); }
  #fantasySlider > .slide { padding-bottom: 18px; }
  .fantasy-card { padding: clamp(15px, 4vw, 19px); margin: 14px 0; border-radius: 14px; }
  .fantasy-grid { grid-template-columns: minmax(0,1fr) 64px minmax(0,1fr); gap: 8px; font-size: clamp(13px, 3.6vw, 15px); }
  .percentages { font-size: 13px; margin-top: 13px; }
  .percent-track { height: 8px; margin-top: 9px; }
  .radio-grid { gap: 8px; margin-top: 13px; }
  .radio-grid label { min-height: 42px; padding: 9px 4px; font-size: clamp(11px, 3vw, 13px); }
  .stats-grid { gap: 11px; }
  .stat { min-height: 94px; padding: 17px 10px; font-size: 13px; }
  .stat strong { font-size: clamp(25px, 7vw, 30px); margin-bottom: 4px; }
  .hero { min-height: clamp(190px, 28dvh, 260px); }
  .home-upcoming-scroll { max-height: none; overflow: visible; }
  .home-table th, .home-table td { padding: 11px 8px; }
  .bottom-nav { padding-top: 10px; }
  .bottom-nav a { font-size: 11px; }
}
@media (max-width: 380px) {
  .wrap { width: calc(100% - 18px); }
  .matches-phone .match-row { gap: 6px; padding: 14px 7px; }
  .matches-phone .match-centre { min-width: 66px; }
  .fantasy-grid { grid-template-columns: minmax(0,1fr) 48px minmax(0,1fr); gap: 5px; }
  .fantasy-card { padding: 13px 10px; }
}
@media (min-width: 761px) {
  .matches-phone { min-height: min(760px, calc(100dvh - 150px)); }
}
</style></head><body>
<nav class="bottom-nav">
<a href="{{ url_for('home') }}" class="{% if request.endpoint=='home' %}active{% endif %}"><span class="nav-icon">⌂</span>Home</a>
<a href="{{ url_for('fixtures') }}" class="{% if request.endpoint in ('fixtures','match_detail') %}active{% endif %}"><span class="nav-icon">⚽</span>Matches</a>
<a href="{{ url_for('predictions') }}" class="{% if request.endpoint=='predictions' %}active{% endif %}"><span class="nav-icon">🏆</span>Fantasy</a>
<a href="{{ url_for('leagues') }}" class="{% if request.endpoint in ('leagues','league_detail','join_league') %}active{% endif %}"><span class="nav-icon">👥</span>League</a>
<a href="{{ url_for('settings') }}" class="{% if request.endpoint in ('settings','profile') %}active{% endif %}"><span class="nav-icon">⚙️</span>Settings</a></nav>
<div class="wrap" id="pageContent">{% with messages=get_flashed_messages(with_categories=true) %}{% for category,message in messages %}<div class="flash {{ category }}">{{ message }}</div>{% endfor %}{% endwith %}{{ content|safe }}</div>
<script>
(function () {
    "use strict";

    const nav = document.querySelector(".bottom-nav");
    const pageContent = document.getElementById("pageContent");
    if (!nav || !pageContent) return;

    // Keep the actual prefetched page response so a tap can reuse it.
    // A Map stores in-flight requests as well as completed page HTML.
    const pageRequests = new Map();
    let navigationNumber = 0;

    function updateActiveNavigation(newDocument) {
        const newLinks = newDocument.querySelectorAll(".bottom-nav a");
        const currentLinks = nav.querySelectorAll("a");

        currentLinks.forEach((link, index) => {
            link.classList.toggle(
                "active",
                Boolean(newLinks[index] && newLinks[index].classList.contains("active"))
            );
        });
    }

    function runPageScripts(container) {
        container.querySelectorAll("script").forEach(oldScript => {
            const newScript = document.createElement("script");

            Array.from(oldScript.attributes).forEach(attribute => {
                newScript.setAttribute(attribute.name, attribute.value);
            });

            newScript.textContent = oldScript.textContent;
            oldScript.replaceWith(newScript);
        });
    }

    function loadPage(url) {
        if (pageRequests.has(url)) return pageRequests.get(url);

        const request = fetch(url, {
            method: "GET",
            credentials: "same-origin",
            headers: {"X-Requested-With": "XMLHttpRequest"}
        }).then(async response => {
            if (!response.ok) throw new Error("Page request failed: " + response.status);
            return {
                html: await response.text(),
                finalUrl: response.url || url
            };
        }).catch(error => {
            pageRequests.delete(url);
            throw error;
        });

        pageRequests.set(url, request);

        // Keep the small cache bounded while preserving the newest requests.
        if (pageRequests.size > 8) {
            const oldestUrl = pageRequests.keys().next().value;
            if (oldestUrl !== url) pageRequests.delete(oldestUrl);
        }
        return request;
    }

    function prefetch(url) {
        if (!url || pageRequests.has(url)) return;
        loadPage(url).catch(() => {});
    }

    async function navigate(url, addHistory) {
        const target = new URL(url, window.location.href);
        if (target.origin !== window.location.origin) {
            window.location.href = target.href;
            return;
        }

        // A newer tap wins. An earlier, slower response cannot replace it.
        const thisNavigation = ++navigationNumber;

        try {
            const loadedPage = await loadPage(target.href);
            if (thisNavigation !== navigationNumber) return;

            const newDocument = new DOMParser().parseFromString(loadedPage.html, "text/html");
            const newContent = newDocument.querySelector("#pageContent");
            const newNav = newDocument.querySelector(".bottom-nav");

            if (!newContent || !newNav) {
                window.location.href = target.href;
                return;
            }

            pageContent.innerHTML = newContent.innerHTML;
            pageContent.classList.remove("page-enter");
            void pageContent.offsetWidth;
            pageContent.classList.add("page-enter");
            updateActiveNavigation(newDocument);
            document.title = newDocument.title || "Football Hub";

            if (addHistory) {
                window.history.pushState({footballHub: true}, "", loadedPage.finalUrl);
            }

            window.scrollTo(0, 0);
            runPageScripts(pageContent);
        } catch (error) {
            if (thisNavigation === navigationNumber) {
                window.location.href = target.href;
            }
        }
    }

    nav.querySelectorAll("a").forEach(link => {
        link.addEventListener("touchstart", () => {
            if (!link.classList.contains("active")) prefetch(link.href);
        }, {passive: true});

        link.addEventListener("pointerenter", () => {
            if (!link.classList.contains("active")) prefetch(link.href);
        }, {passive: true});
    });

    nav.addEventListener("click", event => {
        const link = event.target.closest("a");
        if (!link || event.defaultPrevented) return;
        if (event.button !== 0 || event.ctrlKey || event.metaKey ||
            event.shiftKey || event.altKey) return;
        if (link.target && link.target !== "_self") return;
        if (link.hasAttribute("download")) return;

        const target = new URL(link.href, window.location.href);
        if (target.origin !== window.location.origin) return;

        event.preventDefault();
        if (target.href === window.location.href) return;
        navigate(target.href, true);
    });

    window.addEventListener("popstate", () => {
        navigate(window.location.href, false);
    });
})();
</script>
</body></html>"""


def page(title, content, **context):
    return render_template_string(PAGE, title=title, content=render_template_string(content, **context))


def get_standings():
    data, error = football_api(f"/competitions/{COMPETITION}/standings")
    table = []
    for group in (data or {}).get("standings", []):
        if group.get("type") == "TOTAL":
            table = group.get("table", [])
            break
    return table, error


@app.route("/")
def home():
    matches, match_error = get_fixtures()
    standings, standings_error = get_standings()
    top_five = standings[:5]

    upcoming = sorted(
        [m for m in matches if m.get("status") not in ("FINISHED", "CANCELLED", "POSTPONED", "AWARDED")],
        key=lambda m: m.get("utcDate", "")
    )[:5]
    kenya_tz = timezone(timedelta(hours=3))
    for match in upcoming:
        try:
            match["kickoff_local"] = datetime.fromisoformat(
                match.get("utcDate", "").replace("Z", "+00:00")
            ).astimezone(kenya_tz).strftime("%H:%M")
        except (ValueError, TypeError):
            match["kickoff_local"] = "--:--"

    content = """<section class="hero"><div><h1>FOOTBALL HUB</h1><p>YOUR GAME. YOUR COMMUNITY.</p></div></section>
    <section class="panel home-top-five">
      <h2>Premier League · Top 5</h2>
      <div class="home-table-wrap">
        <table class="home-table">
          <thead><tr><th>#</th><th>Club</th><th>Pts</th></tr></thead>
          <tbody>
          {% for team in top_five %}
            <tr>
              <td>{{ team.position }}</td>
              <td class="home-club">{{ team.team.shortName or team.team.name }}</td>
              <td><strong>{{ team.points }}</strong></td>
            </tr>
          {% else %}
            <tr><td colspan="3" class="small">Premier League standings are temporarily unavailable.</td></tr>
          {% endfor %}
          </tbody>
        </table>
      </div>
      {% if standings_error %}<p class="small">{{ standings_error }}</p>{% endif %}
    </section>
    <section class="panel"><h2>Upcoming Matches</h2><div class="home-upcoming-scroll">
    {% for m in upcoming %}<a class="match-row" href="{{ url_for('match_detail',match_id=m.id,gameweek=m.matchday) }}"><span class="match-team">{{ m.homeTeam.shortName or m.homeTeam.name }}</span><span class="match-score">VS<small class="small">{{ m.kickoff_local }}</small></span><span class="match-team">{{ m.awayTeam.shortName or m.awayTeam.name }}</span></a>{% else %}<p class="small">No upcoming matches are currently available.</p>{% endfor %}</div>
    {% if match_error %}<p class="small">{{ match_error }}</p>{% endif %}</section>"""
    return page(
        "Home", content, upcoming=upcoming, match_error=match_error,
        top_five=top_five, standings_error=standings_error
    )


@app.route("/fixtures")
def fixtures():
    matches, error = get_fixtures()
    matches = sorted(matches, key=lambda m:m.get("utcDate", ""))
    table, standing_error = get_standings()
    gameweeks = sorted({m.get("matchday") for m in matches if m.get("matchday") is not None})
    selected = request.args.get("gameweek", type=int)
    if selected not in gameweeks:
        upcoming = [m.get("matchday") for m in matches if m.get("matchday") is not None and m.get("status") in ("SCHEDULED","TIMED","IN_PLAY","PAUSED","EXTRA_TIME","PENALTY_SHOOTOUT")]
        selected = min(upcoming) if upcoming else (gameweeks[-1] if gameweeks else None)
    week_matches = [m for m in matches if m.get("matchday") == selected]
    grouped = {}
    kenya_tz = timezone(timedelta(hours=3))
    for m in week_matches:
        try:
            kickoff = datetime.fromisoformat(m.get("utcDate", "").replace("Z", "+00:00")).astimezone(kenya_tz)
            day_key = kickoff.date().isoformat()
            kickoff_time = kickoff.strftime("%H:%M")
            day_label = kickoff.strftime("%A")
        except (ValueError, TypeError):
            day_key, kickoff_time, day_label = "unknown", "--:--", "Date to be confirmed"
        status = m.get("status", "")
        score_data = (m.get("score") or {})
        score = score_data.get("fullTime") or score_data.get("regularTime") or score_data.get("halfTime") or {}
        if status == "FINISHED" and score.get("home") is not None and score.get("away") is not None:
            centre, state = f"{score['home']} - {score['away']}", "FT"
        elif status in ("IN_PLAY", "PAUSED", "EXTRA_TIME", "PENALTY_SHOOTOUT"):
            centre = f"{score['home']} - {score['away']}" if score.get("home") is not None and score.get("away") is not None else "LIVE"
            state = "LIVE" if centre != "LIVE" else ""
        elif status in ("POSTPONED", "CANCELLED", "SUSPENDED", "AWARDED"):
            centre, state = "VS", {"POSTPONED":"PPD", "CANCELLED":"CANC", "SUSPENDED":"SUSP", "AWARDED":"AWD"}.get(status, status)
        else:
            centre, state = "VS", ""
        grouped.setdefault(day_key, {"label": day_label, "matches": []})["matches"].append({
            "id": m.get("id"), "home": (m.get("homeTeam") or {}).get("shortName") or (m.get("homeTeam") or {}).get("name", "Home"),
            "away": (m.get("awayTeam") or {}).get("shortName") or (m.get("awayTeam") or {}).get("name", "Away"),
            "centre": centre, "state": state, "time": kickoff_time, "status": status
        })
    match_days = [grouped[k] for k in sorted(grouped)]
    index = gameweeks.index(selected) if selected in gameweeks else -1
    previous_week = gameweeks[index-1] if index > 0 else None
    next_week = gameweeks[index+1] if 0 <= index < len(gameweeks)-1 else None
    content = """<div class="matches-phone">{% if error %}<div class="flash warning">{{ error }}</div>{% endif %}
    <div class="tabs"><button class="tab active" type="button" data-index="0">Matches</button><button class="tab" type="button" data-index="1">Table</button></div>
    <div class="slider" id="matchesSlider"><section class="slide"><div class="week">{% if previous_week %}<a href="{{ url_for('fixtures',gameweek=previous_week) }}">❮</a>{% else %}<span></span>{% endif %}<strong>GAMEWEEK {{ selected or '-' }}</strong>{% if next_week %}<a href="{{ url_for('fixtures',gameweek=next_week) }}">❯</a>{% else %}<span></span>{% endif %}</div>
    {% for day in match_days %}<h3 class="day-heading">{{ day.label }}</h3>{% for m in day.matches %}<a class="match-row" href="{{ url_for('match_detail',match_id=m.id,gameweek=selected) }}"><span class="match-team">{{ m.home }}</span><span class="match-centre">{% if m.state %}<small class="match-state">{{ m.state }}</small>{% endif %}<strong>{{ m.centre }}</strong>{% if m.state not in ('FT','LIVE','PPD','CANC','SUSP','AWD') %}<small class="match-time">{{ m.time }}</small>{% endif %}</span><span class="match-team">{{ m.away }}</span></a>{% endfor %}{% else %}<p class="small">No matches available for this gameweek.</p>{% endfor %}</section>
    <section class="slide"><div style="overflow-x:auto"><table style="min-width:430px"><tr><th>#</th><th>Team</th><th>P</th><th>W</th><th>D</th><th>L</th><th>GD</th><th>Pts</th></tr>{% for t in table %}<tr><td>{{ t.position }}</td><td>{{ t.team.shortName or t.team.name }}</td><td>{{ t.playedGames }}</td><td>{{ t.won }}</td><td>{{ t.draw }}</td><td>{{ t.lost }}</td><td>{{ t.goalDifference }}</td><td><strong>{{ t.points }}</strong></td></tr>{% else %}<tr><td colspan="8">Standings unavailable.</td></tr>{% endfor %}</table></div></section></div></div>
    <script>(function(){const s=document.getElementById('matchesSlider'),tabs=document.querySelectorAll('.tab');if(!s)return;function active(i){tabs.forEach((t,n)=>t.classList.toggle('active',n===i));}tabs.forEach(t=>t.addEventListener('click',()=>{const i=Number(t.dataset.index);s.scrollTo({left:i*s.clientWidth,behavior:'smooth'});active(i);}));let timer;s.addEventListener('scroll',()=>{clearTimeout(timer);timer=setTimeout(()=>active(Math.round(s.scrollLeft/s.clientWidth)),80);});})();</script>"""
    return page("Fixtures", content, error=error or standing_error, selected=selected, previous_week=previous_week, next_week=next_week, week_matches=week_matches, match_days=match_days, table=table)


@app.route("/match/<int:match_id>")
def match_detail(match_id):
    gameweek = request.args.get("gameweek", type=int)
    match, error = football_api(f"/matches/{match_id}")
    if error or not match:
        return page("Match Details", "<section class='panel'><h2>Match Details</h2><p>{{ error or 'Match not found.' }}</p><a href='{{ url_for('fixtures',gameweek=gameweek) }}'>← Back to Matches</a></section>", error=error, gameweek=gameweek)
    home_id, away_id = match.get("homeTeam", {}).get("id"), match.get("awayTeam", {}).get("id")
    hd, _ = football_api(f"/teams/{home_id}/matches", {"status":"FINISHED","limit":5,"competitions":COMPETITION}) if home_id else (None,None)
    ad, _ = football_api(f"/teams/{away_id}/matches", {"status":"FINISHED","limit":5,"competitions":COMPETITION}) if away_id else (None,None)
    def form(data, team_id):
        result=[]
        for g in sorted((data or {}).get("matches",[]),key=lambda x:x.get("utcDate",""),reverse=True)[:5]:
            s=(g.get("score") or {}).get("fullTime") or {}; h,a=s.get("home"),s.get("away")
            if h is None or a is None: continue
            is_home=g.get("homeTeam",{}).get("id")==team_id
            gf,ga=(h,a) if is_home else (a,h)
            result.append({"opponent":g.get("awayTeam" if is_home else "homeTeam",{}).get("name","Opponent"),"score":f"{gf}-{ga}","result":"W" if gf>ga else "D" if gf==ga else "L"})
        return result
    home_form, away_form = form(hd,home_id), form(ad,away_id)
    content = """<section class="panel"><a href="{{ url_for('fixtures',gameweek=gameweek) }}">← Back to Matches</a><h2 style="text-align:center">Match Centre</h2>{% set score=match.score.fullTime or {} %}<div class="mc-section"><div class="mc-score"><div class="mc-team">{{ match.homeTeam.name }}</div><div class="mc-big">{% if score.home is not none and score.away is not none %}{{ score.home }} - {{ score.away }}{% else %}VS{% endif %}</div><div class="mc-team">{{ match.awayTeam.name }}</div></div><p class="small" style="text-align:center">{{ match.utcDate[:16].replace('T',' ') }} UTC · {{ match.status }}<br>Venue: {{ match.venue or 'Not available' }} · Gameweek {{ match.matchday or '-' }}</p></div>
    <details class="mc-section"><summary>⚽ Goals and Assists</summary>{% for g in match.get('goals',[]) %}<p>{{ g.minute }}' · {{ g.team.name }} — {{ g.scorer.name if g.scorer else 'Unknown scorer' }}{% if g.assist %}<br><small>Assist: {{ g.assist.name }}</small>{% endif %}</p>{% else %}<p class="small">Goal events unavailable.</p>{% endfor %}</details>
    <details class="mc-section"><summary>🟨 Cards</summary>{% for b in match.get('bookings',[]) %}<p>{{ b.minute }}' · {{ b.team.name }} · {{ b.player.name }} — {{ b.card }}</p>{% else %}<p class="small">Card events unavailable.</p>{% endfor %}</details>
    <details class="mc-section"><summary>🔄 Substitutions</summary>{% for s in match.get('substitutions',[]) %}<p>{{ s.minute }}' · ↓ {{ s.playerOut.name if s.playerOut else 'Player out' }} · ↑ {{ s.playerIn.name if s.playerIn else 'Player in' }}</p>{% else %}<p class="small">Substitution details unavailable.</p>{% endfor %}</details>
    <details class="mc-section"><summary>📊 Match Statistics</summary>{% set hs=match.homeTeam.get('statistics') or {} %}{% set aws=match.awayTeam.get('statistics') or {} %}{% if hs or aws %}{% for key,label in [('ball_possession','Possession'),('shots','Shots'),('shots_on_goal','Shots on target'),('corner_kicks','Corners'),('fouls','Fouls'),('offsides','Offsides'),('saves','Saves'),('yellow_cards','Yellow cards'),('red_cards','Red cards')] %}{% if key in hs or key in aws %}<div class="mc-stat"><b>{{ hs.get(key,'-') }}</b><span>{{ label }}</span><b>{{ aws.get(key,'-') }}</b></div>{% endif %}{% endfor %}{% else %}<p class="small">Statistics are not supplied by the current API plan.</p>{% endif %}</details>
    <details class="mc-section"><summary>📋 Starting Lineups</summary><div class="mc-lineups">{% for team in [match.homeTeam,match.awayTeam] %}<div><b>{{ team.name }}</b><p class="small">Formation: {{ team.formation or 'Unavailable' }}</p>{% for player in team.get('lineup',[]) %}<div class="mc-player">{{ player.shirtNumber or '-' }}. {{ player.name }} · {{ player.position or '' }}</div>{% else %}<p class="small">Lineup unavailable.</p>{% endfor %}<h4>Substitutes</h4>{% for player in team.get('bench',[]) %}<div class="mc-player">{{ player.shirtNumber or '-' }}. {{ player.name }}</div>{% else %}<p class="small">Substitutes unavailable.</p>{% endfor %}</div>{% endfor %}</div></details>
    {% for team_name,team_form in [(match.homeTeam.name,home_form),(match.awayTeam.name,away_form)] %}<details class="mc-section"><summary>{{ team_name }} — Last 5 Results</summary>{% for g in team_form %}<div class="result"><span>{{ g.opponent }}</span><b>{{ g.score }} · {{ g.result }}</b></div>{% else %}<p class="small">Recent results unavailable.</p>{% endfor %}</details>{% endfor %}</section>"""
    return page("Match Details", content, match=match, home_form=home_form, away_form=away_form, gameweek=gameweek)


@app.route("/predictions", methods=["GET","POST"])
@login_required
def predictions():
    matches,error=get_fixtures(); now=datetime.now(timezone.utc); future=[]
    for m in matches:
        if m.get("status") not in ("SCHEDULED","TIMED"): continue
        try: kickoff=datetime.fromisoformat(m["utcDate"].replace("Z","+00:00"))
        except (KeyError,ValueError): continue
        if kickoff>now: future.append(m)
    future.sort(key=lambda m:m.get("utcDate",""))
    weeks=sorted({int(m["matchday"]) for m in future if m.get("matchday") is not None})
    selected=request.values.get("gameweek",type=int)
    if selected not in weeks: selected=weeks[0] if weeks else None
    idx=weeks.index(selected) if selected in weeks else -1
    previous_week=weeks[idx-1] if idx>0 else None
    next_week=weeks[idx+1] if 0<=idx<len(weeks)-1 else None
    week_matches=[m for m in future if m.get("matchday")==selected][:10] if selected is not None else future[:10]
    user_id=session["user_id"]
    if request.method=="POST":
        picks={}
        for m in week_matches:
            mid=int(m["id"]); pick=request.form.get(f"pick_{mid}")
            if pick not in ("HOME","DRAW","AWAY"):
                flash("Please predict every match before confirming.","warning"); return redirect(url_for("predictions",gameweek=selected))
            picks[mid]=pick
        if not picks:
            flash("There are no matches available for predictions.","warning"); return redirect(url_for("predictions"))
        current_by_id={int(m["id"]):m for m in future}
        with get_db() as db:
            for m in week_matches:
                mid=int(m["id"]); live=current_by_id.get(mid)
                if not live or live.get("status") not in ("SCHEDULED","TIMED") or datetime.fromisoformat(live["utcDate"].replace("Z","+00:00"))<=datetime.now(timezone.utc):
                    continue
                db.execute("""INSERT INTO predictions(user_id,match_id,home_team,away_team,kickoff,pick,points)
                    VALUES(%s,%s,%s,%s,%s,%s,NULL)
                    ON CONFLICT(user_id,match_id) DO UPDATE SET pick=EXCLUDED.pick
                    WHERE predictions.points IS NULL""",
                    (user_id,mid,m["homeTeam"]["name"],m["awayTeam"]["name"],m["utcDate"],picks[mid]))
        flash("Your predictions have been saved. Predictions for matches that have started were not changed.","success")
        return redirect(url_for("predictions",gameweek=selected))
    with get_db() as db:
        my_rows=db.execute("SELECT * FROM predictions WHERE user_id=%s ORDER BY kickoff DESC LIMIT 100",(user_id,)).fetchall()
        stats=db.execute("""SELECT COALESCE(SUM(points),0) AS total_points,
            COUNT(*) FILTER(WHERE points=3 AND pick IN ('HOME','AWAY')) AS wins,
            COUNT(*) FILTER(WHERE points=3 AND pick='DRAW') AS draws,
            COUNT(*) FILTER(WHERE points=0) AS losses,
            COUNT(*) FILTER(WHERE points IS NOT NULL) AS completed
            FROM predictions WHERE user_id=%s""",(user_id,)).fetchone()
        leaderboard=db.execute("""SELECT u.username,COALESCE(SUM(p.points),0) AS points,
            COUNT(p.id) FILTER(WHERE p.points IS NOT NULL) AS games_played,
            COUNT(p.id) FILTER(WHERE p.points=3 AND p.pick IN ('HOME','AWAY')) AS wins,
            COUNT(p.id) FILTER(WHERE p.points=3 AND p.pick='DRAW') AS draws,
            COUNT(p.id) FILTER(WHERE p.points=0) AS losses
            FROM users u LEFT JOIN predictions p ON p.user_id=u.id
            GROUP BY u.id,u.username ORDER BY points DESC,wins DESC,draws DESC,u.username LIMIT 20""").fetchall()
        ids=[int(m["id"]) for m in week_matches]
        community_rows=db.execute("SELECT match_id,pick,COUNT(*) AS total FROM predictions WHERE match_id=ANY(%s) GROUP BY match_id,pick",(ids or [0],)).fetchall()
    my_picks={int(r["match_id"]):r["pick"] for r in my_rows}; community={}
    for r in community_rows: community.setdefault(int(r["match_id"]),{})[r["pick"]]=int(r["total"])
    fantasy_matches=[]
    for m in week_matches:
        mid=int(m["id"]); counts=community.get(mid,{}); total=sum(counts.values())
        pct={p:round(counts.get(p,0)*100/total) if total else 0 for p in ("HOME","DRAW","AWAY")}
        try:
            kickoff_local = datetime.fromisoformat(m["utcDate"].replace("Z", "+00:00")).astimezone(timezone(timedelta(hours=3))).strftime("%H:%M")
        except (KeyError, ValueError, TypeError):
            kickoff_local = "--:--"
        fantasy_matches.append({"id":mid,"home":m["homeTeam"].get("shortName") or m["homeTeam"]["name"],"away":m["awayTeam"].get("shortName") or m["awayTeam"]["name"],"kickoff":m["utcDate"],"kickoff_local":kickoff_local,"pick":my_picks.get(mid),"percentages":pct,"has_community_picks":total>0})
    content="""<h2>🏆 Fantasy</h2><p class="small">Make predictions, earn points and compete with other players.</p><div class="fantasy-tabs"><button class="tab active" data-index="0" type="button">My Predictions</button><button class="tab" data-index="1" type="button">Games &amp; Points</button><button class="tab" data-index="2" type="button">🏆 FF Hub</button></div><div class="slider" id="fantasySlider">
    <section class="slide"><div class="week">{% if previous_week %}<a href="{{ url_for('predictions',gameweek=previous_week) }}">← Previous</a>{% else %}<span></span>{% endif %}<b>Gameweek {{ selected or 'Upcoming' }}</b>{% if next_week %}<a href="{{ url_for('predictions',gameweek=next_week) }}">Next →</a>{% else %}<span></span>{% endif %}</div><p class="small">Choose one outcome for every match. Community percentages show other players' picks.</p>{% if error %}<div class="flash warning">{{ error }}</div>{% endif %}
    {% if fantasy_matches %}<form method="post"><input type="hidden" name="gameweek" value="{{ selected or '' }}">{% for m in fantasy_matches %}<div class="fantasy-card"><div class="small" style="text-align:center">{{ m.kickoff_local }}</div><div class="fantasy-grid"><b>{{ m.home }}</b><b>DRAW</b><b>{{ m.away }}</b></div><div class="percentages"><span>{{ m.percentages.HOME }}%</span><span>{{ m.percentages.DRAW }}%</span><span>{{ m.percentages.AWAY }}%</span></div><div class="percent-track"><span class="home-share" style="width:{{ m.percentages.HOME }}%"></span><span class="draw-share" style="width:{{ m.percentages.DRAW }}%"></span><span class="away-share" style="width:{{ m.percentages.AWAY }}%"></span></div><div class="radio-grid">{% for value in ['HOME','DRAW','AWAY'] %}<label title="{{ value }}"><input type="radio" name="pick_{{ m.id }}" value="{{ value }}" required {% if m.pick==value %}checked{% endif %}>{% if value=='HOME' %}{{ m.home }}{% elif value=='AWAY' %}{{ m.away }}{% else %}Draw{% endif %}</label>{% endfor %}</div></div>{% endfor %}<button style="width:100%" type="submit">Confirm Your Predictions</button></form>{% else %}<p class="small">No upcoming matches are available for predictions.</p>{% endif %}</section>
    <section class="slide"><h3>Games &amp; Points</h3><p class="small">Your personal performance and prediction history.</p><div class="stats-grid">{% for value,label in [(stats.completed,'Games Played'),(stats.total_points,'Total Points'),(stats.wins,'Wins'),(stats.draws,'Draws'),(stats.losses,'Losses')] %}<div class="stat"><strong>{{ value }}</strong>{{ label }}</div>{% endfor %}</div><h3>My Prediction History</h3>{% for p in my_rows[:20] %}<div class="result"><span><b>{{ p.home_team }} vs {{ p.away_team }}</b><br><small class="small">{{ p.pick }}</small></span><b>{% if p.points is none %}Pending{% elif p.points==3 %}+3 pts{% else %}0 pts{% endif %}</b></div>{% else %}<p class="small">No predictions made yet.</p>{% endfor %}</section>
    <section class="slide"><h3>🏆 FF Hub</h3><p class="small">Compete with other Football Hub players and climb the rankings.</p><div style="overflow-x:auto"><table><tr><th>Rank</th><th>Player</th><th>Games</th><th>Wins</th><th>Draws</th><th>Losses</th><th>Points</th></tr>{% for p in leaderboard %}<tr><td>#{{ loop.index }}</td><td>{{ p.username }}</td><td>{{ p.games_played }}</td><td>{{ p.wins }}</td><td>{{ p.draws }}</td><td>{{ p.losses }}</td><td><strong>{{ p.points }}</strong></td></tr>{% else %}<tr><td colspan="7">No leaderboard entries yet.</td></tr>{% endfor %}</table></div></section></div>
    <script>(function(){const s=document.getElementById('fantasySlider'),tabs=document.querySelectorAll('.fantasy-tabs .tab');if(!s)return;function active(i){tabs.forEach((t,n)=>t.classList.toggle('active',n===i));}tabs.forEach(t=>t.addEventListener('click',()=>{const i=+t.dataset.index;s.scrollTo({left:i*s.clientWidth,behavior:'smooth'});active(i);}));let timer;s.addEventListener('scroll',()=>{clearTimeout(timer);timer=setTimeout(()=>active(Math.max(0,Math.min(2,Math.round(s.scrollLeft/s.clientWidth)))),80);});})();</script>"""
    return page("Fantasy",content,error=error,fantasy_matches=fantasy_matches,selected=selected,previous_week=previous_week,next_week=next_week,stats=stats,my_rows=my_rows,leaderboard=leaderboard)


@app.route("/clubs",methods=["GET","POST"])
@login_required
def clubs():
    data,error=football_api(f"/competitions/{COMPETITION}/teams"); teams=(data or {}).get("teams",[])
    if request.method=="POST":
        try: team_id=int(request.form.get("team_id",""))
        except ValueError: team_id=0
        team=next((t for t in teams if t.get("id")==team_id),None)
        if team:
            with get_db() as db: db.execute("""INSERT INTO follows(user_id,team_id,team_name,crest) VALUES(%s,%s,%s,%s) ON CONFLICT(user_id,team_id) DO UPDATE SET team_name=EXCLUDED.team_name,crest=EXCLUDED.crest""",(session["user_id"],team["id"],team["name"],team.get("crest")))
            flash(f"You are now following {team['name']}.","success")
        else: flash("Please choose a valid Premier League club.","error")
        return redirect(url_for("clubs"))
    with get_db() as db: followed=db.execute("SELECT * FROM follows WHERE user_id=%s ORDER BY team_name",(session["user_id"],)).fetchall()
    names={t["team_name"] for t in followed}; all_matches,fixture_error=get_fixtures()
    updates=[m for m in all_matches if m.get("homeTeam",{}).get("name") in names or m.get("awayTeam",{}).get("name") in names]
    kenya_tz = timezone(timedelta(hours=3))
    for match in updates:
        try:
            match["kickoff_local"] = datetime.fromisoformat(match.get("utcDate", "").replace("Z", "+00:00")).astimezone(kenya_tz).strftime("%H:%M")
        except (ValueError, TypeError):
            match["kickoff_local"] = "--:--"
    content="""<section class="panel"><h2>💚 Follow your club</h2>{% if error %}<div class="flash warning">{{ error }}</div>{% endif %}<form method="post"><label>Premier League club</label><select name="team_id" required><option value="">Select a club</option>{% for t in teams %}<option value="{{ t.id }}">{{ t.name }}</option>{% endfor %}</select><button>Follow club</button></form></section><section class="panel"><h2>My followed clubs</h2>{% for t in followed %}<div class="result"><b>{{ t.team_name }}</b><form method="post" action="{{ url_for('unfollow',team_id=t.team_id) }}"><button class="secondary">Unfollow</button></form></div>{% else %}<p class="small">You are not following any clubs yet.</p>{% endfor %}</section><section class="panel"><h2>📣 Updates for my clubs</h2>{% if fixture_error %}<p class="small">{{ fixture_error }}</p>{% endif %}{% for m in updates %}<div class="result"><span>{{ m.homeTeam.name }} v {{ m.awayTeam.name }}<br><small class="small">{{ m.kickoff_local }}</small></span><span class="tag">{{ m.status }} · {% if m.status=='FINISHED' %}{{ (m.score.fullTime or {}).get('home','-') }}-{{ (m.score.fullTime or {}).get('away','-') }}{% endif %}</span></div>{% else %}<p class="small">Follow a club to see its fixtures and results here.</p>{% endfor %}</section>"""
    return page("Clubs",content,teams=teams,followed=followed,error=error,updates=updates,fixture_error=fixture_error)


@app.route("/unfollow/<int:team_id>",methods=["POST"])
@login_required
def unfollow(team_id):
    with get_db() as db: db.execute("DELETE FROM follows WHERE user_id=%s AND team_id=%s",(session["user_id"],team_id))
    flash("Club removed from your followed teams.","success"); return redirect(url_for("clubs"))


@app.route("/leagues",methods=["GET","POST"])
@login_required
def leagues():
    if request.method=="POST":
        name=request.form.get("name","").strip(); visibility=request.form.get("visibility","public")
        if not 3<=len(name)<=40 or visibility not in ("public","private"):
            flash("Use a league name of 3–40 characters and choose a valid league type.","error"); return redirect(url_for("leagues"))
        code=secrets.token_urlsafe(8)
        with get_db() as db:
            league=db.execute("INSERT INTO leagues(name,owner_id,visibility,invite_code) VALUES(%s,%s,%s,%s) RETURNING id",(name,session["user_id"],visibility,code)).fetchone()
            db.execute("INSERT INTO league_members(league_id,user_id) VALUES(%s,%s) ON CONFLICT DO NOTHING",(league["id"],session["user_id"]))
        flash("Your league has been created!","success"); return redirect(url_for("league_detail",league_id=league["id"]))
    with get_db() as db:
        mine=db.execute("""SELECT l.*,(SELECT COUNT(*) FROM league_members x WHERE x.league_id=l.id) AS member_count,
            (SELECT 1+COUNT(*) FROM league_members x LEFT JOIN predictions p ON p.user_id=x.user_id
             WHERE x.league_id=l.id GROUP BY x.user_id
             HAVING x.user_id=%s) AS my_rank
            FROM leagues l JOIN league_members lm ON lm.league_id=l.id
            WHERE lm.user_id=%s ORDER BY l.created_at DESC""",(session["user_id"],session["user_id"])).fetchall()
        public=db.execute("""SELECT l.*,(SELECT COUNT(*) FROM league_members x WHERE x.league_id=l.id) AS member_count
            FROM leagues l WHERE l.visibility='public' AND NOT EXISTS
            (SELECT 1 FROM league_members x WHERE x.league_id=l.id AND x.user_id=%s)
            ORDER BY l.created_at DESC""",(session["user_id"],)).fetchall()
    content="""<section class="panel"><h2>🏆 Create a League</h2><form method="post"><label>League name</label><input name="name" minlength="3" maxlength="40" required><label>League type</label><select name="visibility"><option value="public">Public league</option><option value="private">Private league</option></select><button>+ Create League</button></form></section><section class="panel"><h2>My Leagues</h2>{% for l in mine %}<div class="result"><span><b>{{ l.name }}</b><br><small class="small">{{ l.visibility|title }} · {{ l.member_count }} members</small></span><a class="btn" href="{{ url_for('league_detail',league_id=l.id) }}">Open</a></div>{% else %}<p class="small">You have not joined any leagues yet.</p>{% endfor %}</section><section class="panel"><h2>🌍 Discover Public Leagues</h2>{% for l in public %}<div class="result"><span><b>{{ l.name }}</b><br><small class="small">{{ l.member_count }} members</small></span><form method="post" action="{{ url_for('join_league',invite_code=l.invite_code) }}"><button>Join</button></form></div>{% else %}<p class="small">No public leagues available.</p>{% endfor %}</section><section class="panel"><h2>🏆 FF Hub</h2><p class="small">Your Football Hub community rankings and prediction points.</p><a class="btn" href="{{ url_for('predictions') }}">Open FF Hub</a></section>"""
    return page("Leagues",content,mine=mine,public=public)


@app.route("/league/join/<invite_code>",methods=["GET","POST"])
def join_league(invite_code):
    with get_db() as db: league=db.execute("SELECT id,name,visibility FROM leagues WHERE invite_code=%s",(invite_code,)).fetchone()
    if not league:
        flash("This league invitation link is invalid.","error"); return redirect(url_for("leagues" if session.get("user_id") else "login"))
    if not session.get("user_id"):
        session["pending_invite_code"]=invite_code
        flash(f"Log in or create an account to join {league['name']}.","warning")
        return redirect(url_for("login"))
    if request.method=="GET":
        content="""<section class="panel auth"><h2>Join {{ league.name }}</h2><p>You have been invited to join this {{ league.visibility }} league.</p><form method="post"><button type="submit">Join League</button></form><a href="{{ url_for('leagues') }}">Maybe later</a></section>"""
        return page("Join League",content,league=league)
    with get_db() as db:
        db.execute("INSERT INTO league_members(league_id,user_id) VALUES(%s,%s) ON CONFLICT(league_id,user_id) DO NOTHING",(league["id"],session["user_id"]))
    session.pop("pending_invite_code",None); flash("You have joined the league!","success")
    return redirect(url_for("league_detail",league_id=league["id"]))


@app.route("/league/<int:league_id>")
@login_required
def league_detail(league_id):
    page_number=max(1,request.args.get("page",1,type=int)); offset=(page_number-1)*100
    show_all = request.args.get("members") == "all"
    tab=request.args.get("tab","leaderboard"); tab=tab if tab in ("leaderboard","my-predictions") else "leaderboard"
    with get_db() as db:
        league=db.execute("SELECT l.*,u.username AS owner_name FROM leagues l JOIN users u ON u.id=l.owner_id WHERE l.id=%s",(league_id,)).fetchone()
        if not league: abort(404)
        member=db.execute("SELECT 1 FROM league_members WHERE league_id=%s AND user_id=%s",(league_id,session["user_id"])).fetchone()
        if not member:
            if league["visibility"]=="public": flash("Join this public league to view its details.","warning"); return redirect(url_for("leagues"))
            abort(403)
        total=db.execute("SELECT COUNT(*) FROM league_members WHERE league_id=%s",(league_id,)).fetchone()[0]
        leaderboard=db.execute("""SELECT u.username,COALESCE(SUM(p.points),0) AS points,
            COUNT(p.id) FILTER(WHERE p.points IS NOT NULL) AS predictions
            FROM league_members lm JOIN users u ON u.id=lm.user_id
            LEFT JOIN predictions p ON p.user_id=lm.user_id WHERE lm.league_id=%s
            GROUP BY u.id,u.username ORDER BY points DESC,predictions DESC,u.username LIMIT 100 OFFSET %s""",(league_id,offset)).fetchall()
        my_predictions=db.execute("SELECT * FROM predictions WHERE user_id=%s ORDER BY kickoff DESC",(session["user_id"],)).fetchall()
        members=db.execute("""SELECT u.username,COALESCE(SUM(p.points),0) AS points,
            COUNT(p.id) FILTER(WHERE p.points IS NOT NULL) AS predictions
            FROM league_members lm JOIN users u ON u.id=lm.user_id
            LEFT JOIN predictions p ON p.user_id=lm.user_id
            WHERE lm.league_id=%s GROUP BY u.id,u.username
            ORDER BY points DESC,predictions DESC,u.username LIMIT 99""",(league_id,)).fetchall()
    invite_link=url_for("join_league",invite_code=league["invite_code"],_external=True)
    content="""<section class="panel"><h2>🏆 {{ league.name }}</h2><p class="small">{{ league.visibility|title }} league · {{ total }} members · Created by {{ league.owner_name }}</p><label>Invitation link</label><input value="{{ invite_link }}" readonly onclick="this.select()"><p class="small">Share this link. Recipients can log in or register before joining.</p></section><section class="panel"><h2>FF Hub — League Members</h2><p class="small">Showing {{ members|length if show_all else [members|length,5]|min }} of up to 99 members</p>{% for p in (members if show_all else members[:5]) %}<div class="result"><span><b>#{{ loop.index }} {{ p.username }}</b><br><small class="small">{{ p.predictions }} completed predictions</small></span><b class="score">{{ p.points }} pts</b></div>{% else %}<p class="small">No members yet.</p>{% endfor %}{% if members|length>5 %}{% if show_all %}<a class="btn secondary" href="{{ url_for('league_detail',league_id=league.id) }}">Show top 5</a>{% else %}<a class="btn" href="{{ url_for('league_detail',league_id=league.id,members='all') }}">See All Members</a>{% endif %}{% endif %}</section><section class="panel"><p><a class="btn" href="{{ url_for('league_detail',league_id=league.id,tab='leaderboard') }}">Leaderboard</a> <a class="btn secondary" href="{{ url_for('league_detail',league_id=league.id,tab='my-predictions') }}">My Predictions</a></p>{% if tab=='leaderboard' %}<h2>League Leaderboard</h2><div style="overflow-x:auto"><table><tr><th>#</th><th>Player</th><th>Completed</th><th>Points</th></tr>{% for p in leaderboard %}<tr><td>{{ offset+loop.index }}</td><td>{{ p.username }}</td><td>{{ p.predictions }}</td><td><strong>{{ p.points }}</strong></td></tr>{% else %}<tr><td colspan="4">No members found.</td></tr>{% endfor %}</table></div><p>{% if page_number>1 %}<a class="btn secondary" href="{{ url_for('league_detail',league_id=league.id,page=page_number-1) }}">Previous</a>{% endif %} <span class="small">Page {{ page_number }}</span> {% if offset+100<total %}<a class="btn" href="{{ url_for('league_detail',league_id=league.id,page=page_number+1) }}">Next</a>{% endif %}</p>{% else %}<h2>My Predictions</h2>{% for p in my_predictions %}<div class="result"><span>{{ p.home_team }} v {{ p.away_team }}</span><span class="tag">{{ p.pick }} · {{ p.points if p.points is not none else 'Pending' }}</span></div>{% else %}<p class="small">You have not made any predictions yet.</p>{% endfor %}{% endif %}</section>"""
    return page("League",content,league=league,total=total,leaderboard=leaderboard,my_predictions=my_predictions,members=members,show_all=show_all,invite_link=invite_link,tab=tab,page_number=page_number,offset=offset)


@app.route("/news")
def news_page():
    with get_db() as db: news=db.execute("SELECT * FROM news ORDER BY id DESC").fetchall()
    return page("News","<section class='panel'><h2>📰 Football Hub news</h2>{% for n in news %}<article><h3>{{ n.title }}</h3><p class='news'>{{ n.body }}</p><small class='small'>{{ n.created_at }}</small></article>{% else %}<p class='small'>No news published yet.</p>{% endfor %}</section>",news=news)


@app.route("/settings")
@login_required
def settings():
    content="""<section class="panel"><h2>⚙️ Settings</h2><p>Manage your Football Hub account.</p><div class="result"><b>Profile</b><a class="btn" href="{{ url_for('profile') }}">Open</a></div><div class="result"><b>Clubs</b><a class="btn" href="{{ url_for('clubs') }}">Manage</a></div><div class="result"><b>Logout</b><form method="post" action="{{ url_for('logout') }}"><button class="secondary">Logout</button></form></div></section>"""
    return page("Settings",content)


@app.route("/profile")
@login_required
def profile():
    with get_db() as db:
        user=db.execute("SELECT username,email,role FROM users WHERE id=%s",(session["user_id"],)).fetchone()
        followed=db.execute("SELECT team_name FROM follows WHERE user_id=%s ORDER BY team_name",(session["user_id"],)).fetchall()
        score=db.execute("SELECT COALESCE(SUM(points),0) FROM predictions WHERE user_id=%s",(session["user_id"],)).fetchone()[0]
        count=db.execute("SELECT COUNT(*) FROM predictions WHERE user_id=%s",(session["user_id"],)).fetchone()[0]
    content="""<section class="panel"><h2>My Football Hub profile</h2><h3>{{ user.username }}</h3><p>{{ user.email }}</p><span class="tag">{{ user.role }}</span><div class="grid"><div><h3>{{ score }}</h3><p class="small">Fantasy points</p></div><div><h3>{{ count }}</h3><p class="small">Predictions made</p></div></div><h3>Followed clubs</h3>{% for t in followed %}<span class="tag">{{ t.team_name }}</span> {% else %}<p class="small">No clubs followed yet.</p>{% endfor %}</section>"""
    return page("My Profile",content,user=user,followed=followed,score=score,count=count)


@app.route("/admin",methods=["GET","POST"])
@admin_required
def admin():
    if request.method=="POST":
        title=request.form.get("title","").strip(); body=request.form.get("body","").strip()
        if title and body:
            with get_db() as db: db.execute("INSERT INTO news(title,body) VALUES(%s,%s)",(title[:140],body[:5000]))
            flash("News article published.","success")
        else: flash("Enter both a title and news text.","error")
        return redirect(url_for("admin"))
    with get_db() as db:
        news=db.execute("SELECT * FROM news ORDER BY id DESC",()).fetchall()
        users=db.execute("SELECT username,email,role FROM users ORDER BY id DESC",()).fetchall()
        matches=db.execute("SELECT * FROM matches ORDER BY id DESC",()).fetchall()
    content="""<section class="panel"><h2>⚙️ Admin dashboard</h2><form method="post"><label>News headline</label><input name="title" maxlength="140" required><label>News article</label><textarea name="body" required></textarea><button>Publish news</button></form></section><div class="grid"><section class="panel"><h2>Registered users</h2>{% for u in users %}<div class="result"><span>{{ u.username }}<br><small class="small">{{ u.email }}</small></span><span class="tag">{{ u.role }}</span></div>{% else %}<p class="small">No users yet.</p>{% endfor %}</section><section class="panel"><h2>Published news</h2>{% for n in news %}<div class="result"><span>{{ n.title }}</span><form method="post" action="{{ url_for('delete_news',news_id=n.id) }}"><button class="secondary">Delete</button></form></div>{% else %}<p class="small">No news yet.</p>{% endfor %}</section></div><section class="panel"><h2>Legacy manual match results</h2>{% for m in matches %}<div class="result"><span>{{ m.home_team }} {{ m.home_score }} - {{ m.away_score }} {{ m.away_team }}</span><form method="post" action="{{ url_for('delete_match',match_id=m.id) }}"><button class="secondary">Delete</button></form></div>{% else %}<p class="small">No manual results saved.</p>{% endfor %}</section>"""
    return page("Admin",content,news=news,users=users,matches=matches)


@app.route("/admin/news/delete/<int:news_id>",methods=["POST"])
@admin_required
def delete_news(news_id):
    with get_db() as db: db.execute("DELETE FROM news WHERE id=%s",(news_id,))
    flash("News article deleted.","success"); return redirect(url_for("admin"))


@app.route("/register",methods=["GET","POST"])
def register():
    if session.get("user_id"):
        return redirect(url_for("home"))
    if request.method == "POST":
        username = request.form.get("username", "").strip()
        email = request.form.get("email", "").strip().lower()
        password = request.form.get("password", "")
        valid_password = (len(password) >= 8 and bool(re.search(r"[A-Za-z]", password))
                          and bool(re.search(r"[0-9]", password)))
        if len(username) < 3 or len(username) > 30 or not re.fullmatch(r"[^\s@]+@[^\s@]+\.[^\s@]+", email):
            flash("Enter a username of 3–30 characters and a valid email address.", "error")
        elif not valid_password:
            flash("Password must be at least 8 characters and contain both letters and numbers.", "error")
        else:
            try:
                with get_db() as db:
                    user = db.execute("INSERT INTO users(username,email,password_hash,role) VALUES(%s,%s,%s,'viewer') RETURNING id,username,role",
                                      (username, email, generate_password_hash(password))).fetchone()
                    db.execute("UPDATE users SET last_login_at=NOW() WHERE id=%s", (user["id"],))
                invite = session.get("pending_invite_code")
                session.clear()
                session.permanent = True
                session["user_id"] = user["id"]
                session["username"] = user["username"]
                session["role"] = user["role"]
                if invite:
                    session["pending_invite_code"] = invite
                    flash(f"Welcome, {username}! Your account is ready. Continue to join your invited league.", "success")
                    return redirect(url_for("join_league", invite_code=invite))
                flash(f"Welcome, {username}! Your account is ready.", "success")
                return redirect(url_for("home"))
            except psycopg2.IntegrityError:
                flash("That username or email is already registered.", "error")
    content = """<section class="panel auth"><h2>Create your account</h2><form method="post" id="registerForm"><label>Username</label><input name="username" required minlength="3" maxlength="30" autocomplete="username"><label>Email address</label><input type="email" name="email" required autocomplete="email"><label>Password</label><input id="newPassword" type="password" name="password" required minlength="8" autocomplete="new-password"><div class="password-meter"><span id="passwordBar"></span></div><p class="password-hint" id="passwordHint">Use at least 8 characters, including letters and numbers.</p><button type="submit">Create account</button></form><p class="small">Already registered? <a href="{{ url_for('login') }}">Sign in</a></p></section>
    <script>(function(){const input=document.getElementById('newPassword'),bar=document.getElementById('passwordBar'),hint=document.getElementById('passwordHint'),form=document.getElementById('registerForm');if(!input)return;function check(){const v=input.value, length=v.length>=8, letters=/[A-Za-z]/.test(v), numbers=/[0-9]/.test(v), strong=length&&letters&&numbers, extra=strong&&v.length>=12&&/[^A-Za-z0-9]/.test(v);bar.style.width=(length?40:Math.min(35,v.length*4))+(letters&&numbers?60:0)+'%';bar.style.background=extra?'#20b978':strong?'#78c96b':'#d45c63';hint.textContent=strong?(extra?'Strong password.':'Good password.'):'Password needs '+(!length?'at least 8 characters':'')+(!length&&(!letters||!numbers)?', ':'')+(!letters?'letters':'')+(!letters&&!numbers?', ':'')+(!numbers?'numbers':'')+'.';return strong;}input.addEventListener('input',check);form.addEventListener('submit',e=>{if(!check()){e.preventDefault();hint.textContent='Please meet all password requirements before creating your account.';}});})();</script>"""
    return page("Create account", content)


@app.route("/login",methods=["GET","POST"])
def login():
    if request.method=="POST":
        username=request.form.get("username","").strip(); password=request.form.get("password","")
        with get_db() as db:
            user=db.execute("SELECT * FROM users WHERE username=%s",(username,)).fetchone()
            valid_login = bool(user and check_password_hash(user["password_hash"], password))
            if valid_login:
                first_login = user["last_login_at"] is None
                db.execute("UPDATE users SET last_login_at=NOW() WHERE id=%s", (user["id"],))
            else:
                first_login = False
        if valid_login:
            invite=session.get("pending_invite_code")
            session.clear(); session.permanent=True
            session["user_id"]=user["id"]; session["username"]=user["username"]; session["role"]=user["role"]
            flash(("Welcome" if first_login else "Welcome back")+f", {user['username']}!","success")
            if invite: return redirect(url_for("join_league",invite_code=invite))
            target=request.args.get("next","")
            if target.startswith("/") and not target.startswith("//"): return redirect(target)
            return redirect(url_for("home"))
        flash("Incorrect username or password.","error")
    content="""<section class="panel auth"><h2>Log in</h2><form method="post"><label>Username</label><input name="username" required><label>Password</label><input type="password" name="password" required><button>Log in</button></form><p>New here? <a href="{{ url_for('register') }}">Create an account</a></p></section>"""
    return page("Login",content)


@app.route("/logout",methods=["POST"])
def logout():
    session.clear(); flash("You have logged out.","success"); return redirect(url_for("home"))


@app.route("/delete/<int:match_id>",methods=["POST"])
@admin_required
def delete_match(match_id):
    with get_db() as db: db.execute("DELETE FROM matches WHERE id=%s",(match_id,))
    flash("Manual match result deleted.","success"); return redirect(url_for("admin"))


@app.errorhandler(403)
def forbidden(_error):
    return page("Access denied","<section class='panel'><h2>403 — Access denied</h2><p>Your account cannot access this page.</p><a class='btn' href='/'>Back to home</a></section>"),403


@app.errorhandler(404)
def not_found(_error):
    return page("Not found","<section class='panel'><h2>404 — Page not found</h2><a class='btn' href='/'>Back to home</a></section>"),404


if __name__ == "__main__":
    app.run(host="0.0.0.0",port=int(os.environ.get("PORT",10000)))
