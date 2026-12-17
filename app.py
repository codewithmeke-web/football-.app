import os
import re
import secrets
import time
from contextlib import contextmanager
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from functools import wraps
from threading import Lock, Thread

import psycopg2
import requests
from psycopg2.extras import DictCursor
from flask import Flask, request, redirect, url_for, session, flash, render_template_string, abort, jsonify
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
_api_request_locks = {}
_scores_sync_time = 0
_scores_sync_lock = Lock()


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
        # Additive migrations: preserve all existing users, leagues and predictions.
        db.execute("ALTER TABLE predictions ADD COLUMN IF NOT EXISTS matchday INTEGER")
        db.execute("""CREATE TABLE IF NOT EXISTS h2h_leagues (
            id BIGSERIAL PRIMARY KEY, name TEXT NOT NULL,
            owner_id BIGINT NOT NULL REFERENCES users(id),
            invite_code TEXT UNIQUE NOT NULL,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)""")
        db.execute("""CREATE TABLE IF NOT EXISTS h2h_members (
            h2h_league_id BIGINT NOT NULL REFERENCES h2h_leagues(id) ON DELETE CASCADE,
            user_id BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            joined_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY(h2h_league_id,user_id))""")
        db.execute("""CREATE TABLE IF NOT EXISTS h2h_results (
            id BIGSERIAL PRIMARY KEY,
            h2h_league_id BIGINT NOT NULL REFERENCES h2h_leagues(id) ON DELETE CASCADE,
            matchday INTEGER NOT NULL,
            player_a BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            player_b BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            correct_a INTEGER NOT NULL DEFAULT 0, correct_b INTEGER NOT NULL DEFAULT 0,
            points_a INTEGER NOT NULL DEFAULT 0, points_b INTEGER NOT NULL DEFAULT 0,
            UNIQUE(h2h_league_id,matchday,player_a,player_b))""")
        db.execute("""CREATE TABLE IF NOT EXISTS h2h_cups (
            id BIGSERIAL PRIMARY KEY,
            h2h_league_id BIGINT NOT NULL REFERENCES h2h_leagues(id) ON DELETE CASCADE,
            user_id BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            season_label TEXT NOT NULL, awarded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            UNIQUE(h2h_league_id,season_label))""")
        db.execute("""CREATE TABLE IF NOT EXISTS h2h_messages (
            id BIGSERIAL PRIMARY KEY,
            h2h_league_id BIGINT NOT NULL REFERENCES h2h_leagues(id) ON DELETE CASCADE,
            user_id BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            message TEXT NOT NULL, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)""")
        db.execute("""CREATE TABLE IF NOT EXISTS league_messages (
            id BIGSERIAL PRIMARY KEY,
            league_id BIGINT NOT NULL REFERENCES leagues(id) ON DELETE CASCADE,
            user_id BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            message TEXT NOT NULL, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)""")
        db.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS last_login_at TIMESTAMPTZ")
        db.execute("""CREATE TABLE IF NOT EXISTS league_rank_snapshots (
            competition_type TEXT NOT NULL CHECK(competition_type IN ('classic','h2h')),
            competition_id BIGINT NOT NULL,
            user_id BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            rank INTEGER NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY(competition_type,competition_id,user_id))""")
        db.execute("CREATE INDEX IF NOT EXISTS idx_league_rank_snapshots_user ON league_rank_snapshots(user_id,competition_type)")
        db.execute("""CREATE TABLE IF NOT EXISTS notifications (
            id BIGSERIAL PRIMARY KEY,
            user_id BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            category TEXT NOT NULL DEFAULT 'general', title TEXT NOT NULL,
            body TEXT NOT NULL, target_url TEXT, event_key TEXT NOT NULL,
            is_read BOOLEAN NOT NULL DEFAULT FALSE,
            created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
            UNIQUE(user_id,event_key))""")
        db.execute("CREATE INDEX IF NOT EXISTS idx_notifications_user_recent ON notifications(user_id,created_at DESC)")

        # Additive indexes for the most frequently filtered and sorted queries.
        # These improve lookups without changing or deleting any existing records.
        db.execute("CREATE INDEX IF NOT EXISTS idx_predictions_match_id ON predictions(match_id)")
        db.execute("CREATE INDEX IF NOT EXISTS idx_predictions_user_matchday ON predictions(user_id,matchday)")
        db.execute("CREATE INDEX IF NOT EXISTS idx_predictions_user_kickoff ON predictions(user_id,kickoff DESC)")
        db.execute("CREATE INDEX IF NOT EXISTS idx_league_members_user_id ON league_members(user_id,league_id)")
        db.execute("CREATE INDEX IF NOT EXISTS idx_h2h_members_user_id ON h2h_members(user_id,h2h_league_id)")
        db.execute("CREATE INDEX IF NOT EXISTS idx_h2h_results_league_player_a ON h2h_results(h2h_league_id,player_a)")
        db.execute("CREATE INDEX IF NOT EXISTS idx_h2h_results_league_player_b ON h2h_results(h2h_league_id,player_b)")
        db.execute("CREATE INDEX IF NOT EXISTS idx_h2h_messages_league_recent ON h2h_messages(h2h_league_id,id DESC)")
        db.execute("CREATE INDEX IF NOT EXISTS idx_league_messages_league_recent ON league_messages(league_id,id DESC)")
        db.execute("CREATE INDEX IF NOT EXISTS idx_h2h_cups_user_recent ON h2h_cups(user_id,awarded_at DESC)")
        db.execute("CREATE INDEX IF NOT EXISTS idx_follows_user_team ON follows(user_id,team_name)")
        db.execute("CREATE INDEX IF NOT EXISTS idx_leagues_invite_upper ON leagues(UPPER(invite_code))")
        db.execute("CREATE INDEX IF NOT EXISTS idx_h2h_leagues_invite_upper ON h2h_leagues(UPPER(invite_code))")

        # Football Fortnightly Challenge: separate tables keep normal Fantasy picks untouched.
        db.execute("""CREATE TABLE IF NOT EXISTS challenge_rounds (
            id BIGSERIAL PRIMARY KEY, starts_at TIMESTAMPTZ NOT NULL,
            ends_at TIMESTAMPTZ NOT NULL, status TEXT NOT NULL DEFAULT 'OPEN',
            created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP)""")
        db.execute("""CREATE TABLE IF NOT EXISTS challenge_members (
            user_id BIGINT PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
            joined_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP)""")
        db.execute("""CREATE TABLE IF NOT EXISTS challenge_matches (
            id BIGSERIAL PRIMARY KEY,
            round_id BIGINT NOT NULL REFERENCES challenge_rounds(id) ON DELETE CASCADE,
            match_id BIGINT NOT NULL, home_team TEXT NOT NULL, away_team TEXT NOT NULL,
            kickoff TIMESTAMPTZ NOT NULL, status TEXT NOT NULL DEFAULT 'SCHEDULED',
            UNIQUE(round_id,match_id))""")
        db.execute("""CREATE TABLE IF NOT EXISTS challenge_picks (
            id BIGSERIAL PRIMARY KEY,
            round_id BIGINT NOT NULL REFERENCES challenge_rounds(id) ON DELETE CASCADE,
            user_id BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            match_id BIGINT NOT NULL, pick TEXT NOT NULL CHECK(pick IN ('HOME','DRAW','AWAY')),
            points INTEGER, created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
            UNIQUE(round_id,user_id,match_id))""")
        db.execute("""CREATE TABLE IF NOT EXISTS challenge_titles (
            id BIGSERIAL PRIMARY KEY,
            round_id BIGINT NOT NULL REFERENCES challenge_rounds(id) ON DELETE CASCADE,
            user_id BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            title TEXT NOT NULL DEFAULT 'Fortnightly Champion',
            awarded_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
            UNIQUE(round_id,user_id))""")
        db.execute("CREATE INDEX IF NOT EXISTS idx_challenge_matches_round ON challenge_matches(round_id,kickoff)")
        db.execute("CREATE INDEX IF NOT EXISTS idx_challenge_picks_round_user ON challenge_picks(round_id,user_id)")
        db.execute("CREATE INDEX IF NOT EXISTS idx_challenge_titles_user ON challenge_titles(user_id,awarded_at DESC)")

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


def _api_cache_ttl(path):
    """Keep live scores fresher while caching slower-changing PL data longer."""
    if path == f"/competitions/{COMPETITION}/matches":
        return 90
    if path == f"/competitions/{COMPETITION}/standings":
        return 900
    if path.startswith("/matches/"):
        return 300
    if path.startswith("/teams/") and path.endswith("/matches"):
        return 1800
    return API_CACHE_SECONDS


def football_api(path, params=None):
    if not FOOTBALL_API_KEY:
        return None, "Football API key is not configured in Render."
    params = params or {}
    key = (path, tuple(sorted(params.items())))
    now = time.time()
    ttl = _api_cache_ttl(path)
    with _api_lock:
        cached = _api_cache.get(key)
        if cached:
            if now - cached["time"] < ttl:
                return cached["data"], None
            # Serve the last good response immediately while one background
            # refresh updates it. Page navigation never waits for this refresh.
            if now - cached.get("refreshing_at", 0) > 60:
                cached["refreshing_at"] = now
                Thread(target=_refresh_api_cache, args=(key, path, params), daemon=True).start()
            return cached["data"], None
        # If several visitors open the same page together on a cold cache,
        # only one of them should call the football-data.org endpoint.
        request_lock = _api_request_locks.setdefault(key, Lock())

    try:
        with request_lock:
            # Another request may have filled the cache while this one waited.
            with _api_lock:
                cached = _api_cache.get(key)
                if cached:
                    return cached["data"], None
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


def create_notification(db, user_id, category, title, body, event_key, target_url=None):
    """Store one deduplicated in-app notification for a user."""
    db.execute("""INSERT INTO notifications(user_id,category,title,body,target_url,event_key)
        VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT(user_id,event_key) DO NOTHING""",
        (user_id, category, title[:120], body[:500], target_url, event_key[:220]))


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
        finished.append((actual, int(match["id"]), int(match.get("matchday") or 0)))
    if not finished:
        return
    with get_db() as db:
        for actual, match_id, matchday in finished:
            db.execute("""UPDATE predictions SET points=CASE WHEN pick=%s THEN 3 ELSE 0 END,
                         matchday=CASE WHEN matchday IS NULL OR matchday=0 THEN %s ELSE matchday END
                         WHERE match_id=%s AND (points IS DISTINCT FROM CASE WHEN pick=%s THEN 3 ELSE 0 END
                         OR matchday IS NULL OR matchday=0)""",
                       (actual, matchday, match_id, actual))
            predicted=db.execute("SELECT user_id,home_team,away_team,pick FROM predictions WHERE match_id=%s",(match_id,)).fetchall()
            for row in predicted:
                outcome = "Correct prediction — +3 points." if row["pick"]==actual else "Your prediction was incorrect — 0 points."
                create_notification(db,row["user_id"],"results","Match result confirmed",
                    f"{row['home_team']} vs {row['away_team']}: {outcome}",
                    f"result:{match_id}","/predictions")


def _run_score_sync(matches):
    """Run score and Head-to-Head database updates away from the page request."""
    try:
        try:
            sync_prediction_scores(matches)
        except Exception as exc:
            app.logger.exception("Prediction score sync failed: %s", exc)

        try:
            sync_h2h_results(matches)
        except Exception as exc:
            app.logger.exception("Head-to-Head sync failed: %s", exc)
    finally:
        _scores_sync_lock.release()


def get_fixtures():
    today = datetime.now(timezone.utc).date()
    season = today.year if today.month >= 7 else today.year - 1
    data, error = football_api(f"/competitions/{COMPETITION}/matches", {"season": season})
    matches = (data or {}).get("matches", [])

    # Never make a visitor wait for database scoring work. Only one sync thread
    # is allowed per app process, and requests are throttled to once per minute.
    global _scores_sync_time
    now = time.time()
    if matches and now - _scores_sync_time >= 60:
        if _scores_sync_lock.acquire(blocking=False):
            _scores_sync_time = now
            try:
                Thread(target=_run_score_sync, args=(matches,), daemon=True).start()
            except Exception:
                _scores_sync_lock.release()
                _scores_sync_time = 0
                app.logger.exception("Could not start background score synchronisation.")

    return matches, error


def sync_h2h_results(matches):
    """Create one head-to-head result for every pair after a whole PL gameweek finishes."""
    by_week={}
    for match in matches:
        week=match.get("matchday")
        if week is not None:
            by_week.setdefault(int(week),[]).append(match)
    with get_db() as db:
        competitions=db.execute("SELECT id FROM h2h_leagues").fetchall()
        for week,week_matches in by_week.items():
            if not week_matches or any(m.get("status")!="FINISHED" for m in week_matches):
                continue
            for comp in competitions:
                members=db.execute("SELECT user_id FROM h2h_members WHERE h2h_league_id=%s ORDER BY user_id",(comp["id"],)).fetchall()
                ids=[int(m["user_id"]) for m in members]
                if len(ids)<2: continue
                counts=db.execute("""SELECT user_id,COUNT(*) FILTER(WHERE points=3) AS correct,
                    COUNT(*) FILTER(WHERE points IS NOT NULL) AS completed FROM predictions
                    WHERE user_id=ANY(%s) AND matchday=%s GROUP BY user_id""",(ids,week)).fetchall()
                stats={int(r["user_id"]):(int(r["correct"] or 0),int(r["completed"] or 0)) for r in counts}
                for i,a in enumerate(ids):
                    for b in ids[i+1:]:
                        ca,done_a=stats.get(a,(0,0)); cb,done_b=stats.get(b,(0,0))
                        if done_a!=len(week_matches) or done_b!=len(week_matches): continue
                        if ca>cb: pa,pb=3,0
                        elif ca<cb: pa,pb=0,3
                        else: pa,pb=1,1
                        db.execute("""INSERT INTO h2h_results(h2h_league_id,matchday,player_a,player_b,correct_a,correct_b,points_a,points_b)
                            VALUES(%s,%s,%s,%s,%s,%s,%s,%s)
                            ON CONFLICT(h2h_league_id,matchday,player_a,player_b) DO UPDATE SET
                            correct_a=EXCLUDED.correct_a,correct_b=EXCLUDED.correct_b,
                            points_a=EXCLUDED.points_a,points_b=EXCLUDED.points_b""",
                            (comp["id"],week,a,b,ca,cb,pa,pb))


def award_h2h_cups_if_season_ended():
    season_data,_=football_api("/competitions/PL")
    season=(season_data or {}).get("currentSeason") or {}
    end_date=season.get("endDate")
    start_date=season.get("startDate") or str(datetime.now(timezone.utc).year)
    if not end_date or datetime.now(timezone.utc).date().isoformat()<end_date:
        return
    label=start_date[:4]+"/"+str(int(start_date[:4])+1) if len(start_date)>=4 and start_date[:4].isdigit() else start_date
    with get_db() as db:
        competitions=db.execute("SELECT id FROM h2h_leagues").fetchall()
        for comp in competitions:
            cid=comp["id"]
            played=db.execute("SELECT COUNT(*) FROM h2h_results WHERE h2h_league_id=%s",(cid,)).fetchone()[0]
            if not played: continue
            winner=db.execute("""SELECT u.id FROM h2h_members hm JOIN users u ON u.id=hm.user_id
                LEFT JOIN (SELECT user_id,SUM(points) AS pts FROM (
                    SELECT player_a AS user_id,points_a AS points FROM h2h_results WHERE h2h_league_id=%s
                    UNION ALL SELECT player_b AS user_id,points_b AS points FROM h2h_results WHERE h2h_league_id=%s
                ) z GROUP BY user_id) scores ON scores.user_id=u.id
                WHERE hm.h2h_league_id=%s ORDER BY COALESCE(scores.pts,0) DESC,u.username LIMIT 1""",
                (cid,cid,cid)).fetchone()
            if winner:
                db.execute("INSERT INTO h2h_cups(h2h_league_id,user_id,season_label) VALUES(%s,%s,%s) ON CONFLICT(h2h_league_id,season_label) DO NOTHING",
                           (cid,winner["id"],label))


def _challenge_sync(round_row, matches):
    """Update challenge fixtures/results; postponed or cancelled fixtures are removed."""
    if not round_row:
        return
    round_id = int(round_row["id"])
    api_by_id = {int(m["id"]): m for m in matches if m.get("id")}
    with get_db() as db:
        stored = db.execute("SELECT * FROM challenge_matches WHERE round_id=%s ORDER BY kickoff", (round_id,)).fetchall()
        for row in stored:
            live = api_by_id.get(int(row["match_id"]))
            if not live:
                continue
            status = live.get("status", "SCHEDULED")
            if status in ("POSTPONED", "CANCELLED"):
                db.execute("DELETE FROM challenge_picks WHERE round_id=%s AND match_id=%s", (round_id, row["match_id"]))
                db.execute("DELETE FROM challenge_matches WHERE id=%s", (row["id"],))
                continue
            if status == "FINISHED":
                score = (live.get("score") or {}).get("fullTime") or {}
                home, away = score.get("home"), score.get("away")
                if home is not None and away is not None:
                    actual = "DRAW" if home == away else ("HOME" if home > away else "AWAY")
                    db.execute("UPDATE challenge_matches SET status='FINISHED' WHERE id=%s", (row["id"],))
                    db.execute("UPDATE challenge_picks SET points=CASE WHEN pick=%s THEN 3 ELSE 0 END WHERE round_id=%s AND match_id=%s", (actual, round_id, row["match_id"]))
            elif status in ("IN_PLAY", "PAUSED", "LIVE"):
                db.execute("UPDATE challenge_matches SET status=%s WHERE id=%s", (status, row["id"]))
        remaining = db.execute("SELECT COUNT(*) AS total,COUNT(*) FILTER(WHERE status='FINISHED') AS finished FROM challenge_matches WHERE round_id=%s", (round_id,)).fetchone()
        ended = datetime.now(timezone.utc) >= round_row["ends_at"]
        if remaining["total"] and (remaining["finished"] == remaining["total"] or ended):
            db.execute("UPDATE challenge_rounds SET status='COMPLETE' WHERE id=%s", (round_id,))
            leaders = db.execute("""SELECT cm.user_id,COALESCE(SUM(cp.points),0) AS total_points
                FROM challenge_members cm LEFT JOIN challenge_picks cp
                  ON cp.user_id=cm.user_id AND cp.round_id=%s
                GROUP BY cm.user_id ORDER BY total_points DESC,cm.user_id""", (round_id,)).fetchall()
            if leaders:
                best = int(leaders[0]["total_points"] or 0)
                for leader in leaders:
                    if int(leader["total_points"] or 0) != best:
                        break
                    db.execute("INSERT INTO challenge_titles(round_id,user_id,title) VALUES(%s,%s,'Fortnightly Champion') ON CONFLICT(round_id,user_id) DO NOTHING", (round_id, leader["user_id"]))
        elif ended:
            db.execute("UPDATE challenge_rounds SET status='COMPLETE' WHERE id=%s", (round_id,))


def _get_or_create_challenge_round(matches):
    """Create 14-day rounds on demand and select up to ten upcoming Premier League fixtures."""
    now = datetime.now(timezone.utc)
    with get_db() as db:
        current = db.execute("SELECT * FROM challenge_rounds ORDER BY starts_at DESC LIMIT 1").fetchone()
    if current and current["ends_at"] <= now:
        _challenge_sync(current, matches)
        with get_db() as db:
            db.execute("UPDATE challenge_rounds SET status='COMPLETE' WHERE id=%s", (current["id"],))
        current = None
    if not current:
        end = now + timedelta(days=14)
        with get_db() as db:
            current = db.execute("INSERT INTO challenge_rounds(starts_at,ends_at) VALUES(%s,%s) RETURNING *", (now, end)).fetchone()
    # Fill a round with the first ten eligible Premier League fixtures in its 14-day window.
    candidates = []
    for match in matches:
        if match.get("status") not in ("SCHEDULED", "TIMED"):
            continue
        try:
            kickoff = datetime.fromisoformat(match["utcDate"].replace("Z", "+00:00"))
        except (KeyError, ValueError, TypeError):
            continue
        if now < kickoff < current["ends_at"]:
            candidates.append((kickoff, match))
    candidates.sort(key=lambda item: item[0])
    with get_db() as db:
        existing = db.execute("SELECT COUNT(*) FROM challenge_matches WHERE round_id=%s", (current["id"],)).fetchone()[0]
        for kickoff, match in candidates:
            if existing >= 10:
                break
            inserted = db.execute("""INSERT INTO challenge_matches(round_id,match_id,home_team,away_team,kickoff)
                VALUES(%s,%s,%s,%s,%s) ON CONFLICT(round_id,match_id) DO NOTHING RETURNING id""",
                (current["id"], int(match["id"]), match["homeTeam"]["name"], match["awayTeam"]["name"], kickoff)).fetchone()
            if inserted:
                existing += 1
    return current


PAGE = """<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="google-site-verification" content="DYBh16ZsNKAZpLUhejXtcIW8Y7oqJf9UJybN-1HC8SE" />
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="google-adsense-account" content="ca-pub-2669713529499623">
<title>{{ title }} | Football Hub</title>
<style>
:root{--bg:#071522;--panel:#10283a;--line:#203e53;--green:#20b978;--muted:#a9bdcb}
*{box-sizing:border-box}html{min-height:100%;overflow-x:hidden;overscroll-behavior-x:none}body{margin:0;min-height:100vh;min-height:100dvh;background:var(--bg);color:#f4f7fb;font-family:Arial,sans-serif;padding-bottom:calc(88px + env(safe-area-inset-bottom));overflow-x:hidden;overflow-y:auto;overscroll-behavior-y:auto;-webkit-overflow-scrolling:touch;touch-action:pan-y}.wrap{padding-bottom:0;min-height:0}#pageContent.page-enter{animation:pageEnter .16s ease-out}@keyframes pageEnter{from{opacity:.88;transform:translateY(3px)}to{opacity:1;transform:translateY(0)}}
.wrap{width:min(1150px,94%);margin:22px auto 0}.panel{background:var(--panel);border:1px solid var(--line);border-radius:15px;padding:18px;margin:16px 0}
h2{font-size:20px;margin:0 0 14px}h3{margin:8px 0}a{color:#65dca5}input,select,textarea{width:100%;padding:12px;margin:6px 0 12px;border:1px solid #35536a;border-radius:9px;background:#071a29;color:white}
textarea{min-height:120px}label{font-size:13px;color:#b8cad7}button,.btn{display:inline-block;border:0;border-radius:9px;padding:11px 15px;background:var(--green);color:#041b13;font-weight:800;text-decoration:none;cursor:pointer}
.secondary{background:#29465b;color:#fff}table{width:100%;border-collapse:collapse;font-size:13px}th,td{text-align:left;padding:9px 7px;border-bottom:1px solid #294457;white-space:nowrap}th{color:#9fb5c5;font-size:11px;text-transform:uppercase}
.grid{display:grid;grid-template-columns:1fr 1fr;gap:16px}.result,.fixture{display:flex;justify-content:space-between;align-items:center;gap:10px;padding:12px 0;border-bottom:1px solid #294457}
.score,td strong{color:#43df98}.small,.muted{font-size:12px;color:var(--muted)}.tag{display:inline-block;padding:5px 8px;border-radius:20px;background:#193d50;color:#bcebd4;font-size:11px}
.flash{padding:12px;border-radius:9px;margin:12px 0;background:#23445a}.flash.success{background:#164c39}.flash.warning{background:#604a1e}.flash.error{background:#612d35}.auth{max-width:460px;margin:35px auto}
.hero{min-height:210px;border-radius:18px;padding:25px;display:flex;align-items:end;background:linear-gradient(90deg,rgba(3,14,25,.94),rgba(3,14,25,.2)),url('https://images.unsplash.com/photo-1522778119026-d647f0596c20?auto=format&fit=crop&w=1600&q=85') center/cover}.hero h1{font-size:clamp(28px,5vw,46px);margin:0 0 8px}.home-upcoming-scroll{max-height:none;overflow:visible;padding-right:4px}.home-table-wrap{overflow-x:auto}.home-table{font-size:13px}.home-table th,.home-table td{padding:9px 8px}.home-table th:first-child,.home-table td:first-child{width:34px}.home-table th:last-child,.home-table td:last-child{text-align:right;width:48px}.home-club{font-weight:700;color:#f4f7fb}.password-meter{height:7px;background:#29465b;border-radius:8px;overflow:hidden;margin:5px 0 8px}.password-meter span{display:block;height:100%;width:0;background:#d45c63;transition:width .2s,background .2s}.password-hint{font-size:12px;color:var(--muted);margin:4px 0 12px}.news{white-space:pre-wrap;line-height:1.5;color:#d5e2eb}
.bottom-nav{position:fixed;bottom:0;left:0;width:100%;z-index:9999;display:grid;grid-template-columns:repeat(5,minmax(0,1fr));background:#0c2031;border-top:1px solid var(--line);padding:9px 4% calc(9px + env(safe-area-inset-bottom));touch-action:manipulation;transform:translateZ(0);will-change:transform}.bottom-nav a{display:flex;flex-direction:column;align-items:center;justify-content:center;gap:4px;min-width:0;color:#dce8f1;text-decoration:none;font-size:11px;font-weight:700;touch-action:manipulation;-webkit-tap-highlight-color:transparent}.bottom-nav a.active{color:var(--green)}.nav-icon{font-size:19px}
.matches-phone{max-width:500px;margin:auto;min-width:0}.day-heading{margin:18px 2px 8px;padding:8px 10px;border-left:3px solid var(--green);background:#10283a;border-radius:0 8px 8px 0;font-size:13px;font-weight:800;color:#dce8f1}.match-row{min-width:0}.match-team{min-width:0;overflow-wrap:anywhere}.match-centre{min-width:70px;display:flex;flex-direction:column;align-items:center;justify-content:center;gap:3px;text-align:center}.match-centre strong{font-size:16px;line-height:1.1}.match-time{font-size:11px;color:var(--muted);white-space:nowrap}.match-state{font-size:10px;font-weight:800;color:var(--green);letter-spacing:.4px}.tabs{display:flex;justify-content:center;gap:20px;border-bottom:1px solid #8884;margin:10px 0 16px}.tab{background:transparent;color:#a9bdcb;border-radius:0;border-bottom:3px solid transparent}.tab.active{color:var(--green);border-bottom-color:var(--green);background:transparent} .slider{display:flex;align-items:flex-start;width:100%;min-width:0;overflow-x:auto;overflow-y:hidden;scroll-snap-type:x mandatory;scroll-snap-stop:always;scrollbar-width:none;overscroll-behavior-x:contain;touch-action:pan-x pan-y;-webkit-overflow-scrolling:touch}.slider::-webkit-scrollbar{display:none}.slide{flex:0 0 100%;width:100%;min-width:100%;max-width:100%;scroll-snap-align:start;min-height:1px}.week{display:flex;justify-content:space-between;align-items:center;margin:16px 0}.week a{font-size:25px;text-decoration:none}.match-row{display:flex;align-items:center;justify-content:space-between;gap:7px;padding:14px 8px;margin-bottom:9px;border:1px solid #8884;border-radius:12px;color:inherit;text-decoration:none}.match-team{flex:1;font-size:12px;font-weight:bold;display:flex;align-items:center;gap:6px;min-width:0}.match-team:last-child{justify-content:flex-end;text-align:right}.club-line{display:inline-flex;align-items:center;gap:7px;min-width:0}.club-badge{width:25px;height:25px;object-fit:contain;flex:0 0 25px;vertical-align:middle}.club-badge-sm{width:19px;height:19px;flex-basis:19px}.club-name{min-width:0;overflow-wrap:anywhere}.mc-club{display:flex;flex-direction:column;align-items:center;justify-content:center;gap:8px}.mc-club .club-badge{width:54px;height:54px;flex-basis:54px}.mc-team-name{font-size:13px;overflow-wrap:anywhere}.match-score{min-width:65px;text-align:center;font-weight:bold}.fantasy-card{background:#10283a;border:1px solid #294457;border-radius:12px;padding:12px;margin:12px 0} .fantasy-match-scroll{max-height:none;min-height:0;height:auto;overflow:visible;padding:0 3px 8px;}.fantasy-match-scroll form{padding-bottom:8px}.history-slider{display:flex;overflow-x:auto;overflow-y:hidden;scroll-snap-type:x mandatory;scrollbar-width:none;overscroll-behavior-x:contain;touch-action:pan-x pan-y;-webkit-overflow-scrolling:touch;gap:10px}.history-slider::-webkit-scrollbar{display:none}.history-round{flex:0 0 100%;min-width:100%;scroll-snap-align:start;border:1px solid #294457;border-radius:12px;padding:10px}.fantasy-tabs{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:4px}.fantasy-tabs button{font-size:11px;padding:11px 2px;position:relative;z-index:2;pointer-events:auto;min-width:0}.fantasy-ffhub-table{overflow:visible;min-width:0}.fantasy-ffhub-table table{width:100%;table-layout:fixed;font-size:11px}.fantasy-ffhub-table th,.fantasy-ffhub-table td{padding:7px 3px;white-space:normal;overflow-wrap:anywhere}.fantasy-tabs button:not(.active){background:#29465b;color:#fff}
.fantasy-cup-hero{background:linear-gradient(145deg,#3b321b,#172b38 68%);border:1px solid #8b7138;border-radius:15px;padding:17px;margin:12px 0;text-align:center}
.ffhub-trophy-mark{display:flex;flex-direction:column;align-items:center;justify-content:center;gap:3px;margin:0 auto 8px}.ffhub-trophy-mark .trophy-art{font-size:76px;line-height:1.05;filter:drop-shadow(0 5px 8px #0009)}.ffhub-trophy-mark .trophy-name{font-size:13px;font-weight:900;letter-spacing:3px;color:#f5d477;text-shadow:0 2px 4px #000}.ffhub-trophy-heading{font-size:17px;font-weight:900;letter-spacing:1.2px;color:#f5d477;margin:2px 0 7px}
.fantasy-cup-total{font-size:42px;line-height:1.1;font-weight:900;color:#f0c65b;margin:5px 0}
.fantasy-honours{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:9px;margin:12px 0}
.fantasy-honour{background:#10283a;border:1px solid #294457;border-radius:11px;padding:13px;text-align:center}
.fantasy-honour strong{display:block;font-size:22px;color:#f0c65b}
.fantasy-cup-item{display:flex;align-items:center;justify-content:space-between;gap:10px;background:linear-gradient(110deg,#172f40,#10283a);border:1px solid #6d5b32;border-radius:12px;padding:13px;margin:10px 0;min-width:0}
.fantasy-cup-icon{font-size:28px;flex:0 0 auto;filter:drop-shadow(0 2px 5px #0008)}
.fantasy-cup-copy{flex:1;min-width:0;overflow-wrap:anywhere}
.fantasy-cup-meta{display:block;margin-top:4px;font-size:11px;color:var(--muted)}
.fantasy-cup-status{flex:0 0 auto;color:#f0c65b;font-size:10px;font-weight:900;letter-spacing:.6px;text-align:right}
.fantasy-cup-empty{border:1px dashed #6d5b32;border-radius:13px;padding:22px 15px;text-align:center;background:#10283a;margin-top:12px}
.fantasy-cup-empty .empty-icon{font-size:38px;margin-bottom:8px}
.fantasy-cup-subtitle{max-width:440px;margin:0 auto;color:var(--muted);font-size:12px;line-height:1.5}
.fantasy-rank-card{display:grid;grid-template-columns:1fr 1fr;gap:8px;background:linear-gradient(120deg,#163b39,#10283a);border:1px solid #267b5b;border-radius:12px;padding:13px;margin:12px 0}.fantasy-rank-card>div{text-align:center;padding:5px}.fantasy-rank-card strong{display:block;font-size:27px;color:#43df98;margin-top:3px}.fantasy-rank-card p{grid-column:1/-1;margin:0;text-align:center}.fantasy-podium{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:7px;align-items:end;margin:14px 0}
.fantasy-podium-item{background:#10283a;border:1px solid #294457;border-radius:11px;padding:12px 5px;text-align:center;min-width:0;overflow-wrap:anywhere}
.fantasy-podium-item.first{border-color:#b9943d;background:linear-gradient(160deg,#443719,#10283a 75%);padding-top:18px;padding-bottom:18px}
.fantasy-podium-medal{font-size:27px;display:block;margin-bottom:5px}
.fantasy-podium-name{font-size:12px;font-weight:800;display:block;overflow-wrap:anywhere}
.fantasy-records{background:#10283a;border:1px solid #294457;border-radius:12px;padding:13px;margin-top:14px}
.fantasy-record-row{display:flex;justify-content:space-between;gap:8px;padding:10px 0;border-bottom:1px solid #ffffff18;font-size:12px}
.fantasy-record-row:last-child{border-bottom:0}
.fantasy-record-row strong{text-align:right;overflow-wrap:anywhere}
.fantasy-grid{display:grid;grid-template-columns:1fr 60px 1fr;gap:5px;text-align:center;align-items:center}.percentages{display:grid;grid-template-columns:repeat(3,1fr);gap:6px;margin-top:10px;text-align:center;font-size:12px;font-weight:800}.percent-track{height:6px;display:flex;overflow:hidden;border-radius:10px;background:#29465b;margin-top:7px}.percent-track span{display:block;height:100%}.percent-track .home-share{background:#20b978}.percent-track .draw-share{background:#e1b64b}.percent-track .away-share{background:#5a9de0}.radio-grid{display:grid;grid-template-columns:repeat(3,1fr);gap:6px;margin-top:10px}.radio-grid label{text-align:center;display:flex;align-items:center;justify-content:center;gap:5px;padding:8px 2px;border:1px solid #35536a;border-radius:8px;font-size:11px}.radio-grid input{width:auto;margin:0;accent-color:var(--green)}.prediction-progress{background:#10283a;border:1px solid #294457;border-radius:11px;padding:11px 13px;margin:10px 0 14px}.prediction-progress>div:first-child{display:flex;align-items:baseline;gap:4px}.prediction-progress>div:first-child b{font-size:17px;color:#43df98}.prediction-progress>span{display:block;margin-top:3px}.prediction-progress-track{height:6px;background:#29465b;border-radius:9px;overflow:hidden;margin-top:9px}.prediction-progress-track span{display:block;height:100%;background:#20b978;border-radius:9px;transition:width .2s}.prediction-kickoff{display:flex;justify-content:space-between;align-items:center;color:var(--muted);font-size:10px;letter-spacing:.5px;margin-bottom:10px}.prediction-kickoff b{font-size:11px;color:#e5edf4;letter-spacing:0}.fantasy-card .draw-heading{color:#e1b64b;font-size:12px}.radio-grid label{min-height:38px;line-height:1.2;overflow-wrap:anywhere}.radio-grid label.chosen{border-color:#20b978;background:#164a39;color:#eafff4;font-weight:800}.radio-grid label:has(input:checked){border-color:#20b978;background:#164a39;color:#eafff4;font-weight:800}.stats-grid{display:grid;grid-template-columns:repeat(2,1fr);gap:9px}.stat{background:#203e53;border-radius:9px;padding:14px;text-align:center}.stat strong{display:block;font-size:22px;color:var(--green)}.mc-section{margin:12px 0;padding:13px;border:1px solid #8884;border-radius:12px}.mc-section summary{font-weight:bold;cursor:pointer}.mc-score{display:flex;justify-content:space-between;gap:8px;text-align:center;align-items:center}.mc-team{flex:1;font-weight:bold}.mc-big{font-size:25px;font-weight:bold}.mc-stat{display:grid;grid-template-columns:1fr 1.3fr 1fr;gap:6px;padding:8px 0;border-bottom:1px solid #8883;text-align:center}.mc-lineups{display:grid;grid-template-columns:1fr 1fr;gap:10px}.mc-player{background:#8882;border-radius:6px;padding:6px;margin:4px 0;font-size:12px}
.league-mini-list{border:1px solid #34404b;border-radius:12px;padding:0 10px;margin:10px 0;background:#171d24}
.league-mini-list h2{font-size:19px;color:#9fc8ff;margin:10px 4px;padding:0 0 8px;border-bottom:1px solid #ffffff20}
.league-mini-row{display:grid;grid-template-columns:54px minmax(0,1fr) auto;align-items:center;gap:10px;min-height:46px;padding:6px 5px;border-bottom:1px solid #ffffff18;text-decoration:none;color:inherit}
.league-mini-row:last-child{border-bottom:0}.league-mini-rank{display:flex;align-items:center;gap:5px;font-size:14px;font-weight:700;white-space:nowrap}
.league-mini-name{font-size:14px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.rank-move{display:inline-flex;align-items:center;justify-content:center;width:17px;height:17px;border-radius:50%;font-size:12px;font-weight:900;line-height:1;font-style:normal}
.rank-move.up{background:#20b978;color:#071522}.rank-move.down{background:#ef4444;color:#fff}.rank-move.same{width:19px;height:19px;border:1px solid #8b96a3;border-radius:4px;color:#cbd5e1;background:transparent}.rank-move.new{background:#8b96a3;color:#111827}
.league-standings tr.current-user{background:#173c32;outline:1px solid #20b978}
.league-tabs{display:grid;grid-template-columns:repeat(3,1fr);gap:4px}.league-tabs .tab{padding:12px 3px;text-align:center;text-decoration:none;font-weight:800;font-size:13px}.league-section-title{color:#9fc8ff;font-size:22px}.ffhub-title{font-size:34px!important;letter-spacing:3px;font-weight:900!important;color:#9fc8ff}.chat-scroll{max-height:280px;overflow-y:auto;overscroll-behavior:contain}
/* Football Hub chat refresh */
.chat-scroll{max-height:420px;min-height:150px;overflow-y:auto;padding:12px;background:#081a28;border:1px solid #294457;border-radius:14px;display:flex;flex-direction:column;gap:10px;scroll-behavior:smooth}
.chat-message{max-width:86%;padding:10px 12px;border-radius:15px;background:#18364a;align-self:flex-start;overflow-wrap:anywhere;box-shadow:0 2px 7px #0002}
.chat-message.mine{background:#15583f;align-self:flex-end;border-bottom-right-radius:4px}
.chat-message.theirs{border-bottom-left-radius:4px}
.chat-message-head{display:flex;justify-content:space-between;gap:12px;align-items:center;margin-bottom:5px}
.chat-message-head strong{font-size:12px;color:#9fe6c5}.chat-message.mine .chat-message-head strong{color:#c5f7dd}
.chat-message time{font-size:10px;color:#a9bdcb}.chat-message-body{white-space:pre-wrap;line-height:1.45;font-size:14px}
.chat-composer{display:flex;align-items:flex-end;gap:8px;margin-top:10px;padding:8px;background:#0a1e2d;border:1px solid #35536a;border-radius:15px}
.chat-composer textarea{flex:1;min-height:44px;max-height:150px;resize:none;margin:0;padding:11px 12px;border:0;background:#10283a;line-height:1.4}
.chat-emoji,.chat-send{width:46px;height:44px;flex:0 0 46px;padding:0;border-radius:12px;font-size:20px}
.chat-emoji{background:#29465b;color:#fff}.chat-send{font-size:14px}
.chat-emoji-tray{display:none;flex-wrap:wrap;gap:6px;padding:8px 2px}.chat-emoji-tray.open{display:flex}.chat-emoji-tray button{padding:6px 9px;background:#29465b;color:#fff;font-size:19px}
.chat-hint{margin:5px 3px 0;font-size:10px;color:#9eb3c2}
.league-tabs+.panel{margin-top:12px}.bottom-nav{bottom:0}.ad-banner-slot{display:none;position:fixed;left:0;right:0;bottom:0;z-index:9998;min-height:90px;background:#fff;color:#222;align-items:center;justify-content:center;text-align:center;padding:8px 10px calc(8px + env(safe-area-inset-bottom));border-top:1px solid #ddd}.ad-banner-slot ins{display:block;width:100%;min-height:70px}.has-bottom-ad body{padding-bottom:190px}.has-bottom-ad .bottom-nav{bottom:90px}.has-bottom-ad .ad-banner-slot{display:flex}.has-bottom-ad .wrap{padding-bottom:12px}
@media(max-width:760px){.grid{grid-template-columns:1fr}.hero{min-height:190px;padding:18px}.wrap{width:94%}}@media(max-width:380px){.fantasy-tabs button{font-size:10px}.fantasy-grid{grid-template-columns:1fr 48px 1fr}}
</style></head><body>
<nav class="bottom-nav">
<a href="{{ url_for('home') }}" class="{% if request.endpoint=='home' %}active{% endif %}"><span class="nav-icon">⌂</span>Home</a>
<a href="{{ url_for('fixtures') }}" class="{% if request.endpoint in ('fixtures','match_detail') %}active{% endif %}"><span class="nav-icon">⚽</span>Matches</a>
<a href="{{ url_for('predictions') }}" class="{% if request.endpoint=='predictions' %}active{% endif %}"><span class="nav-icon">🏆</span>Fantasy</a>
<a href="{{ url_for('leagues') }}" class="{% if request.endpoint in ('leagues','league_detail','join_league','h2h_detail','join_h2h') %}active{% endif %}"><span class="nav-icon">👥</span>League</a>
<a href="{{ url_for('settings') }}" class="{% if request.endpoint in ('settings','profile') %}active{% endif %}"><span class="nav-icon">⚙️</span>Settings</a></nav>
{% if adsense_client and adsense_slot %}<script async src="https://pagead2.googlesyndication.com/pagead/js/adsbygoogle.js?client={{ adsense_client }}" crossorigin="anonymous"></script><div class="ad-banner-slot"><ins class="adsbygoogle" style="display:block" data-ad-client="{{ adsense_client }}" data-ad-slot="{{ adsense_slot }}" data-ad-format="horizontal" data-full-width-responsive="true"></ins></div><script>(window.adsbygoogle=window.adsbygoogle||[]).push({});document.documentElement.classList.add('has-bottom-ad');</script>{% endif %}<div class="wrap" id="pageContent">{% with messages=get_flashed_messages(with_categories=true) %}{% for category,message in messages %}<div class="flash {{ category }}">{{ message }}</div>{% endfor %}{% endwith %}{{ content|safe }}</div>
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
            const loadedPage = {
                html: await response.text(),
                finalUrl: response.url || url
            };

            // Reuse a prefetched page for quick taps, but do not keep old
            // fixtures, scores, or leaderboard HTML cached indefinitely.
            setTimeout(() => {
                if (pageRequests.get(url) === request) pageRequests.delete(url);
            }, 20000);

            return loadedPage;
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
    context.setdefault("adsense_client", os.environ.get("ADSENSE_CLIENT", "").strip())
    context.setdefault("adsense_slot", os.environ.get("ADSENSE_SLOT", "").strip())
    return render_template_string(PAGE, title=title, content=render_template_string(content, **context), **context)


def get_standings():
    data, error = football_api(f"/competitions/{COMPETITION}/standings")
    table = []
    for group in (data or {}).get("standings", []):
        if group.get("type") == "TOTAL":
            table = group.get("table", [])
            break
    return table, error


def get_fixtures_and_standings():
    """Load the two Premier League datasets together instead of making visitors wait in sequence."""
    with ThreadPoolExecutor(max_workers=2) as pool:
        fixtures_job = pool.submit(get_fixtures)
        standings_job = pool.submit(get_standings)
        return fixtures_job.result(), standings_job.result()


@app.route("/")
def home():
    (matches, match_error), (standings, standings_error) = get_fixtures_and_standings()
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
              <td class="home-club"><span class="club-line">{% if team.team.crest %}<img class="club-badge club-badge-sm" src="{{ team.team.crest|e }}" alt="{{ team.team.name|e }} badge" loading="lazy" decoding="async">{% else %}<span aria-hidden="true">⚽</span>{% endif %}<span class="club-name">{{ team.team.shortName or team.team.name }}</span></span></td>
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
    {% for m in upcoming %}<a class="match-row" href="{{ url_for('match_detail',match_id=m.id,gameweek=m.matchday) }}"><span class="match-team"><span class="club-line">{% if m.homeTeam.crest %}<img class="club-badge" src="{{ m.homeTeam.crest|e }}" alt="{{ m.homeTeam.name|e }} badge" loading="lazy" decoding="async">{% else %}<span>⚽</span>{% endif %}<span class="club-name">{{ m.homeTeam.shortName or m.homeTeam.name }}</span></span></span><span class="match-score">VS<small class="small">{{ m.kickoff_local }}</small></span><span class="match-team"><span class="club-line">{% if m.awayTeam.crest %}<img class="club-badge" src="{{ m.awayTeam.crest|e }}" alt="{{ m.awayTeam.name|e }} badge" loading="lazy" decoding="async">{% else %}<span>⚽</span>{% endif %}<span class="club-name">{{ m.awayTeam.shortName or m.awayTeam.name }}</span></span></span></a>{% else %}<p class="small">No upcoming matches are currently available.</p>{% endfor %}</div>
    {% if match_error %}<p class="small">{{ match_error }}</p>{% endif %}</section>"""
    return page(
        "Home", content, upcoming=upcoming, match_error=match_error,
        top_five=top_five, standings_error=standings_error
    )


@app.route("/fixtures")
def fixtures():
    (matches, error), (table, standing_error) = get_fixtures_and_standings()
    matches = sorted(matches, key=lambda m:m.get("utcDate", ""))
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
            "home_name": (m.get("homeTeam") or {}).get("name", "Home"), "home_crest": (m.get("homeTeam") or {}).get("crest"),
            "away": (m.get("awayTeam") or {}).get("shortName") or (m.get("awayTeam") or {}).get("name", "Away"),
            "away_name": (m.get("awayTeam") or {}).get("name", "Away"), "away_crest": (m.get("awayTeam") or {}).get("crest"),
            "centre": centre, "state": state, "time": kickoff_time, "status": status
        })
    match_days = [grouped[k] for k in sorted(grouped)]
    index = gameweeks.index(selected) if selected in gameweeks else -1
    previous_week = gameweeks[index-1] if index > 0 else None
    next_week = gameweeks[index+1] if 0 <= index < len(gameweeks)-1 else None
    content = """<div class="matches-phone">{% if error %}<div class="flash warning">{{ error }}</div>{% endif %}
    <div class="tabs"><button class="tab active" type="button" data-index="0">Matches</button><button class="tab" type="button" data-index="1">Table</button></div>
    <div class="slider" id="matchesSlider"><section class="slide"><div class="week">{% if previous_week %}<a href="{{ url_for('fixtures',gameweek=previous_week) }}">❮</a>{% else %}<span></span>{% endif %}<strong>GAMEWEEK {{ selected or '-' }}</strong>{% if next_week %}<a href="{{ url_for('fixtures',gameweek=next_week) }}">❯</a>{% else %}<span></span>{% endif %}</div>
    {% for day in match_days %}<h3 class="day-heading">{{ day.label }}</h3>{% for m in day.matches %}<a class="match-row" href="{{ url_for('match_detail',match_id=m.id,gameweek=selected) }}"><span class="match-team"><span class="club-line">{% if m.home_crest %}<img class="club-badge" src="{{ m.home_crest|e }}" alt="{{ m.home_name|e }} badge" loading="lazy" decoding="async">{% else %}<span>⚽</span>{% endif %}<span class="club-name">{{ m.home }}</span></span></span><span class="match-centre">{% if m.state %}<small class="match-state">{{ m.state }}</small>{% endif %}<strong>{{ m.centre }}</strong>{% if m.state not in ('FT','LIVE','PPD','CANC','SUSP','AWD') %}<small class="match-time">{{ m.time }}</small>{% endif %}</span><span class="match-team"><span class="club-line">{% if m.away_crest %}<img class="club-badge" src="{{ m.away_crest|e }}" alt="{{ m.away_name|e }} badge" loading="lazy" decoding="async">{% else %}<span>⚽</span>{% endif %}<span class="club-name">{{ m.away }}</span></span></span></a>{% endfor %}{% else %}<p class="small">No matches available for this gameweek.</p>{% endfor %}</section>
    <section class="slide"><div style="overflow-x:auto"><table style="min-width:430px"><tr><th>#</th><th>Team</th><th>P</th><th>W</th><th>D</th><th>L</th><th>GD</th><th>Pts</th></tr>{% for t in table %}<tr><td>{{ t.position }}</td><td><span class="club-line">{% if t.team.crest %}<img class="club-badge club-badge-sm" src="{{ t.team.crest|e }}" alt="{{ t.team.name|e }} badge" loading="lazy" decoding="async">{% else %}<span>⚽</span>{% endif %}<span class="club-name">{{ t.team.shortName or t.team.name }}</span></span></td><td>{{ t.playedGames }}</td><td>{{ t.won }}</td><td>{{ t.draw }}</td><td>{{ t.lost }}</td><td>{{ t.goalDifference }}</td><td><strong>{{ t.points }}</strong></td></tr>{% else %}<tr><td colspan="8">Standings unavailable.</td></tr>{% endfor %}</table></div></section></div></div>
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
    content = """<section class="panel"><a href="{{ url_for('fixtures',gameweek=gameweek) }}">← Back to Matches</a><h2 style="text-align:center">Match Centre</h2>{% set score=match.score.fullTime or {} %}<div class="mc-section"><div class="mc-score"><div class="mc-team mc-club">{% if match.homeTeam.crest %}<img class="club-badge" src="{{ match.homeTeam.crest|e }}" alt="{{ match.homeTeam.name|e }} badge" loading="lazy" decoding="async">{% else %}<span>⚽</span>{% endif %}<span class="mc-team-name">{{ match.homeTeam.name }}</span></div><div class="mc-big">{% if score.home is not none and score.away is not none %}{{ score.home }} - {{ score.away }}{% else %}VS{% endif %}</div><div class="mc-team mc-club">{% if match.awayTeam.crest %}<img class="club-badge" src="{{ match.awayTeam.crest|e }}" alt="{{ match.awayTeam.name|e }} badge" loading="lazy" decoding="async">{% else %}<span>⚽</span>{% endif %}<span class="mc-team-name">{{ match.awayTeam.name }}</span></div></div><p class="small" style="text-align:center">{{ match.utcDate[:16].replace('T',' ') }} UTC · {{ match.status }}<br>Venue: {{ match.venue or 'Not available' }} · Gameweek {{ match.matchday or '-' }}</p></div>
    <details class="mc-section"><summary>⚽ Goals and Assists</summary>{% for g in match.get('goals',[]) %}<p>{{ g.minute }}' · {{ g.team.name }} — {{ g.scorer.name if g.scorer else 'Unknown scorer' }}{% if g.assist %}<br><small>Assist: {{ g.assist.name }}</small>{% endif %}</p>{% else %}<p class="small">Goal events unavailable.</p>{% endfor %}</details>
    <details class="mc-section"><summary>🟨 Cards</summary>{% for b in match.get('bookings',[]) %}<p>{{ b.minute }}' · {{ b.team.name }} · {{ b.player.name }} — {{ b.card }}</p>{% else %}<p class="small">Card events unavailable.</p>{% endfor %}</details>
    <details class="mc-section"><summary>🔄 Substitutions</summary>{% for s in match.get('substitutions',[]) %}<p>{{ s.minute }}' · ↓ {{ s.playerOut.name if s.playerOut else 'Player out' }} · ↑ {{ s.playerIn.name if s.playerIn else 'Player in' }}</p>{% else %}<p class="small">Substitution details unavailable.</p>{% endfor %}</details>
    <details class="mc-section"><summary>📊 Match Statistics</summary>{% set hs=match.homeTeam.get('statistics') or {} %}{% set aws=match.awayTeam.get('statistics') or {} %}{% if hs or aws %}{% for key,label in [('ball_possession','Possession'),('shots','Shots'),('shots_on_goal','Shots on target'),('corner_kicks','Corners'),('fouls','Fouls'),('offsides','Offsides'),('saves','Saves'),('yellow_cards','Yellow cards'),('red_cards','Red cards')] %}{% if key in hs or key in aws %}<div class="mc-stat"><b>{{ hs.get(key,'-') }}</b><span>{{ label }}</span><b>{{ aws.get(key,'-') }}</b></div>{% endif %}{% endfor %}{% else %}<p class="small">Statistics are not supplied by the current API plan.</p>{% endif %}</details>
    <details class="mc-section"><summary>📋 Starting Lineups</summary><div class="mc-lineups">{% for team in [match.homeTeam,match.awayTeam] %}<div><b class="club-line">{% if team.crest %}<img class="club-badge club-badge-sm" src="{{ team.crest|e }}" alt="{{ team.name|e }} badge" loading="lazy" decoding="async">{% else %}<span>⚽</span>{% endif %}<span>{{ team.name }}</span></b><p class="small">Formation: {{ team.formation or 'Unavailable' }}</p>{% for player in team.get('lineup',[]) %}<div class="mc-player">{{ player.shirtNumber or '-' }}. {{ player.name }} · {{ player.position or '' }}</div>{% else %}<p class="small">Lineup unavailable.</p>{% endfor %}<h4>Substitutes</h4>{% for player in team.get('bench',[]) %}<div class="mc-player">{{ player.shirtNumber or '-' }}. {{ player.name }}</div>{% else %}<p class="small">Substitutes unavailable.</p>{% endfor %}</div>{% endfor %}</div></details>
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
    unlocked_future=[]
    for match in future:
        try:
            if datetime.fromisoformat(match["utcDate"].replace("Z","+00:00"))-timedelta(hours=2)>now:
                unlocked_future.append(match)
        except (KeyError,ValueError,TypeError):
            continue
    week_matches=[m for m in unlocked_future if m.get("matchday")==selected][:10] if selected is not None else unlocked_future[:10]
    user_id=session["user_id"]
    if request.method=="POST" and request.is_json:
        data=request.get_json(silent=True) or {}
        try:
            mid=int(data.get("match_id"))
        except (TypeError,ValueError):
            return jsonify(success=False,message="Invalid match."),400
        pick=data.get("pick")
        if pick not in ("HOME","DRAW","AWAY"):
            return jsonify(success=False,message="Choose a valid prediction."),400
        live_match=next((m for m in future if int(m.get("id",0))==mid),None)
        if not live_match:
            return jsonify(success=False,message="This match is no longer available for predictions."),409
        kickoff=datetime.fromisoformat(live_match["utcDate"].replace("Z","+00:00"))
        if kickoff-timedelta(hours=2)<=datetime.now(timezone.utc):
            return jsonify(success=False,message="Predictions are locked two hours before kick-off."),409
        with get_db() as db:
            saved=db.execute("""INSERT INTO predictions(user_id,match_id,home_team,away_team,kickoff,pick,points,matchday)
                VALUES(%s,%s,%s,%s,%s,%s,NULL,%s)
                ON CONFLICT(user_id,match_id) DO UPDATE SET pick=EXCLUDED.pick
                WHERE predictions.points IS NULL RETURNING id""",
                (user_id,mid,live_match["homeTeam"]["name"],live_match["awayTeam"]["name"],live_match["utcDate"],pick,int(live_match.get("matchday") or 0))).fetchone()
        if not saved:
            return jsonify(success=False,message="This prediction is locked because the match has already been scored."),409
        return jsonify(success=True,message="Prediction saved!")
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
                if not live or live.get("status") not in ("SCHEDULED","TIMED") or datetime.fromisoformat(live["utcDate"].replace("Z","+00:00"))-timedelta(hours=2)<=datetime.now(timezone.utc):
                    continue
                db.execute("""INSERT INTO predictions(user_id,match_id,home_team,away_team,kickoff,pick,points,matchday)
                    VALUES(%s,%s,%s,%s,%s,%s,NULL,%s)
                    ON CONFLICT(user_id,match_id) DO UPDATE SET pick=EXCLUDED.pick
                    WHERE predictions.points IS NULL""",
                    (user_id,mid,m["homeTeam"]["name"],m["awayTeam"]["name"],m["utcDate"],picks[mid],int(m.get("matchday") or 0)))
        flash("Your predictions have been saved. Predictions for matches that have started were not changed.","success")
        return redirect(url_for("predictions",gameweek=selected))
    # Create one in-app reminder during the two-hour pre-kickoff lock window.
    reminder_now=datetime.now(timezone.utc)
    with get_db() as db:
        for match in future:
            try: kickoff=datetime.fromisoformat(match["utcDate"].replace("Z","+00:00"))
            except (KeyError,ValueError,TypeError): continue
            if timedelta(0) < kickoff-reminder_now <= timedelta(hours=2):
                create_notification(db,user_id,"deadline","Prediction deadline approaching",
                    f"Predictions for {match['homeTeam']['name']} vs {match['awayTeam']['name']} lock two hours before kick-off.",
                    f"deadline:{int(match['id'])}","/predictions")
    # Fantasy history and Games & Points are calculated per 10-match round,
    # not from the player's entire season total.
    round_matches=[m for m in matches if selected is not None and m.get("matchday")==selected][:10]
    round_match_ids=[int(m["id"]) for m in round_matches if m.get("id")]
    with get_db() as db:
        my_rows=db.execute("SELECT * FROM predictions WHERE user_id=%s ORDER BY kickoff DESC,id DESC LIMIT 500",(user_id,)).fetchall()
        stats=db.execute("""SELECT COALESCE(SUM(points),0) AS total_points,
            COUNT(*) FILTER(WHERE points=3) AS wins,
            COUNT(*) FILTER(WHERE points=0) AS losses,
            COUNT(*) FILTER(WHERE points IS NOT NULL) AS completed
            FROM predictions WHERE user_id=%s AND match_id=ANY(%s)""",
            (user_id,round_match_ids or [0])).fetchone()
        # One aggregate query now supplies both the FF Hub top 20 and the
        # all-time community records, avoiding a second full predictions scan.
        community_records=db.execute("""SELECT u.id,u.username,COALESCE(SUM(p.points),0) AS points,
            COUNT(p.id) FILTER(WHERE p.points IS NOT NULL) AS games_played,
            COUNT(p.id) FILTER(WHERE p.points=3 AND p.pick IN ('HOME','AWAY')) AS wins,
            COUNT(p.id) FILTER(WHERE p.points=3 AND p.pick='DRAW') AS draws,
            COUNT(p.id) FILTER(WHERE p.points=0) AS losses
            FROM users u LEFT JOIN predictions p ON p.user_id=u.id
            GROUP BY u.id,u.username ORDER BY points DESC,wins DESC,draws DESC,u.username""").fetchall()
        leaderboard=community_records[:20]
        community_position=next((i for i,row in enumerate(community_records,1) if int(row["id"])==int(user_id)),None)
        community_size=len(community_records)
        cups=db.execute("""SELECT c.season_label,h.name AS competition,c.awarded_at
            FROM h2h_cups c JOIN h2h_leagues h ON h.id=c.h2h_league_id
            WHERE c.user_id=%s ORDER BY c.awarded_at DESC""",(user_id,)).fetchall()
        ids=[int(m["id"]) for m in week_matches]
        community_rows=db.execute("SELECT match_id,pick,COUNT(*) AS total FROM predictions WHERE match_id=ANY(%s) GROUP BY match_id,pick",(ids or [0],)).fetchall()
    crest_by_match={int(m.get("id")):m for m in matches if m.get("id")}
    # psycopg2 RealDictRow only allows updating columns returned by SQL.
    # Convert to normal dicts before adding the display-only crest fields.
    my_rows=[dict(prediction) for prediction in my_rows]
    for prediction in my_rows:
        source_match=crest_by_match.get(int(prediction.get("match_id") or 0),{})
        prediction["home_crest"]=(source_match.get("homeTeam") or {}).get("crest")
        prediction["away_crest"]=(source_match.get("awayTeam") or {}).get("crest")
        if not prediction.get("matchday") and source_match.get("matchday"):
            prediction["matchday"]=int(source_match["matchday"])
    history_by_week={}
    for prediction in my_rows:
        week=prediction.get("matchday")
        if week is None or (selected is not None and int(week)==int(selected)):
            continue
        if prediction.get("points") is None:
            continue
        history_by_week.setdefault(int(week),[]).append(prediction)
    history_rounds=[{"matchday":week,"predictions":sorted(rows,key=lambda row:row.get("kickoff") or "",reverse=True)[:10]}
                    for week,rows in sorted(history_by_week.items(),reverse=True)]
    my_picks={int(r["match_id"]):r["pick"] for r in my_rows}; community={}
    for r in community_rows: community.setdefault(int(r["match_id"]),{})[r["pick"]]=int(r["total"])
    record_points=max(community_records,key=lambda r:(int(r["points"] or 0),int(r["wins"] or 0),r["username"].lower()),default=None)
    record_wins=max(community_records,key=lambda r:(int(r["wins"] or 0),int(r["points"] or 0),r["username"].lower()),default=None)
    record_games=max(community_records,key=lambda r:(int(r["games_played"] or 0),int(r["points"] or 0),r["username"].lower()),default=None)
    cup_competitions=len({c["competition"] for c in cups})
    cup_seasons=len({c["season_label"] for c in cups})
    fantasy_matches=[]
    for m in week_matches:
        mid=int(m["id"]); counts=community.get(mid,{}); total=sum(counts.values())
        pct={p:round(counts.get(p,0)*100/total) if total else 0 for p in ("HOME","DRAW","AWAY")}
        try:
            kickoff_local = datetime.fromisoformat(m["utcDate"].replace("Z", "+00:00")).astimezone(timezone(timedelta(hours=3))).strftime("%H:%M")
        except (KeyError, ValueError, TypeError):
            kickoff_local = "--:--"
        fantasy_matches.append({"id":mid,"home":m["homeTeam"].get("shortName") or m["homeTeam"]["name"],"home_name":m["homeTeam"]["name"],"home_crest":m["homeTeam"].get("crest"),"away":m["awayTeam"].get("shortName") or m["awayTeam"]["name"],"away_name":m["awayTeam"]["name"],"away_crest":m["awayTeam"].get("crest"),"kickoff":m["utcDate"],"kickoff_local":kickoff_local,"pick":my_picks.get(mid),"percentages":pct,"has_community_picks":total>0})
    content="""<h2>🏆 Fantasy</h2><p class="small">Make predictions, earn points and compete with other players.</p><p><a class="btn" href="{{ url_for('fortnightly_challenge') }}">🏆 Football Fortnightly Challenge</a></p><div class="fantasy-tabs"><button class="tab active" data-index="0" type="button">My Predictions</button><button class="tab" data-index="1" type="button">Games &amp; Points</button><button class="tab" data-index="2" type="button">My Cups</button><button class="tab" data-index="3" type="button">FF Hub</button></div><div class="slider" id="fantasySlider">
    <section class="slide"><div class="week">{% if previous_week %}<a href="{{ url_for('predictions',gameweek=previous_week) }}">← Previous</a>{% else %}<span></span>{% endif %}<b>Gameweek {{ selected or 'Upcoming' }}</b>{% if next_week %}<a href="{{ url_for('predictions',gameweek=next_week) }}">Next →</a>{% else %}<span></span>{% endif %}</div><p class="small">Choose your result for each match. Your choices save automatically.</p>{% if error %}<div class="flash warning">{{ error }}</div>{% endif %}
    {% if fantasy_matches %}<div class="prediction-progress"><div><b><span id="predictionDone">{{ fantasy_matches|selectattr('pick')|list|length }}</span> / {{ fantasy_matches|length }}</b><span class="small"> matches predicted</span></div><span class="small" id="predictionProgressLabel">{% if fantasy_matches|selectattr('pick')|list|length == fantasy_matches|length %}All predictions complete{% else %}Complete your gameweek picks{% endif %}</span><div class="prediction-progress-track"><span id="predictionProgressFill" style="width:{{ (fantasy_matches|selectattr('pick')|list|length * 100 / fantasy_matches|length)|round|int }}%"></span></div></div><div class="fantasy-match-scroll"><form method="post" id="predictionForm"><input type="hidden" name="gameweek" value="{{ selected or '' }}">{% for m in fantasy_matches %}<div class="fantasy-card" data-match-id="{{ m.id }}"><div class="prediction-kickoff"><span>MATCH {{ loop.index }}</span><b>{{ m.kickoff_local }}</b></div><div class="fantasy-grid"><b class="club-line" style="justify-content:center">{% if m.home_crest %}<img class="club-badge" src="{{ m.home_crest|e }}" alt="{{ m.home_name|e }} badge" loading="lazy" decoding="async">{% else %}<span>⚽</span>{% endif %}<span class="club-name">{{ m.home }}</span></b><b class="draw-heading">DRAW</b><b class="club-line" style="justify-content:center">{% if m.away_crest %}<img class="club-badge" src="{{ m.away_crest|e }}" alt="{{ m.away_name|e }} badge" loading="lazy" decoding="async">{% else %}<span>⚽</span>{% endif %}<span class="club-name">{{ m.away }}</span></b></div><div class="percentages"><span>{{ m.percentages.HOME }}%</span><span>{{ m.percentages.DRAW }}%</span><span>{{ m.percentages.AWAY }}%</span></div><div class="percent-track"><span class="home-share" style="width:{{ m.percentages.HOME }}%"></span><span class="draw-share" style="width:{{ m.percentages.DRAW }}%"></span><span class="away-share" style="width:{{ m.percentages.AWAY }}%"></span></div><div class="radio-grid">{% for value in ['HOME','DRAW','AWAY'] %}<label title="{{ value }}" class="{% if m.pick==value %}chosen{% endif %}"><input type="radio" name="pick_{{ m.id }}" value="{{ value }}" {% if m.pick==value %}checked{% endif %}>{% if value=='HOME' %}{% if m.home_crest %}<img class="club-badge club-badge-sm" src="{{ m.home_crest|e }}" alt="" loading="lazy" decoding="async">{% endif %}{{ m.home }}{% elif value=='AWAY' %}{% if m.away_crest %}<img class="club-badge club-badge-sm" src="{{ m.away_crest|e }}" alt="" loading="lazy" decoding="async">{% endif %}{{ m.away }}{% else %}Draw{% endif %}</label>{% endfor %}</div><div class="small prediction-save-status" aria-live="polite" style="min-height:16px;text-align:center">{% if m.pick %}✓ Saved{% else %}Choose your prediction{% endif %}</div></div>{% endfor %}<p class="small" id="predictionSaveNotice" aria-live="polite" style="text-align:center;min-height:18px">Your choices save automatically when tapped.</p><noscript><button style="width:100%" type="submit">Save Predictions</button></noscript></form></div>{% else %}<p class="small">No upcoming matches are available for predictions.</p>{% endif %}</section>
    <section class="slide"><h3>Games &amp; Points</h3><p class="small">Your results for the current 10-match round.</p><div class="stats-grid">{% for value,label in [(stats.total_points,'Points'),(stats.completed,'Games Played'),(stats.losses,'Losses'),(stats.wins,'Wins')] %}<div class="stat"><strong>{{ value }}</strong>{{ label }}</div>{% endfor %}</div><h3>Previous Rounds</h3><p class="small">Swipe sideways to review your predictions from earlier gameweeks.</p>{% if history_rounds %}<div class="history-slider" id="predictionHistorySlider">{% for round in history_rounds %}<section class="history-round"><h4>Gameweek {{ round.matchday }}</h4>{% for p in round.predictions %}<div class="result"><span><b class="club-line">{% if p.home_crest %}<img class="club-badge club-badge-sm" src="{{ p.home_crest|e }}" alt="" loading="lazy" decoding="async">{% endif %}{{ p.home_team }} vs {% if p.away_crest %}<img class="club-badge club-badge-sm" src="{{ p.away_crest|e }}" alt="" loading="lazy" decoding="async">{% endif %}{{ p.away_team }}</b><br><small class="small">{{ p.pick }}</small></span><b>{% if p.points==3 %}+3 pts{% else %}0 pts{% endif %}</b></div>{% endfor %}</section>{% endfor %}</div><div class="small" id="historyRoundPosition">Round 1 of {{ history_rounds|length }}</div>{% else %}<p class="small">Your previous completed rounds will appear here.</p>{% endif %}</section>
    <section class="slide"><h3>🏆 My Cups</h3><p class="small">Your personal trophy cabinet — every Head-to-Head title you have earned.</p>
    <div class="fantasy-cup-hero"><div class="ffhub-trophy-mark"><span class="trophy-art">🏆</span><span class="trophy-name">FF HUB</span></div><div class="ffhub-trophy-heading">FF HUB TROPHY</div><div class="fantasy-cup-total">{{ cups|length }}</div><b>TOTAL TROPHIES WON</b><p class="small" style="margin:6px 0 0">Your Head-to-Head championship honours in Football Hub</p></div>
    <h4 style="margin:16px 0 8px">YOUR HONOURS</h4><div class="fantasy-honours"><div class="fantasy-honour"><strong>{{ cup_seasons }}</strong><span class="small">Winning seasons</span></div><div class="fantasy-honour"><strong>{{ cup_competitions }}</strong><span class="small">Different competitions won</span></div></div>
    <h4 style="margin:19px 0 8px">🏅 TROPHY CABINET</h4>{% if cups %}{% for c in cups %}<div class="fantasy-cup-item"><span class="fantasy-cup-icon">🏆</span><span class="fantasy-cup-copy"><b>{{ c.competition }}</b><span class="fantasy-cup-meta">{{ c.season_label }}{% if c.awarded_at %} · Awarded {{ c.awarded_at.strftime('%d %b %Y') }}{% endif %}</span></span><span class="fantasy-cup-status">CHAMPION</span></div>{% endfor %}{% else %}<div class="fantasy-cup-empty"><div class="empty-icon">🏆</div><b>Your trophy cabinet is waiting.</b><p class="fantasy-cup-subtitle">Win a Head-to-Head competition to earn your first cup. Your titles will appear here automatically when they are awarded.</p></div>{% endif %}</section>
    <section class="slide"><h3>🏆 FF Hub</h3><p class="small">The Football Hub community leaderboard and hall of fame.</p>
    <div class="fantasy-rank-card"><div><span class="small">YOUR ALL-TIME POSITION</span><strong>{% if community_position %}#{{ community_position }}{% else %}—{% endif %}</strong></div><div><span class="small">PLAYERS RANKED</span><strong>{{ community_size }}</strong></div><p class="small">Your position is based on total points, then wins and draws. The table below shows the top 20 players.</p></div>
    {% if leaderboard %}<div class="fantasy-podium">{% if leaderboard|length > 1 %}<div class="fantasy-podium-item"><span class="fantasy-podium-medal">🥈</span><span class="fantasy-podium-name">{{ leaderboard[1].username }}</span><small class="small">{{ leaderboard[1].points }} pts</small></div>{% else %}<div></div>{% endif %}<div class="fantasy-podium-item first"><span class="fantasy-podium-medal">🏆</span><span class="fantasy-podium-name">{{ leaderboard[0].username }}</span><small class="small">{{ leaderboard[0].points }} pts</small><b style="display:block;color:#f0c65b;font-size:10px;margin-top:4px">1ST PLACE</b></div>{% if leaderboard|length > 2 %}<div class="fantasy-podium-item"><span class="fantasy-podium-medal">🥉</span><span class="fantasy-podium-name">{{ leaderboard[2].username }}</span><small class="small">{{ leaderboard[2].points }} pts</small></div>{% else %}<div></div>{% endif %}</div>{% else %}<p class="small">The community leaderboard will appear here when players start earning points.</p>{% endif %}
    <h4 style="margin:16px 0 8px">COMMUNITY LEADERBOARD</h4><div class="fantasy-ffhub-table"><table><tr><th>Rank</th><th>Player</th><th>Games</th><th>Wins</th><th>Draws</th><th>Losses</th><th>Points</th></tr>{% for p in leaderboard %}<tr><td>#{{ loop.index }}</td><td>{{ p.username }}</td><td>{{ p.games_played }}</td><td>{{ p.wins }}</td><td>{{ p.draws }}</td><td>{{ p.losses }}</td><td><strong>{{ p.points }}</strong></td></tr>{% else %}<tr><td colspan="7">No leaderboard entries yet.</td></tr>{% endfor %}</table></div>
    <div class="fantasy-records"><h4 style="margin:0 0 4px">🏅 COMMUNITY RECORDS</h4><div class="fantasy-record-row"><span>👑 All-time points leader</span><strong>{% if record_points %}{{ record_points.username }} · {{ record_points.points }} pts{% else %}—{% endif %}</strong></div><div class="fantasy-record-row"><span>⚽ Most wins</span><strong>{% if record_wins %}{{ record_wins.username }} · {{ record_wins.wins }}{% else %}—{% endif %}</strong></div><div class="fantasy-record-row"><span>🎯 Most games played</span><strong>{% if record_games %}{{ record_games.username }} · {{ record_games.games_played }}{% else %}—{% endif %}</strong></div></div></section></div>
   </script>
<script>
(function(){
    const form = document.getElementById('predictionForm');
    if (!form) return;

    const notice = document.getElementById('predictionSaveNotice');
    const pendingSaves = new Map();

    form.addEventListener('change', function(event){
        const input = event.target;
        if (!input.matches('input[type="radio"][name^="pick_"]')) return;

        const card = input.closest('.fantasy-card');
        if (!card) return;

        const matchId = Number(card.dataset.matchId);
        const pick = input.value;
        const status = card.querySelector('.prediction-save-status');
        card.querySelectorAll('.radio-grid label').forEach(label => label.classList.toggle('chosen', !!label.querySelector('input:checked')));
        if (status) status.textContent = 'Saving…';
        if (notice) notice.textContent = 'Saving your prediction…';
        const done = [...form.querySelectorAll('.fantasy-card')].filter(item => item.querySelector('input[type=radio]:checked')).length;
        const total = form.querySelectorAll('.fantasy-card').length;
        const doneNode = document.getElementById('predictionDone');
        const fillNode = document.getElementById('predictionProgressFill');
        const labelNode = document.getElementById('predictionProgressLabel');
        if (doneNode) doneNode.textContent = done;
        if (fillNode) fillNode.style.width = (total ? done * 100 / total : 0) + '%';
        if (labelNode) labelNode.textContent = done === total ? 'All predictions complete' : 'Complete your gameweek picks';

        // Keep saves for each match in tap order so a quick second change wins.
        const previous = pendingSaves.get(matchId) || Promise.resolve();
        const save = previous.catch(function(){}).then(async function(){
            const response = await fetch(form.action || window.location.href, {
                method: 'POST',
                credentials: 'same-origin',
                headers: {
                    'Content-Type': 'application/json',
                    'X-Requested-With': 'XMLHttpRequest'
                },
                body: JSON.stringify({match_id: matchId, pick: pick})
            });
            const result = await response.json().catch(function(){ return {}; });
            if (!response.ok || !result.success) {
                throw new Error(result.message || 'Could not save this prediction.');
            }
            const selected = card.querySelector('input[type="radio"]:checked');
            if (selected && selected.value === pick && status) status.textContent = '✓ Saved';
            card.querySelectorAll('.radio-grid label').forEach(label => label.classList.toggle('chosen', !!label.querySelector('input:checked')));
            if (notice) notice.textContent = 'Prediction saved automatically.';
        }).catch(function(error){
            if (status) status.textContent = 'Not saved — tap to retry';
            if (notice) notice.textContent = error.message || 'Could not save. Please try again.';
        }).finally(function(){
            if (pendingSaves.get(matchId) === save) pendingSaves.delete(matchId);
        });
        pendingSaves.set(matchId, save);
    });
})();
</script>
<script>
(function(){
    const history=document.getElementById('predictionHistorySlider');
    const position=document.getElementById('historyRoundPosition');
    if(!history||!position)return;
    function update(){
        const count=history.querySelectorAll('.history-round').length;
        const index=Math.max(0,Math.min(count-1,Math.round(history.scrollLeft/history.clientWidth)));
        position.textContent='Round '+(index+1)+' of '+count;
    }
    history.addEventListener('scroll',update,{passive:true});
    window.addEventListener('resize',update);
    update();
})();
</script>
<script>
(function(){
    const slider = document.getElementById('fantasySlider');
    if (!slider) return;

    const slides = [...slider.querySelectorAll('.slide')];
    const tabs = document.querySelectorAll('.fantasy-tabs .tab');
    let timer;

    function currentIndex(){
        if (!slider.clientWidth) return 0;
        return Math.max(0, Math.min(slides.length - 1,
            Math.round(slider.scrollLeft / slider.clientWidth)));
    }

    function setActive(index){
        tabs.forEach((button, i) => {
            button.classList.toggle('active', i === index);
        });
    }

    function updateHeight(){
        const index = currentIndex();
        const currentSlide = slides[index];
        if (!currentSlide) return;
        slider.style.height = currentSlide.scrollHeight + 'px';
        setActive(index);
    }

    // The tabs must work by touch as well as by swiping the pages.
    tabs.forEach(button => {
        button.addEventListener('click', function(){
            const index = Number(button.dataset.index);
            if (!Number.isInteger(index) || index < 0 || index >= slides.length) return;
            setActive(index);
            slider.scrollTo({left: index * slider.clientWidth, behavior: 'smooth'});
            clearTimeout(timer);
            timer = setTimeout(updateHeight, 350);
        });
    });

    slider.addEventListener('scroll', function(){
        clearTimeout(timer);
        timer = setTimeout(updateHeight, 140);
    }, {passive: true});

    window.addEventListener('resize', function(){
        const index = currentIndex();
        slider.scrollLeft = index * slider.clientWidth;
        updateHeight();
    });

    updateHeight();
})();
</script>"""
    return page("Fantasy",content,error=error,fantasy_matches=fantasy_matches,selected=selected,previous_week=previous_week,next_week=next_week,stats=stats,my_rows=my_rows,history_rounds=history_rounds,leaderboard=leaderboard,cups=cups,cup_competitions=cup_competitions,cup_seasons=cup_seasons,record_points=record_points,record_wins=record_wins,record_games=record_games,community_position=community_position,community_size=community_size)


@app.route("/challenge", methods=["GET", "POST"])
@login_required
def fortnightly_challenge():
    matches, api_error = get_fixtures()
    round_row = _get_or_create_challenge_round(matches)
    _challenge_sync(round_row, matches)
    user_id = int(session["user_id"])
    if request.method == "POST":
        action = request.form.get("action", "")
        if action == "join":
            with get_db() as db:
                db.execute("INSERT INTO challenge_members(user_id) VALUES(%s) ON CONFLICT(user_id) DO NOTHING", (user_id,))
            flash("You have joined the Football Fortnightly Challenge. You will be entered automatically in future rounds.", "success")
            return redirect(url_for("fortnightly_challenge"))
        if action == "leave":
            with get_db() as db:
                db.execute("DELETE FROM challenge_members WHERE user_id=%s", (user_id,))
            flash("You have left the challenge. You can rejoin later.", "success")
            return redirect(url_for("fortnightly_challenge"))
        if action == "save":
            with get_db() as db:
                member = db.execute("SELECT user_id FROM challenge_members WHERE user_id=%s", (user_id,)).fetchone()
                if not member:
                    flash("Join the challenge first to submit predictions.", "warning")
                    return redirect(url_for("fortnightly_challenge"))
                allowed = db.execute("SELECT match_id,kickoff FROM challenge_matches WHERE round_id=%s AND status IN ('SCHEDULED','TIMED')", (round_row["id"],)).fetchall()
                for fixture in allowed:
                    mid = int(fixture["match_id"])
                    pick = request.form.get(f"pick_{mid}")
                    if pick not in ("HOME", "DRAW", "AWAY") or fixture["kickoff"] <= datetime.now(timezone.utc):
                        continue
                    db.execute("""INSERT INTO challenge_picks(round_id,user_id,match_id,pick,points)
                        VALUES(%s,%s,%s,%s,NULL) ON CONFLICT(round_id,user_id,match_id)
                        DO UPDATE SET pick=EXCLUDED.pick WHERE challenge_picks.points IS NULL""",
                        (round_row["id"], user_id, mid, pick))
            flash("Your challenge predictions have been saved. Missed matches remain at zero points.", "success")
            return redirect(url_for("fortnightly_challenge"))

    with get_db() as db:
        joined = bool(db.execute("SELECT user_id FROM challenge_members WHERE user_id=%s", (user_id,)).fetchone())
        fixtures = db.execute("""SELECT cm.*,cp.pick,cp.points FROM challenge_matches cm
            LEFT JOIN challenge_picks cp ON cp.round_id=cm.round_id AND cp.match_id=cm.match_id AND cp.user_id=%s
            WHERE cm.round_id=%s ORDER BY cm.kickoff""", (user_id, round_row["id"])).fetchall()
        leaderboard = db.execute("""SELECT u.username,COALESCE(SUM(cp.points),0) AS points,
            COUNT(cp.id) FILTER(WHERE cp.points IS NOT NULL) AS played,
            EXISTS(SELECT 1 FROM challenge_titles ct WHERE ct.user_id=u.id) AS has_title
            FROM challenge_members m JOIN users u ON u.id=m.user_id
            LEFT JOIN challenge_picks cp ON cp.user_id=m.user_id AND cp.round_id=%s
            GROUP BY u.id,u.username ORDER BY points DESC,u.username""", (round_row["id"],)).fetchall()
        titles = db.execute("SELECT COUNT(*) FROM challenge_titles WHERE user_id=%s", (user_id,)).fetchone()[0]
        my_title = db.execute("SELECT title FROM challenge_titles WHERE round_id=%s AND user_id=%s", (round_row["id"], user_id)).fetchone()
    kenya_tz = timezone(timedelta(hours=3))
    fixture_view = []
    for fixture in fixtures:
        item = dict(fixture)
        item["kickoff_local"] = fixture["kickoff"].astimezone(kenya_tz).strftime("%a %d %b · %H:%M")
        fixture_view.append(item)
    content = """<section class='panel'>
      <h2>🏆 Football Fortnightly Challenge</h2>
      <p class='small'>A Premier League challenge every 14 days. Predict 10 matches, earn 3 points for each correct result, and compete for the Fortnightly Champion title.</p>
      <div class='grid'><div><b>{{ fixture_view|length }} / 10</b><p class='small'>Challenge matches</p></div><div><b>{{ titles }}</b><p class='small'>Titles you have won</p></div></div>
      <p class='small'>No entry fees and no cash prizes. Winners receive the title; tied winners share it. Postponed or cancelled matches are removed. Missed predictions score zero, and you may leave or rejoin at any time.</p>
      {% if my_title %}<p class='tag'>🏆 {{ my_title.title }}</p>{% endif %}
      {% if not joined %}<form method='post'><input type='hidden' name='action' value='join'><button type='submit'>Join challenge</button></form>{% else %}<span class='tag'>✓ You are a challenge member — future rounds are automatic</span><form method='post' style='margin-top:10px'><input type='hidden' name='action' value='leave'><button class='secondary' type='submit'>Leave challenge</button></form>{% endif %}
      <p class='small'>Round status: {{ round_row.status }} · Ends {{ round_row.ends_at.astimezone(kenya_tz).strftime('%d %b %Y, %H:%M') }} (Kenya time)</p>
      {% if api_error %}<p class='small'>{{ api_error }}</p>{% endif %}
    </section>
    {% if joined %}<section class='panel'><h3>Your challenge predictions</h3>
      {% if fixture_view %}<form method='post'><input type='hidden' name='action' value='save'>
      {% for m in fixture_view %}<div class='fantasy-card'><div class='small'>MATCH {{ loop.index }} · {{ m.kickoff_local }}</div><div class='result'><b>{{ m.home_team }}</b><span>vs</span><b>{{ m.away_team }}</b></div>
      {% if m.status in ['SCHEDULED','TIMED'] and m.kickoff > now %}<div class='radio-grid'>{% for v,label in [('HOME',m.home_team),('DRAW','Draw'),('AWAY',m.away_team)] %}<label><input type='radio' name='pick_{{ m.match_id }}' value='{{ v }}' {% if m.pick==v %}checked{% endif %}>{{ label }}</label>{% endfor %}</div>{% else %}<p class='small'>{% if m.status=='FINISHED' %}Finished · {% if m.points is not none %}{{ m.points }} points{% else %}Result pending sync{% endif %}{% else %}{{ m.status }}{% endif %}</p>{% endif %}</div>{% endfor %}
      <button type='submit'>Save challenge predictions</button></form>{% else %}<p class='small'>The next eligible Premier League fixtures will appear here when the fixture list is available.</p>{% endif %}
    </section>{% endif %}
    <section class='panel'><h3>Round leaderboard</h3>{% for player in leaderboard %}<div class='result'><span>{{ loop.index }}. {{ player.username }}{% if player.has_title %} <span class='tag'>🏆 Fortnightly Champion</span>{% endif %}</span><b>{{ player.points }} pts</b></div>{% else %}<p class='small'>Join the challenge to appear on the leaderboard.</p>{% endfor %}</section>"""
    return page("Fortnightly Challenge", content, fixture_view=fixture_view, joined=joined,
                titles=titles, my_title=my_title, round_row=round_row, leaderboard=leaderboard,
                api_error=api_error, kenya_tz=kenya_tz, now=datetime.now(timezone.utc))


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
    content="""<section class="panel"><h2>💚 Follow your club</h2>{% if error %}<div class="flash warning">{{ error }}</div>{% endif %}<form method="post"><label>Premier League club</label><select name="team_id" required><option value="">Select a club</option>{% for t in teams %}<option value="{{ t.id }}">{{ t.name }}</option>{% endfor %}</select><button>Follow club</button></form></section><section class="panel"><h2>My followed clubs</h2>{% for t in followed %}<div class="result"><span class="club-line">{% if t.crest %}<img class="club-badge" src="{{ t.crest|e }}" alt="{{ t.team_name|e }} badge" loading="lazy" decoding="async">{% else %}<span>⚽</span>{% endif %}<b>{{ t.team_name }}</b></span><form method="post" action="{{ url_for('unfollow',team_id=t.team_id) }}"><button class="secondary">Unfollow</button></form></div>{% else %}<p class="small">You are not following any clubs yet.</p>{% endfor %}</section><section class="panel"><h2>📣 Updates for my clubs</h2>{% if fixture_error %}<p class="small">{{ fixture_error }}</p>{% endif %}{% for m in updates %}<div class="result"><span><span class="club-line">{% if m.homeTeam.crest %}<img class="club-badge club-badge-sm" src="{{ m.homeTeam.crest|e }}" alt="" loading="lazy" decoding="async">{% endif %}{{ m.homeTeam.name }}</span> v <span class="club-line">{% if m.awayTeam.crest %}<img class="club-badge club-badge-sm" src="{{ m.awayTeam.crest|e }}" alt="" loading="lazy" decoding="async">{% endif %}{{ m.awayTeam.name }}</span><br><small class="small">{{ m.kickoff_local }}</small></span><span class="tag">{{ m.status }} · {% if m.status=='FINISHED' %}{{ (m.score.fullTime or {}).get('home','-') }}-{{ (m.score.fullTime or {}).get('away','-') }}{% endif %}</span></div>{% else %}<p class="small">Follow a club to see its fixtures and results here.</p>{% endfor %}</section>"""
    return page("Clubs",content,teams=teams,followed=followed,error=error,updates=updates,fixture_error=fixture_error)


@app.route("/unfollow/<int:team_id>",methods=["POST"])
@login_required
def unfollow(team_id):
    with get_db() as db: db.execute("DELETE FROM follows WHERE user_id=%s AND team_id=%s",(session["user_id"],team_id))
    flash("Club removed from your followed teams.","success"); return redirect(url_for("clubs"))


def save_rank_movements(db, competition_type, competition_id, ranked_rows, persist=True):
    """Compare current positions with the last saved standings and persist them."""
    previous_rows = db.execute(
        "SELECT user_id,rank FROM league_rank_snapshots WHERE competition_type=%s AND competition_id=%s",
        (competition_type, competition_id)).fetchall()
    previous = {int(row["user_id"]): int(row["rank"]) for row in previous_rows}
    movements = {}
    for position, row in enumerate(ranked_rows, start=1):
        uid = int(row["id"])
        old_position = previous.get(uid)
        movement = "same" if old_position is None or position == old_position else "up" if position < old_position else "down"
        movements[uid] = movement
        if persist:
            db.execute("""INSERT INTO league_rank_snapshots(competition_type,competition_id,user_id,rank,updated_at)
                VALUES(%s,%s,%s,%s,CURRENT_TIMESTAMP)
                ON CONFLICT(competition_type,competition_id,user_id)
                DO UPDATE SET rank=EXCLUDED.rank,updated_at=CURRENT_TIMESTAMP""",
                (competition_type, competition_id, uid, position))
    return movements


@app.route("/leagues",methods=["GET","POST"])
@login_required
def leagues():
    try: award_h2h_cups_if_season_ended()
    except Exception as exc: app.logger.exception("Cup award check failed: %s",exc)
    tab=request.args.get("tab","leagues")
    if tab not in ("leagues","head-to-head","cups"): tab="leagues"
    if request.method=="POST":
        action=request.form.get("action","")
        if action=="create-league":
            name=request.form.get("name","").strip(); visibility=request.form.get("visibility","public")
            if not 3<=len(name)<=40 or visibility not in ("public","private"):
                flash("Use a league name of 3–40 characters and choose a valid league type.","error")
            else:
                code="L-"+secrets.token_hex(4).upper()
                with get_db() as db:
                    league=db.execute("INSERT INTO leagues(name,owner_id,visibility,invite_code) VALUES(%s,%s,%s,%s) RETURNING id",
                                      (name,session["user_id"],visibility,code)).fetchone()
                    db.execute("INSERT INTO league_members(league_id,user_id) VALUES(%s,%s) ON CONFLICT DO NOTHING",(league["id"],session["user_id"]))
                flash(f"League created. Share this invite code: {code}","success")
            return redirect(url_for("leagues",tab="leagues"))
        if action=="create-h2h":
            name=request.form.get("name","").strip()
            if not 3<=len(name)<=40:
                flash("Use a competition name of 3–40 characters.","error")
            else:
                code="H2H-"+secrets.token_hex(4).upper()
                with get_db() as db:
                    comp=db.execute("INSERT INTO h2h_leagues(name,owner_id,invite_code) VALUES(%s,%s,%s) RETURNING id",
                                    (name,session["user_id"],code)).fetchone()
                    db.execute("INSERT INTO h2h_members(h2h_league_id,user_id) VALUES(%s,%s)",(comp["id"],session["user_id"]))
                flash(f"Head-to-Head competition created. Share this code: {code}","success")
            return redirect(url_for("leagues",tab="head-to-head"))
        if action=="search-code":
            code=request.form.get("invite_code","").strip().upper()
            if not code:
                flash("Enter an invite code.","warning")
                return redirect(url_for("leagues",tab=request.form.get("return_tab","leagues")))
            with get_db() as db:
                ordinary=db.execute("SELECT invite_code FROM leagues WHERE UPPER(invite_code)=%s",(code,)).fetchone()
                h2h=db.execute("SELECT invite_code FROM h2h_leagues WHERE UPPER(invite_code)=%s",(code,)).fetchone()
            if ordinary: return redirect(url_for("join_league",invite_code=ordinary["invite_code"]))
            if h2h: return redirect(url_for("join_h2h",invite_code=h2h["invite_code"]))
            flash("We couldn't find a competition with that code. Check it and try again.","error")
            return redirect(url_for("leagues",tab=request.form.get("return_tab","leagues")))
    with get_db() as db:
        mine=db.execute("""SELECT l.*,(SELECT COUNT(*) FROM league_members x WHERE x.league_id=l.id) AS member_count
            FROM leagues l JOIN league_members lm ON lm.league_id=l.id WHERE lm.user_id=%s ORDER BY l.created_at DESC""",(session["user_id"],)).fetchall()
        public=db.execute("""SELECT l.*,(SELECT COUNT(*) FROM league_members x WHERE x.league_id=l.id) AS member_count
            FROM leagues l WHERE l.visibility='public' AND NOT EXISTS
            (SELECT 1 FROM league_members x WHERE x.league_id=l.id AND x.user_id=%s) ORDER BY l.created_at DESC""",(session["user_id"],)).fetchall()
        h2h_mine=db.execute("""SELECT h.*,(SELECT COUNT(*) FROM h2h_members m WHERE m.h2h_league_id=h.id) AS member_count
            FROM h2h_leagues h JOIN h2h_members hm ON hm.h2h_league_id=h.id WHERE hm.user_id=%s ORDER BY h.created_at DESC""",(session["user_id"],)).fetchall()
        # One aggregate query supplies both the top-100 leaderboard and
        # all-time community records, avoiding a second full predictions scan.
        ffhub_records=db.execute("""SELECT u.username,COALESCE(SUM(p.points),0) AS points,
            COUNT(p.id) FILTER(WHERE p.points IS NOT NULL) AS games_played,
            COUNT(p.id) FILTER(WHERE p.points=3 AND p.pick IN ('HOME','AWAY')) AS wins,
            COUNT(p.id) FILTER(WHERE p.points=3 AND p.pick='DRAW') AS draws,
            COUNT(p.id) FILTER(WHERE p.points=0) AS losses
            FROM users u LEFT JOIN predictions p ON p.user_id=u.id
            GROUP BY u.id,u.username ORDER BY points DESC,wins DESC,draws DESC,u.username""").fetchall()
        ffhub_rows=ffhub_records[:100]
        cups=db.execute("""SELECT c.season_label,h.name AS competition,u.username,c.awarded_at
            FROM h2h_cups c JOIN h2h_leagues h ON h.id=c.h2h_league_id JOIN users u ON u.id=c.user_id
            WHERE c.user_id=%s ORDER BY c.awarded_at DESC""",(session["user_id"],)).fetchall()

        # Save positions for compact league rows and movement arrows.
        mine_with_ranks=[]
        for league_row in mine:
            ranked=db.execute("""WITH member_counts AS (
                    SELECT lm.user_id,COUNT(p.id) FILTER(WHERE p.points IS NOT NULL) AS completed
                    FROM league_members lm LEFT JOIN predictions p ON p.user_id=lm.user_id
                    WHERE lm.league_id=%s GROUP BY lm.user_id
                ), baseline AS (
                    SELECT COALESCE(MIN(completed) FILTER(WHERE completed>0),0)::int AS shared_games FROM member_counts
                ), ranked_predictions AS (
                    SELECT p.user_id,p.points,ROW_NUMBER() OVER(PARTITION BY p.user_id
                        ORDER BY p.kickoff DESC NULLS LAST,p.id DESC) AS rn
                    FROM predictions p JOIN league_members lm ON lm.user_id=p.user_id
                    WHERE lm.league_id=%s AND p.points IS NOT NULL
                )
                SELECT u.id,u.username,COALESCE(SUM(r.points),0) AS points
                FROM member_counts mc JOIN users u ON u.id=mc.user_id CROSS JOIN baseline b
                LEFT JOIN ranked_predictions r ON r.user_id=mc.user_id AND r.rn<=b.shared_games
                GROUP BY u.id,u.username ORDER BY points DESC,u.username""",
                (league_row["id"],league_row["id"])).fetchall()
            movements=save_rank_movements(db,"classic",league_row["id"],ranked,persist=False)
            mine_with_ranks.append({**dict(league_row),
                "my_rank":next((i for i,r in enumerate(ranked,1) if int(r["id"])==int(session["user_id"])),None),
                "rank_movement":movements.get(int(session["user_id"]),"new")})
        mine=mine_with_ranks

        h2h_with_ranks=[]
        for h2h_row in h2h_mine:
            ranked=db.execute("""SELECT u.id,u.username,
                COALESCE(SUM(r.points_a) FILTER(WHERE r.player_a=u.id),0)+COALESCE(SUM(r.points_b) FILTER(WHERE r.player_b=u.id),0) AS h2h_points,
                COALESCE(SUM(r.correct_a) FILTER(WHERE r.player_a=u.id),0)+COALESCE(SUM(r.correct_b) FILTER(WHERE r.player_b=u.id),0) AS correct
                FROM h2h_members hm JOIN users u ON u.id=hm.user_id
                LEFT JOIN h2h_results r ON r.h2h_league_id=hm.h2h_league_id AND (r.player_a=u.id OR r.player_b=u.id)
                WHERE hm.h2h_league_id=%s GROUP BY u.id,u.username
                ORDER BY h2h_points DESC,correct DESC,u.username""",(h2h_row["id"],)).fetchall()
            movements=save_rank_movements(db,"h2h",h2h_row["id"],ranked,persist=False)
            h2h_with_ranks.append({**dict(h2h_row),
                "my_rank":next((i for i,r in enumerate(ranked,1) if int(r["id"])==int(session["user_id"])),None),
                "rank_movement":movements.get(int(session["user_id"]),"new")})
        h2h_mine=h2h_with_ranks
    ffhub_record_points=max(ffhub_records,key=lambda r:(int(r["points"] or 0),int(r["wins"] or 0),r["username"].lower()),default=None)
    ffhub_record_wins=max(ffhub_records,key=lambda r:(int(r["wins"] or 0),int(r["points"] or 0),r["username"].lower()),default=None)
    ffhub_record_games=max(ffhub_records,key=lambda r:(int(r["games_played"] or 0),int(r["points"] or 0),r["username"].lower()),default=None)
    cup_competitions=len({c["competition"] for c in cups})
    cup_seasons=len({c["season_label"] for c in cups})
    content="""<div class='fantasy-tabs league-tabs' data-initial="{{ 0 if tab=='leagues' else 1 if tab=='head-to-head' else 2 }}">
    <button class='tab active' data-index='0' type='button'>Leagues</button>
    <button class='tab' data-index='1' type='button'>Head-to-Head</button>
    <button class='tab' data-index='2' type='button'>Cups</button>
    </div>

    <div class='slider' id='leagueSlider'>

    <section class='slide'>
    <section class='panel'><h2>Create a League</h2><form method='post'><input type='hidden' name='action' value='create-league'><label>League name</label><input name='name' minlength='3' maxlength='40' required><label>League type</label><select name='visibility'><option value='public'>Public league</option><option value='private'>Private league</option></select><button>+ Create League</button></form></section>

    <section class='panel'><h2>Find a League</h2><form method='post'><input type='hidden' name='action' value='search-code'><input type='hidden' name='return_tab' value='leagues'><label>Enter league invite code</label><input name='invite_code' placeholder='Enter your friend's league code' autocomplete='off' required><button>Search Code</button></form></section>

    <section class='league-mini-list'><h2>Classic Leagues</h2>{% for l in mine %}<a class='league-mini-row' href='{{ url_for('league_detail',league_id=l.id) }}'><span class='league-mini-rank'>{% if l.rank_movement=='up' %}<i class='rank-move up'>↑</i>{% elif l.rank_movement=='down' %}<i class='rank-move down'>↓</i>{% elif l.rank_movement=='same' %}<i class='rank-move same'>✓</i>{% else %}<i class='rank-move new'>•</i>{% endif %}{{ l.my_rank or '—' }}</span><span class='league-mini-name'>{{ l.name }}</span></a>{% else %}<p class='small' style='padding:8px'>You have not joined any leagues yet.</p>{% endfor %}</section>

    <section class='league-mini-list'><h2>General Leagues</h2>{% for l in public %}<div class='league-mini-row'><span class='league-mini-rank'>—</span><span class='league-mini-name'>{{ l.name }}</span><form method='post' action='{{ url_for('join_league',invite_code=l.invite_code) }}' style='margin:0'><button type='submit' style='padding:5px 9px;font-size:11px'>Join</button></form></div>{% else %}<p class='small' style='padding:8px'>No public leagues available.</p>{% endfor %}</section>

    <section class='panel' id='ff-hub'><h2 class='ffhub-title'>🏆 FF HUB</h2><p class='small'>Global Football Hub rankings and prediction points.</p><div style='overflow-x:auto'><table><tr><th>Rank</th><th>Player</th><th>Games</th><th>Wins</th><th>Draws</th><th>Losses</th><th>Points</th></tr>{% for p in ffhub_rows %}<tr><td>#{{ loop.index }}</td><td>{{ p.username }}</td><td>{{ p.games_played }}</td><td>{{ p.wins }}</td><td>{{ p.draws }}</td><td>{{ p.losses }}</td><td><b>{{ p.points }}</b></td></tr>{% else %}<tr><td colspan='7'>No leaderboard entries yet.</td></tr>{% endfor %}</table></div>
    <div class='fantasy-records'><h4 style='margin:0 0 4px'>🏅 COMMUNITY RECORDS</h4><div class='fantasy-record-row'><span>👑 All-time points leader</span><strong>{% if ffhub_record_points %}{{ ffhub_record_points.username }} · {{ ffhub_record_points.points }} pts{% else %}—{% endif %}</strong></div><div class='fantasy-record-row'><span>⚽ Most wins</span><strong>{% if ffhub_record_wins %}{{ ffhub_record_wins.username }} · {{ ffhub_record_wins.wins }}{% else %}—{% endif %}</strong></div><div class='fantasy-record-row'><span>🎯 Most games played</span><strong>{% if ffhub_record_games %}{{ ffhub_record_games.username }} · {{ ffhub_record_games.games_played }}{% else %}—{% endif %}</strong></div></div></section>
    </section>

    <section class='slide'>
    <section class='panel'><h2>Head-to-Head Leagues</h2><p class='small'>Create a private competition for up to 20 players and invite them using its code. Every player faces every other player in each completed gameweek.</p><form method='post'><input type='hidden' name='action' value='create-h2h'><label>Competition name</label><input name='name' minlength='3' maxlength='40' required><button>+ Create Head-to-Head League</button></form></section>

    <section class='panel'><h2>Find a Head-to-Head League</h2><form method='post'><input type='hidden' name='action' value='search-code'><input type='hidden' name='return_tab' value='head-to-head'><label>Enter Head-to-Head invite code</label><input name='invite_code' placeholder='Enter Head-to-Head code' autocomplete='off' required><button>Search Competition</button></form></section>

    <section class='league-mini-list'><h2>My Head-to-Head Leagues</h2>{% for h in h2h_mine %}<a class='league-mini-row' href='{{ url_for('h2h_detail',league_id=h.id) }}'><span class='league-mini-rank'>{% if h.rank_movement=='up' %}<i class='rank-move up'>↑</i>{% elif h.rank_movement=='down' %}<i class='rank-move down'>↓</i>{% elif h.rank_movement=='same' %}<i class='rank-move same'>✓</i>{% else %}<i class='rank-move new'>•</i>{% endif %}{{ h.my_rank or '—' }}</span><span class='league-mini-name'>{{ h.name }}</span></a>{% else %}<p class='small' style='padding:8px'>No Head-to-Head leagues yet.</p>{% endfor %}</section>
    </section>

    <section class='slide'>
    <section class='panel'><h2>🏆 FF Hub Trophy Cabinet</h2><div class='fantasy-cup-hero'><div class='ffhub-trophy-mark'><span class='trophy-art'>🏆</span><span class='trophy-name'>FF HUB</span></div><div class='ffhub-trophy-heading'>FF HUB TROPHY</div><div class='fantasy-cup-total'>{{ cups|length }}</div><b>TOTAL TROPHIES WON</b><p class='small' style='margin:6px 0 0'>Your Head-to-Head championship honours</p></div>
    <h4 style='margin:16px 0 8px'>YOUR HONOURS</h4><div class='fantasy-honours'><div class='fantasy-honour'><strong>{{ cup_seasons }}</strong><span class='small'>Winning seasons</span></div><div class='fantasy-honour'><strong>{{ cup_competitions }}</strong><span class='small'>Competitions won</span></div></div>
    <h4 style='margin:17px 0 8px'>TROPHY HISTORY</h4>{% for c in cups %}<div class='fantasy-cup-item'><span class='fantasy-cup-icon'>🏆</span><span style='flex:1;min-width:0'><b>{{ c.competition }}</b><br><small class='small'>{{ c.season_label }}</small></span><b style='color:#f0c65b'>CHAMPION</b></div>{% else %}<div class='fantasy-cup-item'><span class='fantasy-cup-icon'>🏆</span><span><b>Your first trophy is waiting.</b><br><small class='small'>Win a Head-to-Head season to add your name here.</small></span></div>{% endfor %}</section>
    </section>

    </div>

    <script>
    (function(){
        const slider=document.getElementById('leagueSlider');
        const tabs=document.querySelectorAll('.league-tabs .tab');
        const tabBar=document.querySelector('.league-tabs');
        if(!slider||!tabs.length||!tabBar)return;

        function setActive(index){
            tabs.forEach((button,i)=>{
                button.classList.toggle('active',i===index);
            });
        }

        tabs.forEach(button=>{
            button.addEventListener('click',()=>{
                const index=Number(button.dataset.index);
                slider.scrollTo({
                    left:index*slider.clientWidth,
                    behavior:'smooth'
                });
                setActive(index);
            });
        });

        let scrollTimer;
        slider.addEventListener('scroll',()=>{
            clearTimeout(scrollTimer);
            scrollTimer=setTimeout(()=>{
                const index=Math.max(0,Math.min(2,
                    Math.round(slider.scrollLeft/slider.clientWidth)
                ));
                setActive(index);
            },80);
        });

        const initialIndex=Number(tabBar.dataset.initial||0);
        slider.scrollLeft=initialIndex*slider.clientWidth;
        setActive(initialIndex);

        window.addEventListener('resize',()=>{
            const activeIndex=Math.max(0,Math.min(2,
                Math.round(slider.scrollLeft/slider.clientWidth)
            ));
            slider.scrollLeft=activeIndex*slider.clientWidth;
        });
    })();
    </script>"""
    return page("Leagues",content,tab=tab,mine=mine,public=public,h2h_mine=h2h_mine,ffhub_rows=ffhub_rows,cups=cups,cup_competitions=cup_competitions,cup_seasons=cup_seasons,ffhub_record_points=ffhub_record_points,ffhub_record_wins=ffhub_record_wins,ffhub_record_games=ffhub_record_games)


@app.route("/h2h/join/<invite_code>",methods=["GET","POST"])
def join_h2h(invite_code):
    h2h_max_members=20
    with get_db() as db:
        comp=db.execute("SELECT id,name,invite_code FROM h2h_leagues WHERE UPPER(invite_code)=UPPER(%s)",(invite_code,)).fetchone()
        if comp:
            member_count=db.execute("SELECT COUNT(*) AS total FROM h2h_members WHERE h2h_league_id=%s",(comp["id"],)).fetchone()["total"]
        else:
            member_count=0
    if not comp:
        flash("This Head-to-Head invite code is invalid.","error"); return redirect(url_for("leagues",tab="head-to-head"))
    if not session.get("user_id"):
        session["pending_h2h_invite_code"]=comp["invite_code"]
        flash("Log in or create an account to join this Head-to-Head league.","warning"); return redirect(url_for("login"))
    if request.method=="POST":
        with get_db() as db:
            # Lock the competition row so two simultaneous joins cannot exceed the 20-player limit.
            db.execute("SELECT id FROM h2h_leagues WHERE id=%s FOR UPDATE",(comp["id"],))
            existing=db.execute("SELECT 1 FROM h2h_members WHERE h2h_league_id=%s AND user_id=%s",(comp["id"],session["user_id"])).fetchone()
            current_count=db.execute("SELECT COUNT(*) AS total FROM h2h_members WHERE h2h_league_id=%s",(comp["id"],)).fetchone()["total"]
            if not existing and current_count>=h2h_max_members:
                flash("This Head-to-Head league is full (maximum 20 players).","warning")
                return redirect(url_for("leagues",tab="head-to-head"))
            if not existing:
                db.execute("INSERT INTO h2h_members(h2h_league_id,user_id) VALUES(%s,%s) ON CONFLICT DO NOTHING",(comp["id"],session["user_id"]))
                username=db.execute("SELECT username FROM users WHERE id=%s",(session["user_id"],)).fetchone()["username"]
                recipients=db.execute("SELECT user_id FROM h2h_members WHERE h2h_league_id=%s AND user_id<>%s",(comp["id"],session["user_id"])).fetchall()
                for recipient in recipients:
                    create_notification(db,recipient["user_id"],"league","New Head-to-Head player",f"{username} joined {comp['name']}.",f"h2h-join:{comp['id']}:{session['user_id']}",url_for("h2h_detail",league_id=comp["id"]))
        session.pop("pending_h2h_invite_code",None)
        flash("You are already a member of this Head-to-Head league." if existing else "You joined the Head-to-Head league!","success")
        return redirect(url_for("h2h_detail",league_id=comp["id"]))
    content="""<section class='panel auth'><h2>Join {{ comp.name }}</h2><p>This is a Head-to-Head competition. Your invite code has been recognised.</p><p class='small'>{{ member_count }}/20 players joined.</p>{% if member_count >= 20 %}<p class='small'>This competition is full.</p>{% else %}<form method='post'><button>Join Head-to-Head League</button></form>{% endif %}<a href='{{ url_for('leagues',tab='head-to-head') }}'>Cancel</a></section>"""
    return page("Join Head-to-Head",content,comp=comp,member_count=member_count)


@app.route("/h2h/<int:league_id>",methods=["GET","POST"])
@login_required
def h2h_detail(league_id):
    # get_fixtures() schedules score/H2H synchronisation in the background.
    # Do not repeat the same database work while rendering this page.
    get_fixtures()
    with get_db() as db:
        comp=db.execute("SELECT * FROM h2h_leagues WHERE id=%s",(league_id,)).fetchone()
        if not comp: abort(404)
        member=db.execute("SELECT 1 FROM h2h_members WHERE h2h_league_id=%s AND user_id=%s",(league_id,session["user_id"])).fetchone()
        if not member: abort(403)
        if request.method=="POST":
            action=request.form.get("action","")
            if action=="delete-h2h":
                if int(comp["owner_id"])!=int(session["user_id"]): abort(403)
                db.execute("DELETE FROM h2h_leagues WHERE id=%s",(league_id,))
                flash("Head-to-Head league deleted. Your Fantasy predictions and account remain untouched.","success")
                return redirect(url_for("leagues",tab="head-to-head"))
            if action=="leave-h2h":
                if int(comp["owner_id"])==int(session["user_id"]):
                    flash("The competition owner must delete the competition instead of leaving it.","warning")
                else:
                    db.execute("DELETE FROM h2h_members WHERE h2h_league_id=%s AND user_id=%s",(league_id,session["user_id"]))
                    flash("You have left the Head-to-Head league.","success")
                    return redirect(url_for("leagues",tab="head-to-head"))
                return redirect(url_for("h2h_detail",league_id=league_id))
            message=request.form.get("message","").strip()
            if message:
                db.execute("INSERT INTO h2h_messages(h2h_league_id,user_id,message) VALUES(%s,%s,%s)",(league_id,session["user_id"],message[:500]))
                sender=db.execute("SELECT username FROM users WHERE id=%s",(session["user_id"],)).fetchone()["username"]
                recipients=db.execute("SELECT user_id FROM h2h_members WHERE h2h_league_id=%s AND user_id<>%s",(league_id,session["user_id"])).fetchall()
                for recipient in recipients:
                    create_notification(db,recipient["user_id"],"league","New Head-to-Head chat message",f"{sender} posted in {comp['name']}.",f"h2h-chat:{league_id}:{int(time.time())}:{recipient['user_id']}",url_for("h2h_detail",league_id=league_id)+"#chat")
            return redirect(url_for("h2h_detail",league_id=league_id)+"#chat")
        members=db.execute("""SELECT u.id,u.username,COALESCE(SUM(r.points_a) FILTER(WHERE r.player_a=u.id),0)+COALESCE(SUM(r.points_b) FILTER(WHERE r.player_b=u.id),0) AS h2h_points,
            COALESCE(SUM(r.correct_a) FILTER(WHERE r.player_a=u.id),0)+COALESCE(SUM(r.correct_b) FILTER(WHERE r.player_b=u.id),0) AS correct
            FROM h2h_members hm JOIN users u ON u.id=hm.user_id LEFT JOIN h2h_results r ON r.h2h_league_id=hm.h2h_league_id AND (r.player_a=u.id OR r.player_b=u.id)
            WHERE hm.h2h_league_id=%s GROUP BY u.id,u.username ORDER BY h2h_points DESC,correct DESC,u.username""",(league_id,)).fetchall()
        h2h_movements=save_rank_movements(db,"h2h",league_id,members,persist=True)
        messages=db.execute("SELECT m.message,m.created_at,m.user_id,u.username FROM h2h_messages m JOIN users u ON u.id=m.user_id WHERE m.h2h_league_id=%s ORDER BY m.id DESC LIMIT 50",(league_id,)).fetchall()
        results=db.execute("""SELECT r.*,a.username AS player_a_name,b.username AS player_b_name FROM h2h_results r
            JOIN users a ON a.id=r.player_a JOIN users b ON b.id=r.player_b WHERE r.h2h_league_id=%s ORDER BY r.matchday DESC,r.id DESC LIMIT 100""",(league_id,)).fetchall()
    pairings=[{"player_a":members[i]["username"],"player_b":members[j]["username"]}
              for i in range(len(members)) for j in range(i+1,len(members))]
    try: award_h2h_cups_if_season_ended()
    except Exception as exc: app.logger.exception("Cup award check failed: %s",exc)
    content="""<section class='panel'><h2>{{ comp.name }}</h2><p class='small'>Head-to-Head · {{ members|length }}/20 players</p><label>Head-to-Head invite code</label><input value='{{ comp.invite_code }}' readonly onclick='this.select()'><p class='small'>Win = 3 points · Draw = 1 point each · Loss = 0 points. Every player faces every other player in each completed gameweek.</p>{% if current_user_id==comp.owner_id %}<form method='post' onsubmit="return confirm('Delete this Head-to-Head competition and its competition history?');"><input type='hidden' name='action' value='delete-h2h'><button class='secondary' type='submit'>Delete Head-to-Head League</button></form>{% else %}<form method='post' onsubmit="return confirm('Leave this Head-to-Head league?');"><input type='hidden' name='action' value='leave-h2h'><button class='secondary' type='submit'>Leave Head-to-Head League</button></form>{% endif %}</section><section class='panel'><h2>League Table</h2><div style='overflow-x:auto'><table><tr><th>Pos</th><th>Player</th><th>H2H points</th><th>Correct predictions</th></tr>{% for m in members %}<tr id='h2h-player-{{ m.id }}' class='{% if m.id==current_user_id %}current-user{% endif %}'><td>{% set move=h2h_movements.get(m.id,'new') %}{% if move=='up' %}<span class='rank-move up'>↑</span>{% elif move=='down' %}<span class='rank-move down'>↓</span>{% elif move=='same' %}<span class='rank-move same'>✓</span>{% else %}<span class='rank-move new'>•</span>{% endif %} {{ loop.index }}</td><td>{{ m.username }}{% if m.id==current_user_id %} <small>(You)</small>{% endif %}</td><td><b>{{ m.h2h_points }}</b></td><td>{{ m.correct }}</td></tr>{% else %}<tr><td colspan='4'>Waiting for players.</td></tr>{% endfor %}</table></div></section><section class='panel'><h2>Round-robin Pairings</h2><p class='small'>Each player faces every other player. {{ pairings|length }} pairings per gameweek for {{ members|length }} players.</p>{% for p in pairings %}<div class='result'><span>{{ p.player_a }}</span><b>vs</b><span>{{ p.player_b }}</span></div>{% else %}<p class='small'>Invite at least one more player to create pairings.</p>{% endfor %}</section><section class='panel'><h2>Head-to-Head Results</h2>{% for r in results %}<div class='result'><span>{{ r.player_a_name }} vs {{ r.player_b_name }}<br><small class='small'>Gameweek {{ r.matchday }}</small></span><b>{{ r.correct_a }} – {{ r.correct_b }} · {{ r.points_a }}–{{ r.points_b }} pts</b></div>{% else %}<p class='small'>Results will appear after a gameweek is completed and predictions have been scored.</p>{% endfor %}</section><section class='panel' id='chat'><h2>League Chat</h2><div class='chat-scroll' id='h2h-chat-messages'>{% for m in messages|reverse %}<article class="chat-message {% if m.user_id == current_user_id %}mine{% else %}theirs{% endif %}"><div class="chat-message-head"><strong>{{ m.username }}</strong><time>{{ m.created_at }}</time></div><div class="chat-message-body">{{ m.message }}</div></article>{% else %}<p class='small'>No messages yet. Start the conversation.</p>{% endfor %}</div><form method='post' class='chat-form' data-chat-key='h2h-{{ comp.id }}'><div class='chat-emoji-tray' aria-label='Emoji picker'>{% for emoji in ['😀','😂','😍','🔥','⚽','👏','👍','❤️','🎉','😎','🙌','🤝'] %}<button type='button' class='chat-emoji-choice'>{{ emoji }}</button>{% endfor %}</div><div class='chat-composer'><button type='button' class='chat-emoji' aria-label='Choose emoji'>😊</button><textarea name='message' maxlength='500' rows='1' placeholder='Message your league...' required></textarea><button class='chat-send' type='submit'>Send</button></div><p class='chat-hint'>Enter to send · Shift + Enter for a new line</p></form></section><script>(function(){var mine=document.getElementById('h2h-player-{{ current_user_id }}');if(mine)setTimeout(function(){mine.scrollIntoView({behavior:'smooth',block:'center'});},180);document.querySelectorAll('.chat-form').forEach(function(form){if(form.dataset.ready)return;form.dataset.ready='1';var field=form.querySelector('textarea[name="message"]'),tray=form.querySelector('.chat-emoji-tray'),emojiToggle=form.querySelector('.chat-emoji'),key='footballhub-chat-draft-'+form.dataset.chatKey;try{field.value=localStorage.getItem(key)||'';}catch(e){}function size(){field.style.height='auto';field.style.height=Math.min(field.scrollHeight,150)+'px';}size();field.addEventListener('input',function(){size();try{localStorage.setItem(key,field.value);}catch(e){}});emojiToggle.addEventListener('click',function(){tray.classList.toggle('open');});tray.querySelectorAll('.chat-emoji-choice').forEach(function(btn){btn.addEventListener('click',function(){var start=field.selectionStart,end=field.selectionEnd;field.value=field.value.slice(0,start)+btn.textContent+field.value.slice(end);field.focus();field.selectionStart=field.selectionEnd=start+btn.textContent.length;field.dispatchEvent(new Event('input'));});});field.addEventListener('keydown',function(e){if(e.key==='Enter'&&!e.shiftKey){e.preventDefault();if(field.value.trim())form.requestSubmit();}});form.addEventListener('submit',function(){try{localStorage.removeItem(key);}catch(e){}});});var box=document.querySelector('.chat-scroll');if(box)box.scrollTop=box.scrollHeight;})();</script>"""
    return page("Head-to-Head",content,comp=comp,members=members,messages=messages,results=results,pairings=pairings,current_user_id=session["user_id"],h2h_movements=h2h_movements)


@app.route("/league/join/<invite_code>",methods=["GET","POST"])
def join_league(invite_code):
    with get_db() as db: league=db.execute("SELECT id,name,visibility FROM leagues WHERE UPPER(invite_code)=UPPER(%s)",(invite_code,)).fetchone()
    if not league:
        flash("This league invite code is invalid.","error"); return redirect(url_for("leagues" if session.get("user_id") else "login"))
    if not session.get("user_id"):
        session["pending_invite_code"]=invite_code
        flash(f"Log in or create an account to join {league['name']}.","warning")
        return redirect(url_for("login"))
    if request.method=="GET":
        content="""<section class="panel auth"><h2>Join {{ league.name }}</h2><p>You have been invited to join this {{ league.visibility }} league.</p><form method="post"><button type="submit">Join League</button></form><a href="{{ url_for('leagues') }}">Maybe later</a></section>"""
        return page("Join League",content,league=league)
    with get_db() as db:
        inserted=db.execute("INSERT INTO league_members(league_id,user_id) VALUES(%s,%s) ON CONFLICT(league_id,user_id) DO NOTHING RETURNING user_id",(league["id"],session["user_id"])).fetchone()
        if inserted:
            username=db.execute("SELECT username FROM users WHERE id=%s",(session["user_id"],)).fetchone()["username"]
            recipients=db.execute("SELECT user_id FROM league_members WHERE league_id=%s AND user_id<>%s",(league["id"],session["user_id"])).fetchall()
            for recipient in recipients:
                create_notification(db,recipient["user_id"],"league","New league member",f"{username} joined {league['name']}.",f"league-join:{league['id']}:{session['user_id']}",url_for("league_detail",league_id=league["id"]))
    session.pop("pending_invite_code",None); flash("You have joined the league!","success")
    return redirect(url_for("league_detail",league_id=league["id"]))


@app.route("/league/<int:league_id>",methods=["GET","POST"])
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
        if request.method=="POST":
            action=request.form.get("action","")
            if action=="delete-league":
                if int(league["owner_id"])!=int(session["user_id"]): abort(403)
                db.execute("DELETE FROM leagues WHERE id=%s",(league_id,))
                flash("League deleted. Your Fantasy predictions and account remain untouched.","success")
                return redirect(url_for("leagues"))
            if action=="leave-league":
                if int(league["owner_id"])==int(session["user_id"]):
                    flash("The league owner must delete the league instead of leaving it.","warning")
                else:
                    db.execute("DELETE FROM league_members WHERE league_id=%s AND user_id=%s",(league_id,session["user_id"]))
                    flash("You have left the league.","success")
                    return redirect(url_for("leagues"))
                return redirect(url_for("league_detail",league_id=league_id))
            message=request.form.get("message","").strip()
            if message:
                db.execute("INSERT INTO league_messages(league_id,user_id,message) VALUES(%s,%s,%s)",(league_id,session["user_id"],message[:500]))
                sender=db.execute("SELECT username FROM users WHERE id=%s",(session["user_id"],)).fetchone()["username"]
                recipients=db.execute("SELECT user_id FROM league_members WHERE league_id=%s AND user_id<>%s",(league_id,session["user_id"])).fetchall()
                for recipient in recipients:
                    create_notification(db,recipient["user_id"],"league","New league chat message",f"{sender} posted in {league['name']}.",f"league-chat:{league_id}:{int(time.time())}:{recipient['user_id']}",url_for("league_detail",league_id=league_id)+"#league-chat")
            return redirect(url_for("league_detail",league_id=league_id)+"#league-chat")
        chat_messages=db.execute("SELECT m.message,m.created_at,m.user_id,u.username FROM league_messages m JOIN users u ON u.id=m.user_id WHERE m.league_id=%s ORDER BY m.id DESC LIMIT 50",(league_id,)).fetchall()
        total=db.execute("SELECT COUNT(*) FROM league_members WHERE league_id=%s",(league_id,)).fetchone()[0]
        league_scores=db.execute("""WITH member_counts AS (
                SELECT lm.user_id,COUNT(p.id) FILTER(WHERE p.points IS NOT NULL) AS completed
                FROM league_members lm LEFT JOIN predictions p ON p.user_id=lm.user_id
                WHERE lm.league_id=%s GROUP BY lm.user_id
            ), baseline AS (
                SELECT COALESCE(MIN(completed) FILTER(WHERE completed>0),0)::int AS shared_games FROM member_counts
            ), ranked_predictions AS (
                SELECT p.user_id,p.points,ROW_NUMBER() OVER(PARTITION BY p.user_id
                    ORDER BY p.kickoff DESC NULLS LAST,p.id DESC) AS rn
                FROM predictions p JOIN league_members lm ON lm.user_id=p.user_id
                WHERE lm.league_id=%s AND p.points IS NOT NULL
            )
            SELECT u.id,u.username,b.shared_games,
                COALESCE(SUM(r.points),0) AS points,
                COUNT(r.points) AS predictions
            FROM member_counts mc JOIN users u ON u.id=mc.user_id CROSS JOIN baseline b
            LEFT JOIN ranked_predictions r ON r.user_id=mc.user_id AND r.rn<=b.shared_games
            GROUP BY u.id,u.username,b.shared_games
            ORDER BY points DESC,predictions DESC,u.username""",(league_id,league_id)).fetchall()
        classic_movements=save_rank_movements(db,"classic",league_id,league_scores,persist=True)
        shared_games=int(league_scores[0]["shared_games"]) if league_scores else 0
        leaderboard=league_scores
        members=league_scores[:99]
        my_predictions=db.execute("SELECT * FROM predictions WHERE user_id=%s ORDER BY kickoff DESC",(session["user_id"],)).fetchall()
    invite_link=url_for("join_league",invite_code=league["invite_code"],_external=True)
    content="""<section class="panel"><h2>🏆 {{ league.name }}</h2><p class="small">{{ league.visibility|title }} league · {{ total }} members · Created by {{ league.owner_name }}</p><label>Invite code</label><input value="{{ league.invite_code }}" readonly onclick="this.select()"><p class="small">Share this code with friends. They can enter it in the Find a League box.</p>{% if current_user_id==league.owner_id %}<form method="post" onsubmit="return confirm('Delete this league for all members? Your Fantasy predictions will remain.');"><input type="hidden" name="action" value="delete-league"><button class="secondary" type="submit">Delete League</button></form>{% else %}<form method="post" onsubmit="return confirm('Leave this league?');"><input type="hidden" name="action" value="leave-league"><button class="secondary" type="submit">Leave League</button></form>{% endif %}</section><section class="panel"><h2>FF Hub — League Members</h2><p class="small">Fair comparison: every member is scored on the same {{ shared_games }} most recent completed matches. Members with no completed predictions remain on 0 points.</p><p class="small">Showing {{ members|length if show_all else [members|length,5]|min }} of up to 99 members</p>{% for p in (members if show_all else members[:5]) %}<div class="result"><span><b>#{{ loop.index }} {{ p.username }}</b><br><small class="small">{{ p.predictions }} matches counted</small></span><b class="score">{{ p.points }} pts</b></div>{% else %}<p class="small">No members yet.</p>{% endfor %}{% if members|length>5 %}{% if show_all %}<a class="btn secondary" href="{{ url_for('league_detail',league_id=league.id) }}">Show top 5</a>{% else %}<a class="btn" href="{{ url_for('league_detail',league_id=league.id,members='all') }}">See All Members</a>{% endif %}{% endif %}</section><section class="panel"><p><a class="btn" href="{{ url_for('league_detail',league_id=league.id,tab='leaderboard') }}">Leaderboard</a> <a class="btn secondary" href="{{ url_for('league_detail',league_id=league.id,tab='my-predictions') }}">My Predictions</a></p>{% if tab=='leaderboard' %}<h2>League Leaderboard</h2><div style="overflow-x:auto"><table><tr><th>#</th><th>Player</th><th>Shared matches</th><th>Points</th></tr>{% for p in leaderboard %}<tr id="league-player-{{ p.id }}" class="{% if p.id==current_user_id %}current-user{% endif %}"><td>{% set move=classic_movements.get(p.id,'new') %}{% if move=='up' %}<span class='rank-move up'>↑</span>{% elif move=='down' %}<span class='rank-move down'>↓</span>{% elif move=='same' %}<span class='rank-move same'>✓</span>{% else %}<span class='rank-move new'>•</span>{% endif %} {{ loop.index }}</td><td>{{ p.username }}{% if p.id==current_user_id %} <small>(You)</small>{% endif %}</td><td>{{ p.predictions }}</td><td><strong>{{ p.points }}</strong></td></tr>{% else %}<tr><td colspan="4">No members found.</td></tr>{% endfor %}</table></div><p>{% if page_number>1 %}<a class="btn secondary" href="{{ url_for('league_detail',league_id=league.id,page=page_number-1) }}">Previous</a>{% endif %} <span class="small">Page {{ page_number }}</span> {% if offset+100<total %}<a class="btn" href="{{ url_for('league_detail',league_id=league.id,page=page_number+1) }}">Next</a>{% endif %}</p>{% else %}<h2>My Predictions</h2>{% for p in my_predictions %}<div class="result"><span>{{ p.home_team }} v {{ p.away_team }}</span><span class="tag">{{ p.pick }} · {{ p.points if p.points is not none else 'Pending' }}</span></div>{% else %}<p class="small">You have not made any predictions yet.</p>{% endfor %}{% endif %}</section><section class="panel" id="league-chat"><h2>League Chat</h2><div class="chat-scroll" id="league-chat-messages">{% for m in chat_messages|reverse %}<article class="chat-message {% if m.user_id == current_user_id %}mine{% else %}theirs{% endif %}"><div class="chat-message-head"><strong>{{ m.username }}</strong><time>{{ m.created_at }}</time></div><div class="chat-message-body">{{ m.message }}</div></article>{% else %}<p class="small">No messages yet. Start the conversation.</p>{% endfor %}</div><form method="post" class="chat-form" data-chat-key="league-{{ league.id }}"><div class="chat-emoji-tray" aria-label="Emoji picker">{% for emoji in ['😀','😂','😍','🔥','⚽','👏','👍','❤️','🎉','😎','🙌','🤝'] %}<button type="button" class="chat-emoji-choice">{{ emoji }}</button>{% endfor %}</div><div class="chat-composer"><button type="button" class="chat-emoji" aria-label="Choose emoji">😊</button><textarea name="message" maxlength="500" rows="1" placeholder="Message your league..." required></textarea><button class="chat-send" type="submit">Send</button></div><p class="chat-hint">Enter to send · Shift + Enter for a new line</p></form></section><script>(function(){var mine=document.getElementById('league-player-{{ current_user_id }}');if(mine)setTimeout(function(){mine.scrollIntoView({behavior:'smooth',block:'center'});},180);document.querySelectorAll('.chat-form').forEach(function(form){if(form.dataset.ready)return;form.dataset.ready='1';var field=form.querySelector('textarea[name="message"]'),tray=form.querySelector('.chat-emoji-tray'),emojiToggle=form.querySelector('.chat-emoji'),key='footballhub-chat-draft-'+form.dataset.chatKey;try{field.value=localStorage.getItem(key)||'';}catch(e){}function size(){field.style.height='auto';field.style.height=Math.min(field.scrollHeight,150)+'px';}size();field.addEventListener('input',function(){size();try{localStorage.setItem(key,field.value);}catch(e){}});emojiToggle.addEventListener('click',function(){tray.classList.toggle('open');});tray.querySelectorAll('.chat-emoji-choice').forEach(function(btn){btn.addEventListener('click',function(){var start=field.selectionStart,end=field.selectionEnd;field.value=field.value.slice(0,start)+btn.textContent+field.value.slice(end);field.focus();field.selectionStart=field.selectionEnd=start+btn.textContent.length;field.dispatchEvent(new Event('input'));});});field.addEventListener('keydown',function(e){if(e.key==='Enter'&&!e.shiftKey){e.preventDefault();if(field.value.trim())form.requestSubmit();}});form.addEventListener('submit',function(){try{localStorage.removeItem(key);}catch(e){}});});var box=document.querySelector('.chat-scroll');if(box)box.scrollTop=box.scrollHeight;})();</script>"""
    return page("League",content,league=league,total=total,leaderboard=leaderboard,my_predictions=my_predictions,members=members,chat_messages=chat_messages,show_all=show_all,invite_link=invite_link,tab=tab,page_number=page_number,offset=offset,current_user_id=session["user_id"],shared_games=shared_games,classic_movements=classic_movements)


@app.route("/notifications", methods=["GET","POST"])
@login_required
def notifications_page():
    user_id=session["user_id"]
    with get_db() as db:
        if request.method=="POST":
            action=request.form.get("action")
            if action=="read-all":
                db.execute("UPDATE notifications SET is_read=TRUE WHERE user_id=%s",(user_id,))
            elif action=="read":
                db.execute("UPDATE notifications SET is_read=TRUE WHERE id=%s AND user_id=%s",(request.form.get("notification_id"),user_id))
        rows=db.execute("SELECT * FROM notifications WHERE user_id=%s ORDER BY created_at DESC LIMIT 100",(user_id,)).fetchall()
        unread=db.execute("SELECT COUNT(*) FROM notifications WHERE user_id=%s AND is_read=FALSE",(user_id,)).fetchone()[0]
    content="""<section class='panel'><div class='result'><span><h2 style='margin:0'>🔔 Notifications</h2><small class='small'>{{ unread }} unread</small></span><form method='post'><input type='hidden' name='action' value='read-all'><button class='secondary' type='submit'>Mark all read</button></form></div>
    {% for n in rows %}<article class='panel' style='margin:10px 0;background:{% if n.is_read %}#0b2030{% else %}#153b37{% endif %}'><div class='result' style='border:0;padding:0'><span class='tag'>{{ n.category|title }}</span><small class='small'>{{ n.created_at }}</small></div><h3>{{ n.title }}</h3><p>{{ n.body }}</p><div class='result' style='border:0;padding-bottom:0'>{% if n.target_url %}<a class='btn' href='{{ n.target_url }}'>Open</a>{% endif %}{% if not n.is_read %}<form method='post'><input type='hidden' name='action' value='read'><input type='hidden' name='notification_id' value='{{ n.id }}'><button class='secondary' type='submit'>Mark read</button></form>{% endif %}</div></article>{% else %}<p class='small'>You are all caught up. New reminders and match updates will appear here.</p>{% endfor %}</section>"""
    return page("Notifications",content,rows=rows,unread=unread)


@app.route("/news")
def news_page():
    with get_db() as db: news=db.execute("SELECT * FROM news ORDER BY id DESC").fetchall()
    return page("News","<section class='panel'><h2>📰 Football Hub news</h2>{% for n in news %}<article><h3>{{ n.title }}</h3><p class='news'>{{ n.body }}</p><small class='small'>{{ n.created_at }}</small></article>{% else %}<p class='small'>No news published yet.</p>{% endfor %}</section>",news=news)


@app.route("/settings")
@login_required
def settings():
    content="""<section class="panel"><h2>⚙️ Settings</h2><p>Manage your Football Hub account.</p><div class="result"><b>🔔 Notifications</b><a class="btn" href="{{ url_for('notifications_page') }}">Open</a></div><div class="result"><b>Profile</b><a class="btn" href="{{ url_for('profile') }}">Open</a></div><div class="result"><b>Clubs</b><a class="btn" href="{{ url_for('clubs') }}">Manage</a></div><div class="result"><b>Logout</b><form method="post" action="{{ url_for('logout') }}"><button class="secondary">Logout</button></form></div></section>"""
    return page("Settings",content)


@app.route("/profile")
@login_required
def profile():
    with get_db() as db:
        user=db.execute("SELECT username,email,role FROM users WHERE id=%s",(session["user_id"],)).fetchone()
        followed=db.execute("SELECT team_name,crest FROM follows WHERE user_id=%s ORDER BY team_name",(session["user_id"],)).fetchall()
        score=db.execute("SELECT COALESCE(SUM(points),0) FROM predictions WHERE user_id=%s",(session["user_id"],)).fetchone()[0]
        count=db.execute("SELECT COUNT(*) FROM predictions WHERE user_id=%s",(session["user_id"],)).fetchone()[0]
    content="""<section class="panel"><h2>My Football Hub profile</h2><h3>{{ user.username }}</h3><p>{{ user.email }}</p><span class="tag">{{ user.role }}</span><div class="grid"><div><h3>{{ score }}</h3><p class="small">Fantasy points</p></div><div><h3>{{ count }}</h3><p class="small">Predictions made</p></div></div><h3>Followed clubs</h3>{% for t in followed %}<span class="tag club-line">{% if t.crest %}<img class="club-badge club-badge-sm" src="{{ t.crest|e }}" alt="" loading="lazy" decoding="async">{% endif %}{{ t.team_name }}</span> {% else %}<p class="small">No clubs followed yet.</p>{% endfor %}</section>"""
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
                h2h_invite = session.get("pending_h2h_invite_code")
                session.clear()
                session.permanent = True
                session["user_id"] = user["id"]
                session["username"] = user["username"]
                session["role"] = user["role"]
                if h2h_invite:
                    return redirect(url_for("join_h2h", invite_code=h2h_invite))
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
            h2h_invite=session.get("pending_h2h_invite_code")
            session.clear(); session.permanent=True
            session["user_id"]=user["id"]; session["username"]=user["username"]; session["role"]=user["role"]
            flash(("Welcome" if first_login else "Welcome back")+f", {user['username']}!","success")
            if h2h_invite: return redirect(url_for("join_h2h",invite_code=h2h_invite))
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
