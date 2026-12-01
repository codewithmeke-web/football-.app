import os
import secrets
import psycopg2
from psycopg2.extras import DictCursor
from contextlib import contextmanager
from functools import wraps
from datetime import datetime, timedelta, timezone, date
from threading import Lock

import requests
from flask import (
    Flask, request, redirect, url_for, session, flash,
    render_template_string, abort
)
from werkzeug.security import generate_password_hash, check_password_hash

# Football Hub - Flask application
# Render start command remains: gunicorn app:app

app = Flask(__name__)
@app.before_request
def start_timer():
    request.start_time = datetime.now().timestamp()


@app.after_request
def log_request_time(response):
    elapsed = datetime.now().timestamp() - getattr(
        request, "start_time", datetime.now().timestamp()
    )
    print(f"PERFORNCE: {request.method} {request.endpoint or 'unknown'} took {elapsed:.3f}s")
    return response
app.secret_key = os.environ.get("SECRET_KEY", "change-this-secret-key")
app.config["PERMANENT_SESSION_LIFETIME"] = timedelta(days=30)
DATABASE_URL = (
    os.environ.get("DATABASE_URL_POOLED", "").strip()
    or os.environ.get("DATABASE_URL", "").strip()
) 
FOOTBALL_API_KEY = os.environ.get("FOOTBALL_API_KEY", "").strip()
API_BASE = "https://api.football-data.org/v4"
COMPETITION = "PL"

_api_cache = {}
_api_lock = Lock()
_scores_sync_time = 0
API_CACHE_SECONDS = 900

class ReturningDictCursor(DictCursor):
    def execute(self, query, vars=None):
        super().execute(query, vars)
        return self
  
@contextmanager
def get_db():
    if not DATABASE_URL:
        raise RuntimeError("DATABASE_URL is missing from Render.")
    conn = psycopg2.connect(
        DATABASE_URL,
        cursor_factory=ReturningDictCursor
    )
    try:
        with conn:
            with conn.cursor() as db:
                yield db
    finally:
        conn.close()


def init_db():
    with get_db() as db:
        db.execute("""
            CREATE TABLE IF NOT EXISTS users (
                id BIGSERIAL PRIMARY KEY,
                username TEXT UNIQUE NOT NULL,
                email TEXT UNIQUE NOT NULL,
                password_hash TEXT NOT NULL,
                role TEXT NOT NULL DEFAULT 'viewer'
            )
        """)

        db.execute("""
            CREATE TABLE IF NOT EXISTS matches (
                id BIGSERIAL PRIMARY KEY,
                home_team TEXT NOT NULL,
                away_team TEXT NOT NULL,
                home_score INTEGER NOT NULL,
                away_score INTEGER NOT NULL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)

        db.execute("""
            CREATE TABLE IF NOT EXISTS follows (
                user_id BIGINT NOT NULL REFERENCES users(id),
                team_id BIGINT NOT NULL,
                team_name TEXT NOT NULL,
                crest TEXT,
                PRIMARY KEY (user_id, team_id)
            )
        """)

        db.execute("""
            CREATE TABLE IF NOT EXISTS predictions (
                id BIGSERIAL PRIMARY KEY,
                user_id BIGINT NOT NULL REFERENCES users(id),
                match_id BIGINT NOT NULL,
                home_team TEXT NOT NULL,
                away_team TEXT NOT NULL,
                kickoff TEXT,
                pick TEXT NOT NULL CHECK(pick IN ('HOME', 'DRAW', 'AWAY')),
                points INTEGER,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(user_id, match_id)
            )
        """)

        db.execute("""
            CREATE TABLE IF NOT EXISTS news (
                id BIGSERIAL PRIMARY KEY,
                title TEXT NOT NULL,
                body TEXT NOT NULL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)

        db.execute("""
            CREATE TABLE IF NOT EXISTS leagues (
                id BIGSERIAL PRIMARY KEY,
                name TEXT NOT NULL,
                owner_id BIGINT NOT NULL REFERENCES users(id),
                visibility TEXT NOT NULL CHECK (visibility IN ('public', 'private')),
                invite_code TEXT UNIQUE NOT NULL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)

        db.execute("""
            CREATE TABLE IF NOT EXISTS league_members (
                league_id BIGINT NOT NULL REFERENCES leagues(id) ON DELETE CASCADE,
                user_id BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
                joined_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (league_id, user_id)
            )
        """)
        
        admin_username = os.environ.get("ADMIN_USERNAME")
        admin_password = os.environ.get("ADMIN_PASSWORD")

        if admin_username and admin_password:
            existing = db.execute(
                "SELECT id FROM users WHERE username = %s",
                (admin_username,)
            ).fetchone()

            if existing:
                db.execute(
                    """UPDATE users
                       SET password_hash = %s, role = 'admin'
                       WHERE username = %s""",
                    (generate_password_hash(admin_password), admin_username)
                )
            else:
                db.execute(
                    """INSERT INTO users
                       (username, email, password_hash, role)
                       VALUES (%s, %s, %s, 'admin')""",
                    (
                        admin_username,
                        f"{admin_username}@football.local",
                        generate_password_hash(admin_password)
                    )
                )


init_db()


def login_required(view):
    @wraps(view)
    def wrapped(*args, **kwargs):
        if "user_id" not in session:
            flash("Please log in first.", "warning")
            return redirect(url_for("login"))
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


def football_api(path, params=None):
    """Cached football-data.org v4 request. Returns (data, error)."""
    if not FOOTBALL_API_KEY:
        return None, "Football API key is not configured in Render."
    params = params or {}
    cache_key = (path, tuple(sorted(params.items())))
    now = datetime.now(timezone.utc).timestamp()
    with _api_lock:
        cached = _api_cache.get(cache_key)
        if cached and now - cached["time"] < API_CACHE_SECONDS:
            return cached["data"], None
    try:
        response = requests.get(
            f"{API_BASE}{path}",
            headers={"X-Auth-Token": FOOTBALL_API_KEY},
            params=params,
            timeout=12
        )
        if response.status_code == 403:
            return None, "Your football-data.org plan may not include this data."
        if response.status_code == 429:
            return None, "The football data request limit was reached. Please try again later."
        response.raise_for_status()
        data = response.json()
        with _api_lock:
            _api_cache[cache_key] = {"time": now, "data": data}
        return data, None
    except requests.RequestException as exc:
        print(f"Football API request failed:{exc}")
        print(f"Provider response: {exc.response.text if exc.response is not None else 'No reponse body'}")                                
        return None, "Football data is temporarily unavailable. Please try again shortly."
    except ValueError:
        return None, "The football data provider returned an unreadable response."


def get_fixtures():
    today = datetime.now(timezone.utc).date()
    season = today.year if today.month >= 7 else today.year - 1
    params = {"season": season}     
         
    data, error = football_api(f"/competitions/{COMPETITION}/matches", params)
    matches = (data or {}).get("matches", [])
    global _scores_sync_time
    now = datetime.now(timezone.utc).timestamp()
    if matches and now - _scores_sync_time >= 60:
        sync_prediction_scores(matches)
        _scores_sync_time = now
    return matches, error

def sync_prediction_scores(matches):
    """Award 3 points for every correct prediction and 0 for incorrect."""

    with get_db() as db:

        # Update old correct Draw predictions from 1 point to 3.
        db.execute("""
            UPDATE predictions
            SET points = 3
            WHERE points = 1 AND pick = 'DRAW'
        """)

        # Recalculate predictions for finished matches.
        for match in matches:
            if match.get("status") != "FINISHED":
                continue

            score = (match.get("score") or {}).get("fullTime") or {}
            home_score = score.get("home")
            away_score = score.get("away")

            if home_score is None or away_score is None:
                continue

            actual = (
                "DRAW" if home_score == away_score
                else "HOME" if home_score > away_score
                else "AWAY"
            )

            db.execute("""
                UPDATE predictions
                SET points = CASE
                    WHEN pick = %s THEN 3
                    ELSE 0
                END
                WHERE match_id = %s
            """, (actual, match["id"]))
            
def page(title, content, **context):
    body = render_template_string(content, **context)
    return render_template_string(PAGE, title=title, content=body)


PAGE = """
<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{{ title }} | Football Hub</title>
<style>
:root{--bg:#071522;--panel:#10283a;--line:#203e53;--green:#20b978;--muted:#a9bdcb}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:#f4f7fb;font-family:Arial,sans-serif}
nav{display:flex;justify-content:space-between;align-items:center;gap:12px;flex-wrap:wrap;
padding:15px 5%;background:#0c2031;border-bottom:1px solid var(--line)}
.brand{font-size:21px;font-weight:800;color:#fff;text-decoration:none}
.brand span{color:#37d98a}
nav a{color:#dce8f1;text-decoration:none;margin:5px 8px;font-size:14px}
.wrap{width:min(1150px,94%);margin:26px auto}
.hero{min-height:240px;border-radius:18px;padding:28px;display:flex;align-items:end;
background:linear-gradient(90deg,rgba(3,14,25,.94),rgba(3,14,25,.2)),
url('https://images.unsplash.com/photo-1522778119026-d647f0596c20?auto=format&fit=crop&w=1600&q=85') center/cover}
.hero h1{font-size:clamp(30px,5vw,48px);margin:0 0 8px}
.hero p{color:#d2e0e9;margin:0}
.grid{display:grid;grid-template-columns:1fr 1fr;gap:18px;margin-top:18px}
.panel{background:var(--panel);border:1px solid var(--line);border-radius:15px;padding:20px;margin-top:18px}
h2{font-size:20px;margin:0 0 14px}
h3{margin:5px 0 10px}
input,select,textarea{width:100%;padding:12px;margin:6px 0 12px;border:1px solid #35536a;
border-radius:9px;background:#071a29;color:white}
textarea{min-height:120px;resize:vertical}
label{font-size:13px;color:#b8cad7}
button,.btn{display:inline-block;border:0;border-radius:9px;padding:11px 15px;
background:var(--green);color:#041b13;font-weight:800;text-decoration:none;cursor:pointer}
.secondary{background:#29465b;color:#fff}
table{width:100%;border-collapse:collapse;font-size:14px}
th,td{text-align:left;padding:10px 7px;border-bottom:1px solid #294457}
th{color:#9fb5c5;font-size:12px;text-transform:uppercase}
td strong,.score{color:#43df98}
.result,.fixture{display:flex;justify-content:space-between;align-items:center;gap:10px;
padding:12px 0;border-bottom:1px solid #294457}
.flash{padding:12px;border-radius:9px;margin:12px 0;background:#23445a}
.flash.success{background:#164c39}.flash.warning{background:#604a1e}.flash.error{background:#612d35}
.small{font-size:12px;color:var(--muted)}
.auth{max-width:460px;margin:40px auto}
.team{display:flex;align-items:center;gap:10px}
.crest{width:28px;height:28px;object-fit:contain}
.tag{display:inline-block;padding:5px 8px;border-radius:20px;background:#193d50;color:#bcebd4;font-size:11px}
.news{white-space:pre-wrap;line-height:1.55;color:#d5e2eb}
.bottom-nav{
position:fixed;
bottom:0;
left:0;
width:100%;
z-index:9999;
display:grid;
grid-template-columns:repeat(5,1fr);
background:#0c2031;
border-top:1px solid var(--line);
padding:10px 4% calc(10px + env(safe-area-inset-bottom));
}
.bottom-nav a{
display:flex;
flex-direction:column;
align-items:center;
justify-content:center;
gap:5px;
color:#dce8f1;
text-decoration:none;
font-size:11px;
font-weight:700;
margin:0;
}
.bottom-nav a.active{color:var(--green)}
.bottom-nav .nav-icon{font-size:20px}
body{padding-bottom:90px}
@media(max-width:760px){.grid{grid-template-columns:1fr}.hero{min-height:205px;padding:20px}
nav{padding:13px 4%}.wrap{width:94%}nav a{margin:4px}}
</style>
</head>
<body>
 <nav class="bottom-nav">
 <a href="{{ url_for('home') }}" class="{% if request.endpoint == 'home' %}active{% endif %}">
  <span class="nav-icon">⌂</span><span>Home</span>
 </a>
 <a href="{{ url_for('fixtures') }}" class="{% if request.endpoint == 'fixtures' %}active{% endif %}">
  <span class="nav-icon">⚽</span><span>Matches</span>
 </a>
 <a href="{{ url_for('predictions') }}" class="{% if request.endpoint == 'predictions' %}active{% endif %}">
  <span class="nav-icon">🏆</span><span>Fantasy</span>
 </a>
 <a href="{{ url_for('leagues') }}" class="{% if request.endpoint in ('leagues', 'league_detail', 'join_league') %}active{% endif %}">
  <span class="nav-icon">👥</span><span>League</span>
 </a>
 <a href="{{ url_for('settings') }}" class="{% if request.endpoint in ('settings', 'profile') %}active{% endif %}">
  <span class="nav-icon">⚙️</span><span>Settings</span>
 </a>
</nav>
<div class="wrap">
 {% with messages = get_flashed_messages(with_categories=true) %}
  {% for category, message in messages %}<div class="flash {{ category }}">{{ message }}</div>{% endfor %}
 {% endwith %}
 {{ content|safe }}
</div>
</body></html>
"""


@app.route("/")
def home():
    standings, standing_error = football_api(f"/competitions/{COMPETITION}/standings")
    table = []
    if standings:
        for group in standings.get("standings", []):
            if group.get("type") == "TOTAL":
                table = group.get("table", [])
                break
    matches, match_error = get_fixtures()
    recent = sorted(
        [m for m in matches if m.get("status") == "FINISHED"],
        key=lambda m: m.get("utcDate", ""), reverse=True
    )[:6]
    upcoming = sorted(
        [m for m in matches if m.get("status") not in ("FINISHED", "CANCELLED", "POSTPONED")],
        key=lambda m: m.get("utcDate", "")
    )[:6]
    with get_db() as db:
        manual = db.execute("SELECT * FROM matches ORDER BY id DESC LIMIT 6").fetchall()
        news = db.execute("SELECT * FROM news ORDER BY id DESC LIMIT 3").fetchall()
    content = """
    <section class="hero"><div><h1>THE BEAUTIFUL GAME.</h1>
    <p>Premier League fixtures, results, standings, fantasy predictions and club updates.</p></div></section>
    {% if match_error %}<div class="flash warning">{{ match_error }}</div>{% endif %}
    {% if standing_error %}<p class="small">{{ standing_error }}</p>{% endif %}
    <div class="grid">
      <section class="panel"><h2>🏆 Premier League table</h2>
       <div style="overflow-x:auto"><table>
        <tr><th>#</th><th>Club</th><th>P</th><th>W</th><th>D</th><th>L</th><th>GD</th><th>Pts</th></tr>
        {% for t in table %}
        <tr><td>{{ t.position }}</td><td>{{ t.team.name }}</td><td>{{ t.playedGames }}</td>
        <td>{{ t.won }}</td><td>{{ t.draw }}</td><td>{{ t.lost }}</td><td>{{ t.goalDifference }}</td>
        <td><strong>{{ t.points }}</strong></td></tr>
        {% else %}<tr><td colspan="8" class="small">Standings will appear when the API provides them.</td></tr>{% endfor %}
       </table></div>
      </section>
      <section class="panel"><h2>📅 Upcoming matches</h2>
       {% for m in upcoming %}
        <div class="result"><span>{{ m.homeTeam.shortName or m.homeTeam.name }}</span>
        <span class="tag">{{ m.utcDate[:10] }} · {{ m.status }}</span>
        <span>{{ m.awayTeam.shortName or m.awayTeam.name }}</span></div>
       {% else %}<p class="small">No upcoming matches returned for this date range.</p>{% endfor %}
       <p><a class="btn" href="{{ url_for('fixtures') }}">All fixtures</a></p>
      </section>
    </div>
    <section class="panel"><h2>🔥 Latest results</h2>
     {% for m in recent %}<div class="result"><span>{{ m.homeTeam.name }}</span>
      <b class="score">{{ (m.score.fullTime or {}).get('home', '-') }} - {{ (m.score.fullTime or {}).get('away', '-') }}</b>
      <span>{{ m.awayTeam.name }}</span></div>
     {% else %}<p class="small">No completed Premier League matches in the current feed.</p>{% endfor %}
    </section>
    <section class="panel"><h2>📰 Latest Football Hub news</h2>
     {% for n in news %}<h3>{{ n.title }}</h3><p class="news">{{ n.body }}</p>{% else %}
     <p class="small">News updates will appear here when the admin publishes them.</p>{% endfor %}
     <a href="{{ url_for('news_page') }}">Read all news →</a>
    </section>
    {% if manual %}<section class="panel"><h2>Admin-entered results</h2>
     {% for m in manual %}<div class="result"><span>{{ m.home_team }}</span>
     <b class="score">{{ m.home_score }} - {{ m.away_score }}</b><span>{{ m.away_team }}</span></div>{% endfor %}
    </section>{% endif %}
    """
    return page("Home", content, table=table, upcoming=upcoming,
                recent=recent, match_error=match_error,
                standing_error=standing_error, news=news, manual=manual)

@app.route("/fixtures")
def fixtures():
    matches, error = get_fixtures()
    matches = sorted(matches, key=lambda m: m.get("utcDate", ""))

    standings, standing_error = football_api(
        f"/competitions/{COMPETITION}/standings"
    )
    table = []
    if standings:
        for group in standings.get("standings", []):
            if group.get("type") == "TOTAL":
                table = group.get("table", [])
                break
    
    gameweeks = sorted({
        m.get("matchday")
        for m in matches
        if m.get("matchday") is not None
    })

    selected_matchday = request.args.get("gameweek", type=int)

    if selected_matchday not in gameweeks:
        upcoming_weeks = [
            m.get("matchday")
            for m in matches
            if m.get("matchday") is not None
            and m.get("status") in (
                "SCHEDULED", "TIMED", "IN_PLAY", "PAUSED",
                "EXTRA_TIME", "PENALTY_SHOOTOUT"
            )
        ]
        selected_matchday = (
            min(upcoming_weeks) if upcoming_weeks
            else (gameweeks[-1] if gameweeks else None)
        )
    week_matches = [
        m for m in matches
        if int(m.get("matchday") or 0) == int(selected_matchday or 0)
    ][:10]

    if selected_matchday in gameweeks:
        week_index = gameweeks.index(selected_matchday)
        previous_week = gameweeks[week_index - 1] if week_index > 0 else None
        next_week = (
            gameweeks[week_index + 1]
            if week_index < len(gameweeks) - 1 else None
        )
    else:
        previous_week = None
        next_week = None

    content = """
    <style>
      .matches-phone {
        max-width: 480px;
        width: 100%;
        margin: 0 auto;
        overflow: hidden;
      }
      .match-tabs {
        display: flex;
        gap: 24px;
        justify-content: center;
        border-bottom: 1px solid #8884;
        margin-bottom: 16px;
      } 
      
      .match-tab {
  padding: 12px 18px;
  color: inherit;
  background: transparent;
  border: none;
  font-weight: bold;
  cursor: pointer;
}

.match-tab.active {
  border-bottom: 3px solid #16a34a;
}

      .match-slider {
  display: flex;
  width: 100%;
  overflow-x: auto;
  overflow-y: hidden;
  scroll-snap-type: x mandatory;
  -webkit-overflow-scrolling: touch;
  scrollbar-width: none;
  gap: 0;
}

.match-slider::-webkit-scrollbar {
  display: none;
}

.match-panel {
  flex: 0 0 100%;
  width: 100%;
  min-width: 100%;
  box-sizing: border-box;
  scroll-snap-align: start;
}
      .gameweek-heading {
        display: flex;
        align-items: center;
        justify-content: space-between;
        margin: 18px 0;
      }
      .gameweek-heading a {
        font-size: 30px;
        text-decoration: none;
        color: inherit;
        padding: 4px 14px;
      }
      .gameweek-heading strong {
        font-size: 20px;
      }
      .match-row {
        display: flex;
        align-items: center;
        justify-content: space-between;
        gap: 8px;
        padding: 16px 10px;
        margin-bottom: 10px;
        border: 1px solid #8884;
        border-radius: 12px;
        color: inherit;
        text-decoration: none;
      }
      .match-team {
        flex: 1;
        font-weight: bold;
        font-size: 13px;
      }
      .match-score {
        min-width: 65px;
        text-align: center;
        font-weight: bold;
        font-size: 16px;
      }
      .match-team:last-child {
        text-align: right;
      }
    </style>

    <div class="matches-phone">
      {% if error %}
        <div class="flash warning">{{ error }}</div>
      {% endif %}

      <div class="match-tabs">
  <button type="button" class="match-tab active" data-index="0">Matches</button>
  <button type="button" class="match-tab" data-index="1">Table</button>
</div>

      <div class="match-slider">
        <section class="match-panel" id="matches-panel">
          <div class="gameweek-heading">
            {% if previous_week %}
              <a href="{{ url_for('fixtures', gameweek=previous_week) }}">&#10094;</a>
            {% else %}
              <span></span>
            {% endif %}

            <strong>GAMEWEEK {{ selected_matchday or "-" }}</strong>

            {% if next_week %}
              <a href="{{ url_for('fixtures', gameweek=next_week) }}">&#10095;</a>
            {% else %}
              <span></span>
            {% endif %}
          </div>

          {% for m in week_matches %}
            <a class="match-row"
               href="{{ url_for('match_detail', match_id=m.id, gameweek=selected_matchday) }}">
              <span class="match-team">{{ m.homeTeam.name }}</span>

              <span class="match-score">
                {% set score = m.score.fullTime or {} %}
                {% if m.status in ('IN_PLAY', 'PAUSED', 'EXTRA_TIME', 'PENALTY_SHOOTOUT', 'FINISHED') and score.home is not none and score.away is not none %}
                  {{ score.home }} - {{ score.away }}
                {% else %}
                  VS
                {% endif %}
              </span>

              <span class="match-team">{{ m.awayTeam.name }}</span>
            </a>
          {% else %}
            <p class="small">No matches available for this gameweek.</p>
          {% endfor %}
        </section>
        
        <section class="match-panel" id="table-panel">
  <div style="overflow-x:auto; border-radius:12px;">
    <table style="width:100%; min-width:430px; border-collapse:collapse; font-size:12px; text-align:center;">
      <thead>
        <tr style="background:#39205d; color:white;">
          <th>#</th>
          <th style="text-align:left;">Team</th>
          <th>P</th>
          <th>W</th>
          <th>D</th>
          <th>L</th>
          <th>GD</th>
          <th>Pts</th>
        </tr>
      </thead>
      <tbody>
        {% for team in table %}
        <tr style="border-bottom:1px solid #8884;">
          <td>{{ team.position }}</td>
          <td style="text-align:left; white-space:nowrap;">
            {% if team.team.crest %}
              <img src="{{ team.team.crest }}" style="width:20px; height:20px; object-fit:contain; vertical-align:middle; margin-right:6px;">
            {% endif %}
            {{ team.team.shortName or team.team.name }}
          </td>
          <td>{{ team.playedGames }}</td>
          <td>{{ team.won }}</td>
          <td>{{ team.draw }}</td>
          <td>{{ team.lost }}</td>
          <td>{{ team.goalDifference }}</td>
          <td><strong>{{ team.points }}</strong></td>
        </tr>
        {% else %}
        <tr>
          <td colspan="8">Standings are not available yet.</td>
        </tr>
        {% endfor %}
      </tbody>
    </table>
  </div>
</section>
      
      </div>
    </div>
    """
    
    return page(
        "Fixtures",
        content,
        matches=week_matches,
        week_matches=week_matches,
        error=error,
        selected_matchday=selected_matchday,
        previous_week=previous_week,
        next_week=next_week,
        table=table
    )
@app.route("/match/<int:match_id>")
def match_detail(match_id):
    gameweek = request.args.get("gameweek", type=int)
    match, error = football_api(f"/matches/{match_id}")

    if error or not match:
        content = """
        <section class="panel">
          <h2>Match Details</h2>
          <p class="small">{{ error or "Match not found." }}</p>
          <a href="{{ url_for('fixtures', gameweek=gameweek) }}">← Back to Matches</a>
        </section>
        """
        return page("Match Details", content, error=error)

    home_id = match["homeTeam"]["id"]
    away_id = match["awayTeam"]["id"]

    home_data, home_error = football_api(
        f"/teams/{home_id}/matches",
        {"status": "FINISHED", "limit": 5, "competitions": COMPETITION}
    )

    away_data, away_error = football_api(
        f"/teams/{away_id}/matches",
        {"status": "FINISHED", "limit": 5, "competitions": COMPETITION}
    )

    def team_form(data, team_id):
        form = []
        for game in sorted(
           (data or {}).get("matches", []),
            key=lambda g: g.get("utcDate", ""),
            reverse=True
         )[:5]:
            score = game.get("score", {}).get("fullTime") or {}
            home_goals = score.get("home")
            away_goals = score.get("away")

            if home_goals is None or away_goals is None:
                continue

            if game["homeTeam"]["id"] == team_id:
                opponent = game["awayTeam"]["name"]
                goals_for, goals_against = home_goals, away_goals
            else:
                opponent = game["homeTeam"]["name"]
                goals_for, goals_against = away_goals, home_goals

            result = (
                "W" if goals_for > goals_against
                else "D" if goals_for == goals_against
                else "L"
           )

            form.append({
                "opponent": opponent,
                "score": f"{goals_for}-{goals_against}",
                "result": result
            })

        return form

    home_form = team_form(home_data, home_id)
    away_form = team_form(away_data, away_id)
    
    content = """
    <style>
      .mc-section {
        margin: 20px 0;
        padding: 14px;
        border: 1px solid #8884;
        border-radius: 12px;
      }
      .mc-score {
        display: flex;
        justify-content: space-between;
        align-items: center;
        gap: 8px;
        text-align: center;
      }
      .mc-team {
        flex: 1;
        font-weight: bold;
      }
      .mc-big-score {
        font-size: 26px;
        font-weight: bold;
      }
      .mc-event {
        padding: 10px 0;
        border-bottom: 1px solid #8883;
      }
      .mc-event:last-child {
        border-bottom: 0;
      }
      .mc-stat {
        display: grid;
        grid-template-columns: 1fr 1.4fr 1fr;
        gap: 8px;
        padding: 9px 0;
        border-bottom: 1px solid #8883;
        text-align: center;
      }
      .mc-player {
        padding: 7px;
        margin: 4px 0;
        border-radius: 7px;
        background: #8882;
        font-size: 13px;
      }
      .mc-muted {
        opacity: .7;
        font-size: 13px;
      }
    </style>

    <section class="panel">
      <a href="{{ url_for('fixtures', gameweek=gameweek) }}">
        ← Back to Matches
      </a>

      {% set score = match.score.fullTime or {} %}
      {% set home_stats = match.homeTeam.get('statistics') or {} %}
      {% set away_stats = match.awayTeam.get('statistics') or {} %}

      <h2 style="text-align:center">Match Centre</h2>

      <div class="mc-section">
        <div class="mc-score">
          <div class="mc-team">{{ match.homeTeam.name }}</div>
          <div>
            <div class="mc-big-score">
              {{ score.get('home', '-') }} - {{ score.get('away', '-') }}
            </div>
            <div class="mc-muted">
              {{ match.status.replace('_', ' ') }}
            </div>
          </div>
          <div class="mc-team">{{ match.awayTeam.name }}</div>
        </div>

        <p class="small" style="text-align:center">
          Kickoff: {{ match.utcDate[:16].replace('T', ' ') }} UTC<br>
          Stadium: {{ match.venue or "Venue not available" }}<br>
          Gameweek: {{ match.matchday or "-" }}
        </p>
      </div>

      <div class="mc-section">
        <h3>⚽ Goals and Assists</h3>
        {% for goal in match.get('goals', []) %}
          <div class="mc-event">
            <strong>{{ goal.minute }}'
              {% if goal.injuryTime %}+{{ goal.injuryTime }}{% endif %}
            </strong>
            · {{ goal.team.name }}<br>
            ⚽ {{ goal.scorer.name if goal.scorer else "Unknown scorer" }}
            {% if goal.assist %}
              <br><span class="mc-muted">
                Assist: {{ goal.assist.name }}
              </span>
            {% endif %}
            {% if goal.type == 'PENALTY' %}
              <span class="mc-muted"> (Penalty)</span>
            {% elif goal.type == 'OWN' %}
              <span class="mc-muted"> (Own goal)</span>
            {% endif %}
          </div>
        {% else %}
          <p class="mc-muted">No goal events available.</p>
        {% endfor %}
      </div>

      <div class="mc-section">
        <h3>🟨 Cards</h3>
        {% for booking in match.get('bookings', []) %}
          <div class="mc-event">
            {{ booking.minute }}' · {{ booking.team.name }}<br>
            {{ booking.player.name }}
            —
            {% if booking.card == 'RED' %}
              🟥 Red card
            {% elif booking.card == 'YELLOW_RED' %}
              🟥 Second yellow / red
            {% else %}
              🟨 Yellow card
            {% endif %}
          </div>
        {% else %}
          <p class="mc-muted">No card events available.</p>
        {% endfor %}
      </div>

      <div class="mc-section">
        <h3>🔄 Substitutions</h3>
        {% for sub in match.get('substitutions', []) %}
          <div class="mc-event">
            {{ sub.minute }}' · {{ sub.team.name }}<br>
            <span style="color:#20b978">
              ↑ {{ sub.playerIn.name if sub.playerIn else "Player in" }}
            </span>
            <br>
            <span style="color:#ef6262">
              ↓ {{ sub.playerOut.name if sub.playerOut else "Player out" }}
            </span>
          </div>
        {% else %}
          <p class="mc-muted">No substitution details available.</p>
        {% endfor %}
      </div>

      <div class="mc-section">
        <h3>📊 Match Statistics</h3>

        {% if home_stats or away_stats %}
          {% for key, label in [
            ('ball_possession', 'Possession'),
            ('shots', 'Shots'),
            ('shots_on_goal', 'Shots on target'),
            ('corner_kicks', 'Corners'),
            ('fouls', 'Fouls'),
            ('offsides', 'Offsides'),
            ('saves', 'Saves'),
            ('yellow_cards', 'Yellow cards'),
            ('red_cards', 'Red cards')
          ] %}
            {% if key in home_stats or key in away_stats %}
              <div class="mc-stat">
                <strong>{{ home_stats.get(key, '-') }}{% if key == 'ball_possession' and key in home_stats %}%{% endif %}</strong>
                <span>{{ label }}</span>
                <strong>{{ away_stats.get(key, '-') }}{% if key == 'ball_possession' and key in away_stats %}%{% endif %}</strong>
              </div>
            {% endif %}
          {% endfor %}
        {% else %}
          <p class="mc-muted">
            Match statistics are not available from the provider.
          </p>
        {% endif %}
      </div>

      <div class="mc-section">
        <h3>📋 Starting Lineups</h3>

        {% for team, label in [
          (match.homeTeam, 'Home'),
          (match.awayTeam, 'Away')
        ] %}
          <h4>{{ team.name }} — {{ team.formation or "Formation unavailable" }}</h4>

          {% for player in team.get('lineup', []) %}
            <div class="mc-player">
              {{ player.shirtNumber or '-' }}.
              {{ player.name }}
              <span class="mc-muted">
                · {{ player.position or "Position unavailable" }}
              </span>
            </div>
          {% else %}
            <p class="mc-muted">Starting lineup not available.</p>
          {% endfor %}

          <h4>Substitutes</h4>
          {% for player in team.get('bench', []) %}
            <div class="mc-player">
              {{ player.shirtNumber or '-' }}.
              {{ player.name }}
              <span class="mc-muted">
                · {{ player.position or "Position unavailable" }}
              </span>
            </div>
          {% else %}
            <p class="mc-muted">Substitute list not available.</p>
          {% endfor %}
        {% endfor %}
      </div>

      <div class="mc-section">
        <h3>{{ match.homeTeam.name }} — Last 5 Results</h3>
        {% for game in home_form %}
          <div class="fantasy-row">
            <span>{{ game.opponent }}</span>
            <strong>
              {{ game.score }} ·
              <span style="color:{% if game.result == 'W' %}#20b978{% elif game.result == 'D' %}#f0b44c{% else %}#ef6262{% endif %}">
                {{ game.result }}
              </span>
            </strong>
          </div>
        {% else %}
          <p class="small">No recent results available.</p>
        {% endfor %}
      </div>

      <div class="mc-section">
        <h3>{{ match.awayTeam.name }} — Last 5 Results</h3>
        {% for game in away_form %}
          <div class="fantasy-row">
            <span>{{ game.opponent }}</span>
            <strong>
              {{ game.score }} ·
              <span style="color:{% if game.result == 'W' %}#20b978{% elif game.result == 'D' %}#f0b44c{% else %}#ef6262{% endif %}">
                {{ game.result }}
              </span>
            </strong>
          </div>
        {% else %}
          <p class="small">No recent results available.</p>
        {% endfor %}
      </div>
    </section>
    """
    
    return page(
        "Match Details",
        content,
        match=match,
        home_form=home_form,
        away_form=away_form
    )

@app.route("/predictions", methods=["GET", "POST"])
@login_required
def predictions():
    matches, error = get_fixtures()
    now = datetime.now(timezone.utc)

    future = []
    for match in matches:
        if match.get("status") not in ("SCHEDULED", "TIMED"):
            continue

        kickoff = datetime.fromisoformat(
            match["utcDate"].replace("Z", "+00:00")
        )
        if kickoff > now:
            future.append(match)

    future.sort(key=lambda m: m["utcDate"])

    gameweeks = sorted({
        int(m["matchday"])
        for m in future
        if m.get("matchday") is not None
    })

    selected_week = request.values.get("gameweek", type=int)

    if selected_week not in gameweeks:
        selected_week = gameweeks[0] if gameweeks else None

    week_index = (
        gameweeks.index(selected_week)
        if selected_week in gameweeks else 0
    )

    previous_week = (
        gameweeks[week_index - 1]
        if gameweeks and week_index > 0 else None
    )

    next_week = (
        gameweeks[week_index + 1]
        if gameweeks and week_index < len(gameweeks) - 1 else None
    )

    if selected_week is not None:
        week_matches = [
            m for m in future
            if m.get("matchday") == selected_week
        ][:10]
    else:
        week_matches = future[:10]

    week_ids = [int(m["id"]) for m in week_matches]
    user_id = session["user_id"]

    if request.method == "POST":
        submitted_picks = {}

        for match in week_matches:
            match_id = int(match["id"])
            pick = request.form.get(f"pick_{match_id}")

            if pick not in ("HOME", "DRAW", "AWAY"):
                flash("Please predict every match before confirming.", "warning")
                return redirect(url_for(
                    "predictions",
                    gameweek=selected_week
                ))

            submitted_picks[match_id] = pick

        if not submitted_picks:
            flash("There are no matches available for predictions.", "warning")
            return redirect(url_for("predictions"))

        with get_db() as db:
            for match in week_matches:
                match_id = int(match["id"])

                db.execute("""
                    INSERT INTO predictions
                    (user_id, match_id, home_team, away_team,
                     kickoff, pick, points)
                    VALUES (%s, %s, %s, %s, %s, %s, NULL)
                    ON CONFLICT (user_id, match_id)
                    DO UPDATE SET
                        pick = EXCLUDED.pick,
                        points = NULL
                """, (
                    user_id,
                    match_id,
                    match["homeTeam"]["name"],
                    match["awayTeam"]["name"],
                    match["utcDate"],
                    submitted_picks[match_id]
                ))

        flash("Your predictions have been confirmed!", "success")
        return redirect(url_for(
            "predictions",
            gameweek=selected_week
        ))

    with get_db() as db:
        my_rows = db.execute("""
            SELECT *
            FROM predictions
            WHERE user_id = %s
            ORDER BY kickoff DESC
            LIMIT 100
        """, (user_id,)).fetchall()

        stats = db.execute("""
            SELECT
                COALESCE(SUM(points), 0) AS total_points,
                COUNT(*) FILTER (
                    WHERE points = 3 AND pick IN ('HOME', 'AWAY')
                ) AS wins,
                COUNT(*) FILTER (
                    WHERE points = 3 AND pick = 'DRAW'
                ) AS draws,
                COUNT(*) FILTER (
                    WHERE points = 0
                ) AS losses,
                COUNT(*) AS completed
            FROM predictions
            WHERE user_id = %s
              AND points IS NOT NULL
        """, (user_id,)).fetchone()

        leaderboard = db.execute("""
           SELECT
                u.username,
                COALESCE(SUM(p.points), 0) AS points,
                COUNT(p.id) FILTER (
                WHERE p.points IS NOT NULL
                ) AS games_played,
                COUNT(p.id) FILTER (
                WHERE p.points = 3
                AND p.pick IN ('HOME', 'AWAY')
                ) AS wins,
                COUNT(p.id) FILTER (
            WHERE p.points = 3
              AND p.pick = 'DRAW'
              ) AS draws,
              COUNT(p.id) FILTER (
            WHERE p.points = 0
              ) AS losses
            FROM users u
            LEFT JOIN predictions p ON p.user_id = u.id
            GROUP BY u.id, u.username
            ORDER BY points DESC, wins DESC, draws DESC, u.username
            LIMIT 20
        """).fetchall()

        community_rows = db.execute("""
            SELECT match_id, pick, COUNT(*) AS total
            FROM predictions
            WHERE match_id = ANY(%s)
            GROUP BY match_id, pick
        """, (week_ids or [0],)).fetchall()

    my_picks = {
        int(row["match_id"]): row["pick"]
        for row in my_rows
    }

    community = {}
    for row in community_rows:
        match_id = int(row["match_id"])
        community.setdefault(match_id, {})
        community[match_id][row["pick"]] = int(row["total"])

    fantasy_matches = []

    for match in week_matches:
        match_id = int(match["id"])
        counts = community.get(match_id, {})
        total = sum(counts.values())

        percentages = {
            pick: round(counts.get(pick, 0) * 100 / total)
            if total else 0
            for pick in ("HOME", "DRAW", "AWAY")
        }

        fantasy_matches.append({
            "id": match_id,
            "home": match["homeTeam"]["name"],
            "away": match["awayTeam"]["name"],
            "kickoff": match["utcDate"],
            "pick": my_picks.get(match_id),
            "percentages": percentages,
            "has_community_picks": total > 0
        })

    content = """
    <style>
      .fantasy-tabs {
        display: grid;
        grid-template-columns: repeat(3, 1fr);
        gap: 5px;
        margin: 18px 0;
        border-bottom: 1px solid #294457;
      }

      .fantasy-tab {
        background: transparent;
        color: #a9bdcb;
        border-radius: 0;
        padding: 12px 4px;
        font-size: 12px;
        border-bottom: 3px solid transparent;
      }

      .fantasy-tab.active {
        color: #20b978;
        border-bottom-color: #20b978;
        background: transparent;
      }

      .fantasy-slider {
        display: flex;
        width: 100%;
        overflow-x: auto;
        overflow-y: hidden;
        scroll-snap-type: x mandatory;
        -webkit-overflow-scrolling: touch;
        scrollbar-width: none;
        gap: 0;
      }

      .fantasy-slider::-webkit-scrollbar {
        display: none;
      }

      .fantasy-panel {
        flex: 0 0 100%;
        width: 100%;
        min-width: 100%;
        box-sizing: border-box;
        scroll-snap-align: start;
      }

      .week-navigation {
        display: flex;
        justify-content: space-between;
        align-items: center;
        gap: 10px;
        margin: 14px 0;
      }

      .week-navigation a {
        text-decoration: none;
        color: #20b978;
        font-size: 13px;
        font-weight: bold;
      }

      .week-navigation .disabled {
        color: #647887;
      }

      .fantasy-card {
        background: #10283a;
        border: 1px solid #294457;
        border-radius: 13px;
        padding: 13px 10px;
        margin: 12px 0;
      }

      .match-time {
        text-align: center;
        color: #a9bdcb;
        font-size: 11px;
        margin-bottom: 12px;
      }

      .prediction-grid {
        display: grid;
        grid-template-columns: 1fr 65px 1fr;
        gap: 6px;
        align-items: center;
        text-align: center;
      }

      .prediction-team {
        font-size: 12px;
        font-weight: bold;
        overflow-wrap: anywhere;
      }

      .prediction-draw {
        font-size: 12px;
        font-weight: bold;
        color: #20b978;
      }

      .percentage-grid {
        display: grid;
        grid-template-columns: repeat(3, 1fr);
        gap: 6px;
        margin-top: 13px;
      }

      .percentage-box {
        background: #203e53;
        border-radius: 7px;
        padding: 9px 2px;
        text-align: center;
        font-size: 14px;
        font-weight: bold;
        color: #fff;
      }

      .percentage-box small {
        display: block;
        font-size: 9px;
        color: #a9bdcb;
        font-weight: normal;
        margin-top: 3px;
      }

      .radio-grid {
        display: grid;
        grid-template-columns: repeat(3, 1fr);
        gap: 6px;
        margin-top: 9px;
      }

      .radio-choice {
        display: flex;
        justify-content: center;
        align-items: center;
        cursor: pointer;
        padding: 5px;
      }

      .radio-choice input {
        position: absolute;
        opacity: 0;
        width: 1px;
        height: 1px;
      }

      .radio-circle {
        width: 22px;
        height: 22px;
        border: 2px solid #7890a2;
        border-radius: 50%;
        display: inline-block;
      }

      .radio-choice input:checked + .radio-circle {
        border: 6px solid #20b978;
        background: white;
      }

      .radio-choice input:focus-visible + .radio-circle {
        outline: 2px solid white;
        outline-offset: 3px;
      }

      .confirm-picks {
        width: 100%;
        padding: 15px;
        margin: 15px 0;
        background: #20b978;
        color: #041b13;
        font-size: 14px;
      }

      .fantasy-stats {
        display: grid;
        grid-template-columns: repeat(2, 1fr);
        gap: 10px;
        margin: 14px 0;
      }

      .fantasy-stat {
        background: #203e53;
        border-radius: 10px;
        padding: 15px 8px;
        text-align: center;
      }

      .fantasy-stat strong {
        display: block;
        font-size: 23px;
        color: #20b978;
        margin-bottom: 5px;
      }

      .fantasy-row {
        display: flex;
        justify-content: space-between;
        align-items: center;
        gap: 10px;
        padding: 13px 5px;
        border-bottom: 1px solid #294457;
        font-size: 13px;
      }

      .fantasy-row strong {
        white-space: nowrap;
        color: #20b978;
      }

      .fantasy-muted {
        color: #a9bdcb;
        font-size: 12px;
      }

      @media(max-width:380px) {
        .fantasy-tab {
          font-size: 10px;
        }
        .prediction-grid {
          grid-template-columns: 1fr 48px 1fr;
        }
        .prediction-team {
          font-size: 11px;
        }
      }
    </style>

    <h2>🏆 Fantasy</h2>
    <p class="fantasy-muted">Make your predictions, earn points and compete with other players.</p>

    <div class="fantasy-tabs" id="fantasyTabs">
      <button type="button" class="fantasy-tab active" data-index="0">
        My Predictions
      </button>
      <button type="button" class="fantasy-tab" data-index="1">
        Games & Points
      </button>
      <button type="button" class="fantasy-tab" data-index="2">
        🏆 FF Hub
      </button>
    </div>

    <div class="fantasy-slider" id="fantasySlider">

      <section class="fantasy-panel">
        <h3>My Predictions</h3>

        <div class="week-navigation">
          {% if previous_week %}
            <a href="{{ url_for('predictions', gameweek=previous_week) }}">
              ← Previous
            </a>
          {% else %}
            <span class="disabled">← Previous</span>
          {% endif %}

          <strong>Gameweek {{ selected_week or "Upcoming" }}</strong>

          {% if next_week %}
            <a href="{{ url_for('predictions', gameweek=next_week) }}">
              Next →
            </a>
          {% else %}
            <span class="disabled">Next →</span>
          {% endif %}
        </div>

        <p class="fantasy-muted">
          Choose one outcome for every match. Percentages show the choices made by all players.
        </p>

        {% if error %}
          <div class="flash warning">{{ error }}</div>
        {% endif %}

        {% if fantasy_matches %}
        <form method="POST">
          <input type="hidden" name="gameweek"
                 value="{{ selected_week or '' }}">

          {% for match in fantasy_matches %}
          <div class="fantasy-card">

            <div class="match-time">
              {{ match.kickoff[:16].replace('T', ' ') }} UTC
            </div>

            <div class="prediction-grid">
              <div class="prediction-team">{{ match.home }}</div>
              <div class="prediction-draw">DRAW</div>
              <div class="prediction-team">{{ match.away }}</div>
            </div>

            <div class="percentage-grid">
              <div class="percentage-box">
                {{ match.percentages.HOME }}%
                <small>Community</small>
              </div>
              <div class="percentage-box">
                {{ match.percentages.DRAW }}%
                <small>Community</small>
              </div>
              <div class="percentage-box">
                {{ match.percentages.AWAY }}%
                <small>Community</small>
              </div>
            </div>

            {% if not match.has_community_picks %}
              <p class="fantasy-muted" style="text-align:center">
                No community predictions yet
              </p>
            {% endif %}

            <div class="radio-grid">
              <label class="radio-choice">
                <input type="radio"
                       name="pick_{{ match.id }}"
                       value="HOME"
                       aria-label="Predict home win"
                       {% if match.pick == "HOME" %}checked{% endif %}>
                <span class="radio-circle"></span>
              </label>

              <label class="radio-choice">
                <input type="radio"
                       name="pick_{{ match.id }}"
                       value="DRAW"
                       aria-label="Predict draw"
                       {% if match.pick == "DRAW" %}checked{% endif %}>
                <span class="radio-circle"></span>
              </label>

              <label class="radio-choice">
                <input type="radio"
                       name="pick_{{ match.id }}"
                       value="AWAY"
                       aria-label="Predict away win"
                       {% if match.pick == "AWAY" %}checked{% endif %}>
                <span class="radio-circle"></span>
              </label>
            </div>

          </div>
          {% endfor %}

          <button class="confirm-picks" type="submit">
            Confirm Your Predictions
          </button>
        </form>
        {% else %}
          <p class="fantasy-muted">
            No upcoming matches are available for predictions right now.
          </p>
        {% endif %}
      </section> 

     <section class="fantasy-panel">
     <h3>Games &amp; Points</h3>
        <p class="fantasy-muted">Your personal performance and prediction history.</p>

        <div class="fantasy-stats">
          <div class="fantasy-stat">
            <strong>{{ stats.completed }}</strong> Games Played
          </div>
          <div class="fantasy-stat">
            <strong>{{ stats.total_points }}</strong> Total Points
          </div>
      <div class="fantasy-stat">
            <strong>{{ stats.wins }}</strong> Wins
          </div>
          <div class="fantasy-stat">
            <strong>{{ stats.draws }}</strong> Draws
          </div>
          <div class="fantasy-stat">
            <strong>{{ stats.losses }}</strong> Losses
          </div>
        </div>

        <h3>My Prediction History</h3>
        {% for p in my_rows[:20] %}
        <div class="fantasy-row">
          <span>
            <b>{{ p.home_team }} vs {{ p.away_team }}</b><br>
            <small class="fantasy-muted">{{ p.pick }}</small>
          </span>
          
      <strong>
            {% if p.points is none %}Pending
            {% elif p.points == 3 %}+3 pts
            {% else %}0 pts{% endif %}
          </strong>
        </div>
        {% else %}
        <p class="fantasy-muted">No predictions made yet.</p>
        {% endfor %}
      </section>
      
      <section class="fantasy-panel">
        <h3>🏆 FF Hub</h3>
        <p class="fantasy-muted">
          Compete with other Football Hub players and climb the rankings.
        </p>

        <div style="overflow-x:auto">
          <table class="leaderboard-table">
            <thead>
              <tr>
                <th>Rank</th>
                <th>Player</th>
                <th>Games</th>
                <th>Wins</th>
                <th>Draws</th>
                <th>Losses</th>
                <th>Points</th>
              </tr>
            </thead>
            <tbody>
            {% for player in leaderboard %}
<tr>
  <td>#{{ loop.index }}</td>
  <td>{{ player.username }}</td>
  <td>{{ player.games_played }}</td>
  <td>{{ player.wins }}</td>
  <td>{{ player.draws }}</td>
  <td>{{ player.losses }}</td>
  <td><strong>{{ player.points }}</strong></td>
</tr>
{% else %}
<tr>
  <td colspan="7">No leaderboard entries yet.</td>
</tr>
{% endfor %}
</tbody>
</table>
</div>
</section>
            
      
    </div>

    <script>
      (function () {
        const slider = document.getElementById("fantasySlider");
        const tabs = document.querySelectorAll(".fantasy-tab");

        if (!slider || !tabs.length) return;

        function activateTab(index) {
          tabs.forEach((tab, i) => {
            tab.classList.toggle("active", i === index);
          });
        }

        tabs.forEach((tab) => {
          tab.addEventListener("click", function () {
            const index = Number(this.dataset.index);

            slider.scrollTo({
              left: index * slider.clientWidth,
              behavior: "smooth"
            });

            activateTab(index);
          });
        });

        let scrollTimer;

        slider.addEventListener("scroll", function () {
          clearTimeout(scrollTimer);

          scrollTimer = setTimeout(function () {
            const index = Math.round(
              slider.scrollLeft / slider.clientWidth
            );

            activateTab(Math.max(0, Math.min(index, tabs.length - 1)));
          }, 80);
        });
      })();
    </script>
    const matchesSlider = document.querySelector(".match-slider");
const matchTabs = document.querySelectorAll(".match-tab");

matchTabs.forEach((tab) => {
  tab.addEventListener("click", () => {
    const index = Number(tab.dataset.index);

    matchesSlider.scrollTo({
      left: index * matchesSlider.clientWidth,
      behavior: "smooth"
    });
  });
});

matchesSlider.addEventListener("scroll", () => {
  const index = Math.round(
    matchesSlider.scrollLeft / matchesSlider.clientWidth
  );

  matchTabs.forEach((tab, i) => {
    tab.classList.toggle("active", i === index);
  });
});
    """

    return page(
        "Fantasy",
        content,
        error=error,
        fantasy_matches=fantasy_matches,
        selected_week=selected_week,
        previous_week=previous_week,
        next_week=next_week,
        stats=stats,
        my_rows=my_rows,
        leaderboard=leaderboard
    )
    
@app.route("/clubs", methods=["GET", "POST"])
@login_required
def clubs():
    data, error = football_api(f"/competitions/{COMPETITION}/teams")
    teams = (data or {}).get("teams", [])
    if request.method == "POST":
        try:
            team_id = int(request.form.get("team_id", ""))
        except ValueError:
            team_id = 0
        team = next((t for t in teams if t.get("id") == team_id), None)
        if team:
            with get_db() as db:
  
                db.execute("""
                    INSERT INTO follows(user_id,team_id,team_name,crest)
                    VALUES(%s,%s,%s,%s)
                    ON CONFLICT (user_id, team_id) DO UPDATE SET team_name = EXCLUDED.team_name,crest = EXCLUDED.crest
                """, (session["user_id"], team["id"], team["name"], team.get("crest")))
            flash(f"You are now following {team['name']}.", "success")
        else:
            flash("Please choose a valid Premier League club.", "error")
        return redirect(url_for("clubs"))
    with get_db() as db:
        followed = db.execute(
            "SELECT * FROM follows WHERE user_id=%s ORDER BY team_name",
            (session["user_id"],)
        ).fetchall()
    followed_ids = {t["team_id"] for t in followed}
    followed_names = {t["team_name"] for t in followed}
    all_matches, fixture_error = get_fixtures()
    club_updates = [m for m in all_matches if
                    m.get("homeTeam", {}).get("name") in followed_names or
                    m.get("awayTeam", {}).get("name") in followed_names]
    content = """
    <section class="panel"><h2>💚 Follow your club</h2>
    <p>Choose a Premier League club to add it to your followed teams.</p>
    {% if error %}<div class="flash warning">{{ error }}</div>{% endif %}
    <form method="post"><label>Premier League club</label><select name="team_id" required>
     <option value="">Select a club</option>
     {% for t in teams %}<option value="{{ t.id }}">{{ t.name }}</option>{% endfor %}
    </select><button type="submit">Follow club</button></form>
    </section>
    <section class="panel"><h2>My followed clubs</h2>
    {% for t in followed %}
     <div class="result"><div class="team">
      {% if t.crest %}<img class="crest" src="{{ t.crest }}" alt="">{% endif %}
      <b>{{ t.team_name }}</b></div>
      <form method="post" action="{{ url_for('unfollow', team_id=t.team_id) }}"><button class="secondary">Unfollow</button></form>
     </div>
    {% else %}<p class="small">You are not following any clubs yet.</p>{% endfor %}
    </section>
    <section class="panel"><h2>📣 Updates for my clubs</h2>
    {% if fixture_error %}<p class="small">{{ fixture_error }}</p>{% endif %}
    {% for m in club_updates %}
     <div class="result"><span>{{ m.homeTeam.name }} v {{ m.awayTeam.name }}<br>
      <span class="small">{{ m.utcDate[:16].replace('T',' ') }} UTC</span></span>
      <span class="tag">{% if m.status == 'FINISHED' %}
       {{ (m.score.fullTime or {}).get('home', '-') }} - {{ (m.score.fullTime or {}).get('away', '-') }}
      {% else %}{{ m.status }}{% endif %}</span></div>
    {% else %}<p class="small">Follow a club to see its fixtures and results here.</p>{% endfor %}
    </section>
    """
    return page("Clubs", content, teams=teams, followed=followed,
                followed_ids=followed_ids, error=error,
                club_updates=club_updates, fixture_error=fixture_error)


@app.route("/unfollow/<int:team_id>", methods=["POST"])
@login_required
def unfollow(team_id):
    with get_db() as db:
        db.execute("DELETE FROM follows WHERE user_id=%s AND team_id=%s",
                   (session["user_id"], team_id))
    flash("Club removed from your followed teams.", "success")
    return redirect(url_for("clubs"))
    
@app.route("/leagues", methods=["GET", "POST"])
@login_required
def leagues():
    if request.method == "POST":
        name = request.form.get("name", "").strip()
        visibility = request.form.get("visibility", "public")

        if len(name) < 3 or len(name) > 40:
            flash("League name must be between 3 and 40 characters.", "error")
            return redirect(url_for("leagues"))

        if visibility not in ("public", "private"):
            flash("Please choose a valid league type.", "error")
            return redirect(url_for("leagues"))

        invite_code = secrets.token_urlsafe(8)

        with get_db() as db:
            league = db.execute("""
                INSERT INTO leagues (name, owner_id, visibility, invite_code)
                VALUES (%s, %s, %s, %s)
                RETURNING id
            """, (name, session["user_id"], visibility, invite_code)).fetchone()

            db.execute("""
                INSERT INTO league_members (league_id, user_id)
                VALUES (%s, %s)
            """, (league["id"], session["user_id"]))

        flash("Your league has been created!", "success")
        return redirect(url_for("league_detail", league_id=league["id"]))

    with get_db() as db:
        my_leagues = db.execute("""
    WITH my_leagues AS (
        SELECT l.*
        FROM leagues l
        JOIN league_members mine ON mine.league_id = l.id
        WHERE mine.user_id = %s
    ),
    member_scores AS (
        SELECT lm.league_id, lm.user_id, u.username,
               COALESCE(SUM(p.points), 0) AS points,
               COUNT(p.id) AS predictions
        FROM league_members lm
        JOIN my_leagues ml ON ml.id = lm.league_id
        JOIN users u ON u.id = lm.user_id
        LEFT JOIN predictions p ON p.user_id = lm.user_id
        GROUP BY lm.league_id, lm.user_id, u.username
    ),
    ranked_members AS (
        SELECT league_id, user_id,
               ROW_NUMBER() OVER (
                   PARTITION BY league_id
                   ORDER BY points DESC, predictions DESC, username
               ) AS member_rank
        FROM member_scores
    ),
    member_counts AS (
        SELECT league_id, COUNT(*) AS member_count
        FROM league_members
        WHERE league_id IN (SELECT id FROM my_leagues)
        GROUP BY league_id
    )
    SELECT ml.*, mc.member_count, rm.member_rank AS my_rank
    FROM my_leagues ml
    JOIN ranked_members rm
        ON rm.league_id = ml.id AND rm.user_id = %s
    JOIN member_counts mc ON mc.league_id = ml.id
    ORDER BY ml.created_at DESC
""", (session["user_id"], session["user_id"])).fetchall()

        public_leagues = db.execute("""
            SELECT l.*,
                (SELECT COUNT(*) FROM league_members lm
                 WHERE lm.league_id = l.id) AS member_count
            FROM leagues l
            WHERE l.visibility = 'public'
            AND NOT EXISTS (
                SELECT 1 FROM league_members lm
                WHERE lm.league_id = l.id AND lm.user_id = %s
            )
            ORDER BY l.created_at DESC
        """, (session["user_id"],)).fetchall()

    content = """
    <section class="panel">
        <h2>🏆 My Leagues</h2>
        <p class="small">Create your own competition or join a league with friends.</p>

        <form method="post">
            <label>League name</label>
            <input name="name" maxlength="40" minlength="3"
                   placeholder="Enter league name" required>

            <label>League type</label>
            <select name="visibility" required>
                <option value="public">Public league</option>
                <option value="private">Private league</option>
            </select>

            <button type="submit">+ Create League</button>
        </form>
    </section>

    <section class="panel">
        <h2>My Leagues</h2>
        {% for league in my_leagues %}
            <div class="result">
                <div>
                    <b>{{ league.name }}</b><br>
                    <span class="small">
                        {{ league.visibility|title }} ·
                        {{ league.member_count }} members ·
                        Your position: #{{ league.my_rank }}
                    </span>
                </div>
                <a class="btn" href="{{ url_for('league_detail', league_id=league.id) }}">
                    Open
                </a>
            </div>
        {% else %}
            <p class="small">You have not joined any leagues yet.</p>
        {% endfor %}
    </section>

    <section class="panel">
        <h2>🌍 Discover Public Leagues</h2>
        {% for league in public_leagues %}
            <div class="result">
                <div>
                    <b>{{ league.name }}</b><br>
                    <span class="small">{{ league.member_count }} members</span>
                </div>
                <form method="post"
                      action="{{ url_for('join_league', invite_code=league.invite_code) }}">
                    <button type="submit">Join</button>
                </form>
            </div>
        {% else %}
            <p class="small">No public leagues available to join right now.</p>
        {% endfor %}
    </section>
    """
    return page("Leagues", content,
                my_leagues=my_leagues,
                public_leagues=public_leagues)

@app.route("/news")
def news_page():
    with get_db() as db:
        news = db.execute("SELECT * FROM news ORDER BY id DESC").fetchall()
    content = """
    <section class="panel"><h2>📰 Football Hub news</h2>
    {% for n in news %}<article style="padding:12px 0;border-bottom:1px solid #294457">
     <h3>{{ n.title }}</h3><p class="news">{{ n.body }}</p>
     <span class="small">{{ n.created_at }}</span></article>
    {% else %}<p class="small">No news has been published yet. Check back soon.</p>{% endfor %}
    </section>
    """
    return page("News", content, news=news)
    
@app.route("/league/join/<invite_code>", methods=["GET", "POST"])
@login_required
def join_league(invite_code):
    with get_db() as db:
        league = db.execute(
            "SELECT id FROM leagues WHERE invite_code = %s",
            (invite_code,)
        ).fetchone()

        if not league:
            flash("This league invitation link is invalid.", "error")
            return redirect(url_for("leagues"))

        db.execute("""
            INSERT INTO league_members (league_id, user_id)
            VALUES (%s, %s)
            ON CONFLICT (league_id, user_id) DO NOTHING
        """, (league["id"], session["user_id"]))

    flash("You have joined the league!", "success")
    return redirect(url_for("league_detail", league_id=league["id"]))


@app.route("/league/<int:league_id>")
@login_required
def league_detail(league_id):
    page_number = request.args.get("page", 1, type=int)
    page_number = max(1, page_number)
    offset = (page_number - 1) * 100

    tab = request.args.get("tab", "leaderboard")
    if tab not in ("leaderboard", "my-predictions"):
        tab = "leaderboard"

    with get_db() as db:
        league = db.execute("""
            SELECT l.*, u.username AS owner_name
            FROM leagues l
            JOIN users u ON u.id = l.owner_id
            WHERE l.id = %s
        """, (league_id,)).fetchone()

        if not league:
            abort(404)

        membership = db.execute("""
            SELECT 1 FROM league_members
            WHERE league_id = %s AND user_id = %s
        """, (league_id, session["user_id"])).fetchone()

        if not membership:
            if league["visibility"] == "public":
                flash("Join this public league to view its details.", "warning")
                return redirect(url_for("leagues"))
            abort(403)

        total_members = db.execute("""
            SELECT COUNT(*) FROM league_members
            WHERE league_id = %s
        """, (league_id,)).fetchone()[0]

        leaderboard = db.execute("""
            SELECT u.username,
                   COALESCE(SUM(p.points), 0) AS points,
                   COUNT(p.id) AS predictions
            FROM league_members lm
            JOIN users u ON u.id = lm.user_id
            LEFT JOIN predictions p ON p.user_id = lm.user_id
            WHERE lm.league_id = %s
            GROUP BY u.id, u.username
            ORDER BY points DESC, predictions DESC, u.username
            LIMIT 100 OFFSET %s
        """, (league_id, offset)).fetchall()

        my_predictions = db.execute("""
            SELECT p.*
            FROM predictions p
            JOIN league_members lm ON lm.user_id = p.user_id
            WHERE lm.league_id = %s
              AND p.user_id = %s
            ORDER BY p.kickoff DESC
        """, (league_id, session["user_id"])).fetchall()

    invite_link = url_for(
        "join_league",
        invite_code=league["invite_code"],
        _external=True
    )

    content = """
    <section class="panel">
        <h2>🏆 {{ league.name }}</h2>
        <p class="small">
            {{ league.visibility|title }} league ·
            {{ total_members }} members ·
            Created by {{ league.owner_name }}
        </p>
        <label>Invitation link</label>
        <input value="{{ invite_link }}" readonly
               onclick="this.select()">
        <p class="small">Share this link with friends so they can join.</p>
    </section>

    <section class="panel">
        <p>
            <a class="btn {% if tab != 'leaderboard' %}secondary{% endif %}"
               href="{{ url_for('league_detail', league_id=league.id, tab='leaderboard') }}">
                Leaderboard
            </a>
            <a class="btn {% if tab != 'my-predictions' %}secondary{% endif %}"
               href="{{ url_for('league_detail', league_id=league.id, tab='my-predictions') }}">
                My Predictions
            </a>
        </p>

        {% if tab == 'leaderboard' %}
            <h2>League Leaderboard</h2>
            <table>
                <tr><th>#</th><th>Player</th><th>Predictions</th><th>Points</th></tr>
                {% for player in leaderboard %}
                <tr>
                    <td>{{ offset + loop.index }}</td>
                    <td>{{ player.username }}</td>
                    <td>{{ player.predictions }}</td>
                    <td><strong>{{ player.points }}</strong></td>
                </tr>
                {% else %}
                <tr><td colspan="4">No members found.</td></tr>
                {% endfor %}
            </table>

            <p>
                {% if page_number > 1 %}
                    <a class="btn secondary"
                       href="{{ url_for('league_detail', league_id=league.id, page=page_number-1) }}">
                        Previous
                    </a>
                {% endif %}
                <span class="small">Page {{ page_number }}</span>
                {% if offset + 100 < total_members %}
                    <a class="btn"
                       href="{{ url_for('league_detail', league_id=league.id, page=page_number+1) }}">
                        Next
                    </a>
                {% endif %}
            </p>
        {% else %}
            <h2>My Predictions</h2>
            {% for p in my_predictions %}
                <div class="result">
                    <span>{{ p.home_team }} v {{ p.away_team }}</span>
                    <span class="tag">
                        {{ p.pick }} ·
                        {{ p.points if p.points is not none else 'Pending' }}
                    </span>
                </div>
            {% else %}
                <p class="small">You have not made any predictions yet.</p>
            {% endfor %}
        {% endif %}
    </section>
    """

    return page(
        "League",
        content,
        league=league,
        total_members=total_members,
        leaderboard=leaderboard,
        my_predictions=my_predictions,
        invite_link=invite_link,
        tab=tab,
        page_number=page_number,
        offset=offset
    )

@app.route("/settings")
@login_required
def settings():
    content = """
    <section class="panel">
        <h2>⚙️ Settings</h2>
        <p>Manage your Football Hub account.</p>

        <div class="result">
            <b>Profile</b>
            <a class="btn" href="{{ url_for('profile') }}">Open</a>
        </div>

        <div class="result">
            <b>Account</b>
            <a class="btn" href="{{ url_for('profile') }}">Open</a>
        </div>

        <div class="result">
            <b>Logout</b>
            <a class="btn secondary" href="{{ url_for('logout') }}">Logout</a>
        </div>
    </section>
    """
    return page("Settings", content)

@app.route("/profile")
@login_required
def profile():
    with get_db() as db:
        user = db.execute("SELECT username,email,role FROM users WHERE id=%s",
                          (session["user_id"],)).fetchone()
        followed = db.execute("SELECT team_name FROM follows WHERE user_id=%s ORDER BY team_name",
                              (session["user_id"],)).fetchall()
        score = db.execute("SELECT COALESCE(SUM(points),0) FROM predictions WHERE user_id=%s",
                           (session["user_id"],)).fetchone()[0]
        count = db.execute("SELECT COUNT(*) FROM predictions WHERE user_id=%s",
                           (session["user_id"],)).fetchone()[0]
    content = """
    <section class="panel"><h2>My Football Hub profile</h2>
     <h3>{{ user.username }}</h3><p>{{ user.email }}</p><span class="tag">{{ user.role }}</span>
     <div class="grid"><div><h3>{{ score }}</h3><p class="small">Fantasy points</p></div>
     <div><h3>{{ count }}</h3><p class="small">Predictions made</p></div></div>
     <h3>Followed clubs</h3>{% for t in followed %}<span class="tag">{{ t.team_name }}</span> {% else %}
     <p class="small">No clubs followed yet.</p>{% endfor %}
    </section>
    """
    return page("My profile", content, user=user, followed=followed,
                score=score, count=count)


@app.route("/admin", methods=["GET", "POST"])
@admin_required
def admin():
    if request.method == "POST":
        title = request.form.get("title", "").strip()
        body = request.form.get("body", "").strip()
        if title and body:
            with get_db() as db:
                db.execute("INSERT INTO news(title,body) VALUES(%s,%s)", (title[:140], body[:5000]))
            flash("News article published.", "success")
        else:
            flash("Enter both a title and news text.", "error")
        return redirect(url_for("admin"))
    with get_db() as db:
        news = db.execute("SELECT * FROM news ORDER BY id DESC").fetchall()
        users = db.execute("SELECT username,email,role FROM users ORDER BY id DESC").fetchall()
        matches = db.execute("SELECT * FROM matches ORDER BY id DESC").fetchall()
    content = """
    <section class="panel"><h2>⚙️ Admin dashboard</h2>
    <p>Manage Football Hub news and review registered users.</p>
    <form method="post"><label>News headline</label><input name="title" maxlength="140" required>
     <label>News article</label><textarea name="body" required></textarea><button type="submit">Publish news</button>
    </form></section>
    <div class="grid">
     <section class="panel"><h2>Registered users</h2>
      {% for u in users %}<div class="result"><span>{{ u.username }}<br><span class="small">{{ u.email }}</span></span><span class="tag">{{ u.role }}</span></div>
      {% else %}<p class="small">No users yet.</p>{% endfor %}
     </section>
     <section class="panel"><h2>Published news</h2>
      {% for n in news %}<div class="result"><span>{{ n.title }}</span>
       <form method="post" action="{{ url_for('delete_news', news_id=n.id) }}"><button class="secondary">Delete</button></form></div>
      {% else %}<p class="small">No articles yet.</p>{% endfor %}
     </section>
    </div>
    <section class="panel"><h2>Legacy manual match results</h2>
     {% for m in matches %}<div class="result"><span>{{ m.home_team }} {{ m.home_score }} - {{ m.away_score }} {{ m.away_team }}</span>
      <form method="post" action="{{ url_for('delete_match', match_id=m.id) }}"><button class="secondary">Delete</button></form></div>
     {% else %}<p class="small">No manual results saved.</p>{% endfor %}
    </section>
    """
    return page("Admin", content, news=news, users=users, matches=matches)


@app.route("/admin/news/delete/<int:news_id>", methods=["POST"])
@admin_required
def delete_news(news_id):
    with get_db() as db:
        db.execute("DELETE FROM news WHERE id=%s", (news_id,))
    flash("News article deleted.", "success")
    return redirect(url_for("admin"))


@app.route("/register", methods=["GET", "POST"])
def register():
    if request.method == "POST":
        username = request.form.get("username", "").strip()
        email = request.form.get("email", "").strip().lower()
        password = request.form.get("password", "")
        if len(username) < 3 or len(password) < 8 or "@" not in email:
            flash("Use a username of 3+ characters, a valid email and password of 8+ characters.", "error")
        else:
            try:
                with get_db() as db:
                    db.execute(
                        "INSERT INTO users (username,email,password_hash,role) VALUES (%s,%s,%s,'viewer')",
                        (username, email, generate_password_hash(password))
                    )
                flash("Account created. You can now log in.", "success")
                return redirect(url_for("login"))
            except psycopg2.IntegrityError:
                flash("That username or email is already registered.", "error")
    content = """
    <section class="panel auth"><h2>Create your account</h2>
    <form method="post"><label>Username</label><input name="username" required minlength="3" maxlength="30">
    <label>Email address</label><input type="email" name="email" required>
    <label>Password (at least 8 characters)</label><input type="password" name="password" required minlength="8">
    <button type="submit">Sign up</button></form>
    <p class="small">Create an account to make predictions and follow clubs.</p>
    <p>Already registered? <a href="{{ url_for('login') }}">Log in</a></p></section>
    """
    return page("Sign up", content)


@app.route("/login", methods=["GET", "POST"])
def login():
    if request.method == "POST":
        username = request.form.get("username", "").strip()
        password = request.form.get("password", "")
        with get_db() as db:
            user = db.execute("SELECT * FROM users WHERE username=%s", (username,)).fetchone()
        if user and check_password_hash(user["password_hash"], password):
            session.clear()
            session.permanent = True
            session["user_id"] = user["id"]
            session["username"] = user["username"]
            session["role"] = user["role"]
            flash(f"Welcome back, {user['username']}!", "success")
            return redirect(url_for("home"))
        flash("Incorrect username or password.", "error")
    content = """
    <section class="panel auth"><h2>Welcome back</h2>
    <form method="post"><label>Username</label><input name="username" required>
    <label>Password</label><input type="password" name="password" required>
    <button type="submit">Log in</button></form>
    <p>New here? <a href="{{ url_for('register') }}">Create an account</a></p></section>
    """
    return page("Login", content)


@app.route("/logout")
def logout():
    session.clear()
    flash("You have logged out.", "success")
    return redirect(url_for("home"))


@app.route("/delete/<int:match_id>", methods=["POST"])
@admin_required
def delete_match(match_id):
    with get_db() as db:
        db.execute("DELETE FROM matches WHERE id=%s", (match_id,))
    flash("Manual match result deleted.", "success")
    return redirect(url_for("admin"))


@app.errorhandler(403)
def forbidden(_error):
    return page("Access denied", """
    <section class="panel"><h2>403 — Admin only</h2>
    <p>Your account can use Football Hub, but only the administrator can manage news and users.</p>
    <a class="btn" href="/">Back to home</a></section>
    """), 403


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 10000)))
