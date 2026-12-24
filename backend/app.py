"""Master Agent Cloud Backend for Render + Neon PostgreSQL + Vercel + Studio Worker."""

import hmac
import json
import os
import re
import threading
import time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

import psycopg
from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from psycopg.rows import dict_row

PKT = timezone(timedelta(hours=5), 'PKT')
ORDERS_URL = 'https://madara-backend-proxy-rfee.onrender.com/orders'
REEL_LINK_RE = re.compile(r'https://(?:www\.|m\.)?instagram\.com/reels?/([\w-]+)(?=[/?#\s]|$)', re.I)

DATABASE_URL = os.environ['DATABASE_URL'].replace('postgres://', 'postgresql://', 1)
PANEL_PASSWORD = os.environ['PANEL_PASSWORD']
WORKER_TOKEN = os.environ['WORKER_TOKEN']


def get_conn():
    return psycopg.connect(DATABASE_URL, row_factory=dict_row, autocommit=True)


def init_db():
    with get_conn() as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS campaigns (
                shortcode TEXT PRIMARY KEY,
                url TEXT NOT NULL,
                rate_bps INTEGER NOT NULL DEFAULT 100,
                order_id TEXT,
                done_legs INTEGER,
                total_legs INTEGER,
                status TEXT NOT NULL DEFAULT 'waiting_madara',
                baseline_views INTEGER,
                previous_views INTEGER,
                latest_views INTEGER,
                video_likes INTEGER,
                video_comments INTEGER,
                pk TEXT,
                owner TEXT,
                reader_id TEXT,
                last_checked_at DOUBLE PRECISION,
                next_check_at DOUBLE PRECISION DEFAULT 0,
                finishing BOOLEAN NOT NULL DEFAULT FALSE,
                final_checks_left INTEGER NOT NULL DEFAULT 0,
                final_checks_total INTEGER NOT NULL DEFAULT 2,
                last_error TEXT NOT NULL DEFAULT '',
                created_at DOUBLE PRECISION NOT NULL
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS studio_tasks (
                id BIGSERIAL PRIMARY KEY,
                kind TEXT NOT NULL,
                priority INTEGER NOT NULL DEFAULT 0,
                shortcode TEXT NOT NULL,
                url TEXT NOT NULL,
                account_id TEXT NOT NULL DEFAULT '',
                account_name TEXT NOT NULL DEFAULT '',
                comment_id BIGINT,
                comment_text TEXT NOT NULL DEFAULT '',
                pk TEXT,
                owner TEXT,
                status TEXT NOT NULL DEFAULT 'pending',
                lease_until DOUBLE PRECISION,
                result_json TEXT,
                error TEXT NOT NULL DEFAULT '',
                created_at DOUBLE PRECISION NOT NULL
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS studio_accounts (
                idx INTEGER NOT NULL,
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                handle TEXT NOT NULL DEFAULT '',
                updated_at DOUBLE PRECISION NOT NULL
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS reel_likes (
                account_id TEXT NOT NULL,
                shortcode TEXT NOT NULL,
                status TEXT NOT NULL,
                PRIMARY KEY (account_id, shortcode)
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS reel_comments (
                id BIGSERIAL PRIMARY KEY,
                created_at DOUBLE PRECISION NOT NULL,
                shortcode TEXT NOT NULL,
                comment_text TEXT NOT NULL,
                trigger_views INTEGER NOT NULL DEFAULT 0,
                trigger_at DOUBLE PRECISION,
                preferred_account TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL DEFAULT 'pending',
                used_account TEXT NOT NULL DEFAULT '',
                posted_at DOUBLE PRECISION,
                error TEXT NOT NULL DEFAULT ''
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS activity_logs (
                id BIGSERIAL PRIMARY KEY,
                created_at DOUBLE PRECISION NOT NULL,
                shortcode TEXT NOT NULL,
                event TEXT NOT NULL,
                views INTEGER,
                video_likes INTEGER,
                video_comments INTEGER,
                details TEXT NOT NULL DEFAULT ''
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS account_history (
                id BIGSERIAL PRIMARY KEY,
                created_at DOUBLE PRECISION NOT NULL,
                shortcode TEXT NOT NULL,
                account_id TEXT NOT NULL,
                account_name TEXT NOT NULL,
                status TEXT NOT NULL,
                views INTEGER,
                video_likes INTEGER,
                video_comments INTEGER
            )
        """)
        defaults = {
            'running': '0',
            'delay_seconds': '25',
            'views_interval_seconds': '300',
            'excluded_accounts': '',
            'reader_account': '',
            'worker_last_seen': '0',
            'reader_cursor': '0',
        }
        for k, v in defaults.items():
            conn.execute(
                'INSERT INTO settings(key, value) VALUES (%s, %s) ON CONFLICT (key) DO NOTHING',
                (k, v),
            )


def get_settings(conn):
    rows = conn.execute('SELECT key, value FROM settings').fetchall()
    return {r['key']: r['value'] for r in rows}


def set_setting(conn, key, value):
    conn.execute(
        'INSERT INTO settings(key, value) VALUES (%s, %s) '
        'ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value',
        (key, str(value)),
    )


def log_activity(conn, shortcode, event, views=None, video_likes=None, video_comments=None, details=''):
    conn.execute("""
        INSERT INTO activity_logs (created_at, shortcode, event, views, video_likes, video_comments, details)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
    """, (time.time(), shortcode, event, views, video_likes, video_comments, details))


def log_account_action(conn, shortcode, account_id, account_name, status, views=None, video_likes=None, video_comments=None):
    conn.execute("""
        INSERT INTO account_history (created_at, shortcode, account_id, account_name, status, views, video_likes, video_comments)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
    """, (time.time(), shortcode, account_id, account_name, status, views, video_likes, video_comments))


def parse_excluded(text):
    return {p.strip().lstrip('@').lower() for p in (text or '').split(',') if p.strip()}


def is_excluded(acc, excluded_set):
    if not excluded_set:
        return False
    vals = [
        str(acc.get('id', '')).strip().lower(),
        str(acc.get('name', '')).strip().lstrip('@').lower(),
        str(acc.get('handle', '')).strip().lstrip('@').lower(),
    ]
    return any(v and v in excluded_set for v in vals)


def match_preferred(usable, pref):
    p = (pref or '').strip().lstrip('@').lower()
    if not p:
        return None
    if p.isdigit():
        idx = int(p)
        for a in usable:
            if a.get('idx') == idx:
                return a
        if 1 <= idx <= len(usable):
            return usable[idx - 1]
    for a in usable:
        if (a['id'].lower() == p
                or a['name'].strip().lstrip('@').lower() == p
                or a.get('handle', '').strip().lstrip('@').lower() == p):
            return a
    return None


def extract_shortcode(link):
    m = REEL_LINK_RE.search((link or '').strip())
    if not m:
        raise HTTPException(400, 'Enter a valid https://www.instagram.com/reel/... link')
    return m.group(1)


def fetch_madara_orders():
    req = Request(ORDERS_URL, headers={'User-Agent': 'MasterAgentCloud/1.0'})
    with urlopen(req, timeout=15) as resp:
        data = json.load(resp)
    if isinstance(data, list):
        return data
    if isinstance(data, dict):
        for k in ('value', 'orders', 'data', 'items'):
            if isinstance(data.get(k), list):
                return data[k]
        if 'link' in data and 'status' in data:
            return [data]
    raise ValueError('Unexpected Madara response')


def pick_reader_account(conn, accounts, cfg, campaign):
    if not accounts:
        return None
    pref = (cfg.get('reader_account') or '').strip().lstrip('@').lower()
    if pref:
        m = match_preferred(accounts, pref)
        if m:
            return m
    if campaign.get('reader_id'):
        for a in accounts:
            if a['id'] == campaign['reader_id']:
                return a
    cursor = int(cfg.get('reader_cursor') or 0)
    chosen = accounts[cursor % len(accounts)]
    set_setting(conn, 'reader_cursor', str((cursor + 1) % len(accounts)))
    return chosen


def due_comments_for(conn, shortcode, current_views):
    now = time.time()
    rows = conn.execute("""
        SELECT * FROM reel_comments
        WHERE shortcode = %s AND status = 'pending'
        ORDER BY trigger_views ASC, id ASC
    """, (shortcode,)).fetchall()
    due = []
    for r in rows:
        tv = r['trigger_views'] or 0
        ta = r['trigger_at']
        v_ok = (current_views >= tv) if current_views is not None else (tv == 0)
        t_ok = (ta is None) or (now >= ta)
        if v_ok and t_ok:
            due.append(r)
    return due


def schedule_actions_for_campaign(conn, cfg, camp):
    shortcode = camp['shortcode']
    url = camp['url']
    latest_views = camp['latest_views']
    baseline = camp['baseline_views']
    total_gained = max(0, (latest_views or 0) - (baseline or 0))
    rate_bps = camp['rate_bps'] or 100

    accounts = conn.execute('SELECT * FROM studio_accounts ORDER BY idx ASC').fetchall()
    if not accounts:
        return
    excluded = parse_excluded(cfg.get('excluded_accounts', ''))
    usable = [a for a in accounts if not is_excluded(a, excluded)]
    if not usable:
        return

    like_rows = conn.execute('SELECT account_id, status FROM reel_likes WHERE shortcode = %s', (shortcode,)).fetchall()
    attempted_ids = {r['account_id'] for r in like_rows}
    liked_ids_ordered = [r['account_id'] for r in like_rows if r['status'] == 'liked']
    liked_count = len(liked_ids_ordered)

    inflight_likes = conn.execute("""
        SELECT account_id, comment_id FROM studio_tasks
        WHERE shortcode = %s AND kind IN ('like', 'comment') AND status IN ('pending', 'running')
    """, (shortcode,)).fetchall()
    for row in inflight_likes:
        if row['account_id']:
            attempted_ids.add(row['account_id'])

    inflight_comment_ids = {r['comment_id'] for r in inflight_likes if r['comment_id'] is not None}

    target_likes = min(len(usable), (total_gained * rate_bps) // 10000)
    needed = max(0, target_likes - liked_count - len([r for r in inflight_likes if r['account_id']]))
    due_comms = [c for c in due_comments_for(conn, shortcode, latest_views) if c['id'] not in inflight_comment_ids]

    candidates = [a for a in usable if a['id'] not in attempted_ids]
    now = time.time()

    for acc in candidates[:needed]:
        attached_comment = None
        for c in list(due_comms):
            pref = c['preferred_account']
            if not pref or match_preferred([acc], pref):
                attached_comment = c
                due_comms.remove(c)
                break
        conn.execute("""
            INSERT INTO studio_tasks
                (kind, priority, shortcode, url, account_id, account_name, comment_id, comment_text, created_at)
            VALUES ('like', 0, %s, %s, %s, %s, %s, %s, %s)
        """, (
            shortcode, url, acc['id'], acc['name'],
            attached_comment['id'] if attached_comment else None,
            attached_comment['comment_text'] if attached_comment else '',
            now,
        ))

    used_comm_accs = {
        r['used_account'] for r in conn.execute(
            "SELECT used_account FROM reel_comments WHERE shortcode=%s AND status='posted' AND used_account!=''",
            (shortcode,),
        ).fetchall()
    }
    usable_by_id = {a['id']: a for a in usable}
    for c in due_comms:
        chosen = match_preferred(usable, c['preferred_account']) if c['preferred_account'] else None
        if chosen is None:
            for lid in reversed(liked_ids_ordered):
                cand = usable_by_id.get(lid)
                if cand and cand['name'] not in used_comm_accs:
                    chosen = cand
                    break
        if chosen is None:
            for a in usable:
                if a['name'] not in used_comm_accs:
                    chosen = a
                    break
        if chosen is None:
            chosen = usable[0]
        used_comm_accs.add(chosen['name'])
        conn.execute("""
            INSERT INTO studio_tasks
                (kind, priority, shortcode, url, account_id, account_name, comment_id, comment_text, created_at)
            VALUES ('comment', 0, %s, %s, %s, %s, %s, %s, %s)
        """, (shortcode, url, chosen['id'], chosen['name'], c['id'], c['comment_text'], now))


def coordinator_tick(state_mem):
    now = time.time()
    with get_conn() as conn:
        conn.execute("""
            UPDATE studio_tasks
            SET status = 'pending', lease_until = NULL
            WHERE status = 'running' AND lease_until IS NOT NULL AND lease_until <= %s
        """, (now,))

        cfg = get_settings(conn)
        if cfg.get('running') != '1':
            return

        interval = max(60, int(cfg.get('views_interval_seconds') or 300))

        active_camps = conn.execute(
            "SELECT * FROM campaigns WHERE status IN ('waiting_madara', 'active')"
        ).fetchall()
        if active_camps and now - state_mem['last_madara'] >= 20:
            state_mem['last_madara'] = now
            try:
                orders = fetch_madara_orders()
            except (HTTPError, URLError, ValueError, OSError):
                orders = None

            if orders is not None:
                for camp in active_camps:
                    sc = camp['shortcode']
                    oid = camp['order_id']
                    tracked = None
                    running_match = None
                    for o in orders:
                        if not isinstance(o, dict):
                            continue
                        m = REEL_LINK_RE.search(str(o.get('link') or ''))
                        if not m or m.group(1) != sc:
                            continue
                        if oid and o.get('id') == oid:
                            tracked = o
                        if str(o.get('status') or '').strip().lower() == 'running':
                            if not oid or o.get('id') == oid:
                                running_match = o
                                break

                    if camp['status'] == 'waiting_madara' and running_match:
                        done_l = running_match.get('doneLegs')
                        tot_l = running_match.get('totalLegs')
                        conn.execute("""
                            UPDATE campaigns
                            SET status='active', order_id=%s, done_legs=%s, total_legs=%s, next_check_at=0
                            WHERE shortcode=%s
                        """, (running_match.get('id'), done_l, tot_l, sc))
                        log_activity(conn, sc, 'Order Linked',
                                     details=f"Madara {running_match.get('id')} ({done_l}/{tot_l} legs)")
                    elif camp['status'] == 'active':
                        finished = False
                        done_l = camp['done_legs']
                        tot_l = camp['total_legs']
                        if running_match:
                            done_l = running_match.get('doneLegs')
                            tot_l = running_match.get('totalLegs')
                            if isinstance(done_l, int) and isinstance(tot_l, int) and done_l >= tot_l:
                                finished = True
                        elif oid:
                            if tracked is None:
                                finished = True
                            else:
                                st = str(tracked.get('status') or '').strip().lower()
                                done_l = tracked.get('doneLegs')
                                tot_l = tracked.get('totalLegs')
                                finished = st != 'running' or (
                                    isinstance(done_l, int) and isinstance(tot_l, int) and done_l >= tot_l
                                )
                        if finished:
                            final_tot = max(2, round(600 / interval))
                            conn.execute("""
                                UPDATE campaigns
                                SET status='finishing', finishing=TRUE, done_legs=%s, total_legs=%s,
                                    final_checks_left=%s, final_checks_total=%s
                                WHERE shortcode=%s
                            """, (done_l, tot_l, final_tot, final_tot, sc))
                            log_activity(conn, sc, 'Order Finishing', camp['latest_views'],
                                         camp['video_likes'], camp['video_comments'],
                                         f'Madara {oid} finished; checking views for 10m ({final_tot} checks)')
                        else:
                            conn.execute(
                                'UPDATE campaigns SET done_legs=%s, total_legs=%s WHERE shortcode=%s',
                                (done_l, tot_l, sc),
                            )

        accounts = conn.execute('SELECT * FROM studio_accounts ORDER BY idx ASC').fetchall()
        if accounts:
            camps = conn.execute("SELECT * FROM campaigns WHERE status IN ('active', 'finishing')").fetchall()
            for camp in camps:
                if now < (camp['next_check_at'] or 0):
                    continue
                pending = conn.execute("""
                    SELECT 1 FROM studio_tasks
                    WHERE shortcode=%s AND kind='views' AND status IN ('pending', 'running') LIMIT 1
                """, (camp['shortcode'],)).fetchone()
                if pending:
                    continue
                reader = pick_reader_account(conn, accounts, cfg, camp)
                if not reader:
                    continue
                conn.execute("""
                    INSERT INTO studio_tasks
                        (kind, priority, shortcode, url, account_id, account_name, pk, owner, created_at)
                    VALUES ('views', 0, %s, %s, %s, %s, %s, %s, %s)
                """, (camp['shortcode'], camp['url'], reader['id'], reader['name'],
                      camp['pk'], camp['owner'], now))
                conn.execute(
                    'UPDATE campaigns SET reader_id=%s, next_check_at=%s WHERE shortcode=%s',
                    (reader['id'], now + interval, camp['shortcode']),
                )


def bg_loop(stop_event):
    state_mem = {'last_madara': 0.0}
    while not stop_event.wait(4):
        try:
            coordinator_tick(state_mem)
        except Exception as exc:
            print(f'Coordinator tick error: {exc}', flush=True)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    init_db()
    stop_event = threading.Event()
    t = threading.Thread(target=bg_loop, args=(stop_event,), daemon=True)
    t.start()
    try:
        yield
    finally:
        stop_event.set()


app = FastAPI(title='Master Agent Cloud', lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=['*'],
    allow_methods=['*'],
    allow_headers=['*'],
)


def require_panel(authorization: str = Header(default='')):
    token = authorization.removeprefix('Bearer ').strip()
    if not token or not hmac.compare_digest(token, PANEL_PASSWORD):
        raise HTTPException(401, 'Invalid panel password')


def require_worker(authorization: str = Header(default='')):
    token = authorization.removeprefix('Bearer ').strip()
    if not token or not hmac.compare_digest(token, WORKER_TOKEN):
        raise HTTPException(401, 'Invalid worker token')


@app.head('/health', include_in_schema=False)
@app.get('/health')
def health():
    with get_conn() as conn:
        cfg = get_settings(conn)
        last_seen = float(cfg.get('worker_last_seen') or 0)
        return {
            'ok': True,
            'running': cfg.get('running') == '1',
            'worker_online': (time.time() - last_seen) < 25,
        }


@app.get('/api/overview', dependencies=[Depends(require_panel)])
def api_overview():
    with get_conn() as conn:
        cfg = get_settings(conn)
        last_seen = float(cfg.get('worker_last_seen') or 0)
        jobs = conn.execute('SELECT * FROM campaigns ORDER BY created_at DESC').fetchall()
        logs = conn.execute('SELECT * FROM activity_logs ORDER BY id DESC LIMIT 400').fetchall()
        history = conn.execute('SELECT * FROM account_history ORDER BY id DESC LIMIT 400').fetchall()
        accounts = conn.execute('SELECT * FROM studio_accounts ORDER BY idx ASC').fetchall()
        excluded = parse_excluded(cfg.get('excluded_accounts', ''))
        acc_list = [
            {**a, 'role': 'Main (Skipped)' if is_excluded(a, excluded) else 'Ready'}
            for a in accounts
        ]
        return {
            'running': cfg.get('running') == '1',
            'worker_online': (time.time() - last_seen) < 25,
            'worker_last_seen': last_seen,
            'settings': {
                'delay_seconds': cfg.get('delay_seconds', '25'),
                'views_interval_seconds': cfg.get('views_interval_seconds', '300'),
                'excluded_accounts': cfg.get('excluded_accounts', ''),
                'reader_account': cfg.get('reader_account', ''),
            },
            'jobs': jobs,
            'logs': logs,
            'history': history,
            'accounts': acc_list,
        }


@app.post('/api/toggle-run', dependencies=[Depends(require_panel)])
def api_toggle_run(body: dict):
    val = '1' if body.get('running') else '0'
    with get_conn() as conn:
        set_setting(conn, 'running', val)
    return {'running': val == '1'}


@app.post('/api/settings', dependencies=[Depends(require_panel)])
def api_save_settings(body: dict):
    with get_conn() as conn:
        if 'delay_seconds' in body:
            set_setting(conn, 'delay_seconds', str(max(0, int(body['delay_seconds']))))
        if 'views_interval_seconds' in body:
            set_setting(conn, 'views_interval_seconds', str(max(60, int(body['views_interval_seconds']))))
        if 'excluded_accounts' in body:
            set_setting(conn, 'excluded_accounts', str(body['excluded_accounts']).strip())
        if 'reader_account' in body:
            set_setting(conn, 'reader_account', str(body['reader_account']).strip())
    return {'ok': True}


@app.post('/api/submit-reel', dependencies=[Depends(require_panel)])
def api_submit_reel(body: dict):
    shortcode = extract_shortcode(body.get('url', ''))
    rate_bps = int(body.get('rate_bps', 100))
    if not 10 <= rate_bps <= 1000:
        raise HTTPException(400, 'rate_bps must be between 10 and 1000')
    reel_url = f'https://www.instagram.com/reel/{shortcode}/'
    with get_conn() as conn:
        existing = conn.execute(
            "SELECT shortcode FROM campaigns WHERE shortcode=%s AND status IN ('waiting_madara','active','finishing')",
            (shortcode,),
        ).fetchone()
        if existing:
            raise HTTPException(400, f'{shortcode} is already active in Jobs.')
        conn.execute("""
            INSERT INTO campaigns (shortcode, url, rate_bps, status, next_check_at, created_at)
            VALUES (%s, %s, %s, 'waiting_madara', 0, %s)
            ON CONFLICT (shortcode) DO UPDATE SET
                url=EXCLUDED.url, rate_bps=EXCLUDED.rate_bps, order_id=NULL, done_legs=NULL,
                total_legs=NULL, status='waiting_madara', baseline_views=NULL, previous_views=NULL,
                latest_views=NULL, finishing=FALSE, final_checks_left=0, last_error='',
                next_check_at=0, created_at=EXCLUDED.created_at
        """, (shortcode, reel_url, rate_bps, time.time()))
    return {'ok': True, 'shortcode': shortcode}


@app.post('/api/delete-job', dependencies=[Depends(require_panel)])
def api_delete_job(body: dict):
    sc = str(body.get('shortcode') or '').strip()
    with get_conn() as conn:
        conn.execute('DELETE FROM campaigns WHERE shortcode=%s', (sc,))
        conn.execute("DELETE FROM studio_tasks WHERE shortcode=%s AND status IN ('pending','running')", (sc,))
    return {'ok': True}


@app.post('/api/clear-logs', dependencies=[Depends(require_panel)])
def api_clear_logs(body: dict):
    sc = str(body.get('shortcode') or '').strip()
    with get_conn() as conn:
        if sc and sc != 'All Reels':
            conn.execute('DELETE FROM activity_logs WHERE shortcode=%s', (sc,))
        else:
            conn.execute('DELETE FROM activity_logs')
    return {'ok': True}


@app.post('/api/clear-account-history', dependencies=[Depends(require_panel)])
def api_clear_ah(body: dict):
    sc = str(body.get('shortcode') or '').strip()
    with get_conn() as conn:
        if sc and sc != 'All Reels':
            conn.execute('DELETE FROM account_history WHERE shortcode=%s', (sc,))
        else:
            conn.execute('DELETE FROM account_history')
    return {'ok': True}


@app.get('/api/comments', dependencies=[Depends(require_panel)])
def api_get_comments(shortcode: str):
    with get_conn() as conn:
        rows = conn.execute(
            'SELECT * FROM reel_comments WHERE shortcode=%s ORDER BY trigger_views ASC, id ASC',
            (shortcode,),
        ).fetchall()
    return {'comments': rows}


@app.post('/api/add-comments', dependencies=[Depends(require_panel)])
def api_add_comments(body: dict):
    sc = extract_shortcode(body.get('url', '')) if 'instagram.com' in str(body.get('url', '')) else str(body.get('shortcode', '')).strip()
    items = body.get('comments') or []
    if not sc or not items:
        raise HTTPException(400, 'shortcode and comments required')
    now = time.time()
    with get_conn() as conn:
        for it in items:
            txt = str(it.get('comment_text') or '').strip()
            if not txt:
                continue
            trig_at = it.get('trigger_at')
            conn.execute("""
                INSERT INTO reel_comments (created_at, shortcode, comment_text, trigger_views, trigger_at, preferred_account)
                VALUES (%s, %s, %s, %s, %s, %s)
            """, (now, sc, txt, max(0, int(it.get('trigger_views') or 0)),
                  float(trig_at) if trig_at is not None else None,
                  str(it.get('preferred_account') or '').strip()))
    return {'ok': True}


@app.post('/api/delete-comment', dependencies=[Depends(require_panel)])
def api_delete_comment(body: dict):
    with get_conn() as conn:
        conn.execute('DELETE FROM reel_comments WHERE id=%s', (int(body['id']),))
    return {'ok': True}


@app.post('/api/test-views', dependencies=[Depends(require_panel)])
def api_test_views(body: dict):
    sc = extract_shortcode(body.get('url', ''))
    url = f'https://www.instagram.com/reel/{sc}/'
    with get_conn() as conn:
        cfg = get_settings(conn)
        if time.time() - float(cfg.get('worker_last_seen') or 0) > 25:
            raise HTTPException(503, 'Brother laptop Studio Worker is offline right now.')
        accounts = conn.execute('SELECT * FROM studio_accounts ORDER BY idx ASC').fetchall()
        if not accounts:
            raise HTTPException(503, 'No Instagram Studio accounts synced yet.')
        reader = pick_reader_account(conn, accounts, cfg, {})
        row = conn.execute("""
            INSERT INTO studio_tasks (kind, priority, shortcode, url, account_id, account_name, created_at)
            VALUES ('views', 10, %s, %s, %s, %s, %s) RETURNING id
        """, (sc, url, reader['id'], reader['name'], time.time())).fetchone()
    return {'task_id': row['id'], 'shortcode': sc}


@app.post('/api/test-comment', dependencies=[Depends(require_panel)])
def api_test_comment(body: dict):
    sc = extract_shortcode(body.get('url', ''))
    url = f'https://www.instagram.com/reel/{sc}/'
    text = str(body.get('text') or '').strip()
    if not text:
        raise HTTPException(400, 'Comment text is required')
    pref = str(body.get('preferred_account') or '').strip()
    with get_conn() as conn:
        accounts = conn.execute('SELECT * FROM studio_accounts ORDER BY idx ASC').fetchall()
        if not accounts:
            raise HTTPException(503, 'No Instagram Studio accounts synced yet.')
        chosen = match_preferred(accounts, pref) if pref else accounts[0]
        if chosen is None:
            raise HTTPException(400, f'Account "{pref}" not found.')
        row = conn.execute("""
            INSERT INTO studio_tasks (kind, priority, shortcode, url, account_id, account_name, comment_text, created_at)
            VALUES ('test_comment', 10, %s, %s, %s, %s, %s, %s) RETURNING id
        """, (sc, url, chosen['id'], chosen['name'], text, time.time())).fetchone()
    return {'task_id': row['id']}


@app.post('/api/test-save', dependencies=[Depends(require_panel)])
def api_test_save(body: dict):
    sc = extract_shortcode(body.get('url', ''))
    url = f'https://www.instagram.com/reel/{sc}/'
    with get_conn() as conn:
        accounts = conn.execute('SELECT * FROM studio_accounts ORDER BY idx ASC').fetchall()
        if not accounts:
            raise HTTPException(503, 'No accounts synced.')
        row = conn.execute("""
            INSERT INTO studio_tasks (kind, priority, shortcode, url, account_id, account_name, created_at)
            VALUES ('save', 10, %s, %s, %s, %s, %s) RETURNING id
        """, (sc, url, accounts[0]['id'], accounts[0]['name'], time.time())).fetchone()
    return {'task_id': row['id']}


@app.post('/api/test-share', dependencies=[Depends(require_panel)])
def api_test_share(body: dict):
    sc = extract_shortcode(body.get('url', ''))
    url = f'https://www.instagram.com/reel/{sc}/'
    with get_conn() as conn:
        accounts = conn.execute('SELECT * FROM studio_accounts ORDER BY idx ASC').fetchall()
        if not accounts:
            raise HTTPException(503, 'No accounts synced.')
        row = conn.execute("""
            INSERT INTO studio_tasks (kind, priority, shortcode, url, account_id, account_name, created_at)
            VALUES ('share', 10, %s, %s, %s, %s, %s) RETURNING id
        """, (sc, url, accounts[0]['id'], accounts[0]['name'], time.time())).fetchone()
    return {'task_id': row['id']}


@app.post('/api/test-repost', dependencies=[Depends(require_panel)])
def api_test_repost(body: dict):
    sc = extract_shortcode(body.get('url', ''))
    url = f'https://www.instagram.com/reel/{sc}/'
    with get_conn() as conn:
        accounts = conn.execute('SELECT * FROM studio_accounts ORDER BY idx ASC').fetchall()
        if not accounts:
            raise HTTPException(503, 'No accounts synced.')
        row = conn.execute("""
            INSERT INTO studio_tasks (kind, priority, shortcode, url, account_id, account_name, created_at)
            VALUES ('repost', 10, %s, %s, %s, %s, %s) RETURNING id
        """, (sc, url, accounts[0]['id'], accounts[0]['name'], time.time())).fetchone()
    return {'task_id': row['id']}


@app.get('/api/task/{task_id}', dependencies=[Depends(require_panel)])
def api_task_status(task_id: int):
    with get_conn() as conn:
        row = conn.execute('SELECT * FROM studio_tasks WHERE id=%s', (task_id,)).fetchone()
    if not row:
        raise HTTPException(404, 'Task not found')
    return {
        'status': row['status'],
        'result': json.loads(row['result_json']) if row['result_json'] else None,
        'error': row['error'],
    }


@app.post('/worker/heartbeat', dependencies=[Depends(require_worker)])
def worker_heartbeat(body: dict):
    with get_conn() as conn:
        now = time.time()
        set_setting(conn, 'worker_last_seen', str(now))
        accounts = body.get('accounts')
        if isinstance(accounts, list) and accounts:
            with conn.transaction():
                conn.execute('SELECT pg_advisory_xact_lock(74109321)')
                conn.execute('DELETE FROM studio_accounts')
                for acc in accounts:
                    conn.execute("""
                        INSERT INTO studio_accounts (idx, id, name, handle, updated_at)
                        VALUES (%s, %s, %s, %s, %s)
                    """, (int(acc.get('index') or 0), acc['id'], acc.get('name', ''), acc.get('handle', ''), now))
        cfg = get_settings(conn)
    return {'ok': True, 'delay_seconds': int(cfg.get('delay_seconds') or 25)}


@app.post('/worker/claim', dependencies=[Depends(require_worker)])
def worker_claim():
    with get_conn() as conn:
        now = time.time()
        set_setting(conn, 'worker_last_seen', str(now))
        cfg = get_settings(conn)
        row = conn.execute("""
            SELECT * FROM studio_tasks
            WHERE status = 'pending'
            ORDER BY priority DESC, id ASC
            LIMIT 1
        """).fetchone()
        if not row:
            return {'task': None, 'delay_seconds': int(cfg.get('delay_seconds') or 25)}
        conn.execute(
            "UPDATE studio_tasks SET status='running', lease_until=%s WHERE id=%s",
            (now + 240, row['id']),
        )
        return {'task': dict(row), 'delay_seconds': int(cfg.get('delay_seconds') or 25)}


@app.post('/worker/complete', dependencies=[Depends(require_worker)])
def worker_complete(body: dict):
    task_id = int(body['id'])
    ok = bool(body.get('ok'))
    res = body.get('result') or {}
    err = str(body.get('error') or '')

    with get_conn() as conn:
        task = conn.execute('SELECT * FROM studio_tasks WHERE id=%s', (task_id,)).fetchone()
        if not task:
            return {'ok': True}
        sc = task['shortcode']
        kind = task['kind']

        if not ok:
            conn.execute(
                "UPDATE studio_tasks SET status='failed', error=%s WHERE id=%s",
                (err, task_id),
            )
            if kind == 'views':
                conn.execute('UPDATE campaigns SET last_error=%s WHERE shortcode=%s', (err, sc))
            elif kind == 'like':
                if not any(k in err.lower() for k in ('timed out', 'unreachable', 'err_')):
                    conn.execute(
                        'INSERT INTO reel_likes(account_id, shortcode, status) VALUES (%s,%s,%s) ON CONFLICT DO NOTHING',
                        (task['account_id'], sc, f'error: {err[:100]}'),
                    )
                    log_account_action(conn, sc, task['account_id'], task['account_name'], f'error: {err[:80]}')
            return {'ok': True}

        conn.execute(
            "UPDATE studio_tasks SET status='done', result_json=%s WHERE id=%s",
            (json.dumps(res), task_id),
        )
        if kind in ('test_views', 'test_comment', 'test_save', 'test_share', 'test_repost'):
            return {'ok': True}

        if kind == 'views':
            views = res.get('views')
            likes = res.get('likeCount')
            comments = res.get('commentCount')
            pk = res.get('pk')
            owner = res.get('owner')
            camp = conn.execute('SELECT * FROM campaigns WHERE shortcode=%s', (sc,)).fetchone()
            if not camp or type(views) is not int:
                return {'ok': True}

            baseline = camp['baseline_views']
            prev = camp['latest_views'] if camp['latest_views'] is not None else baseline
            is_first = baseline is None
            if is_first:
                baseline = views
                prev = views
            delta = views - (prev or 0)
            gained = max(0, views - baseline)

            if camp['finishing']:
                left = max(0, (camp['final_checks_left'] or 1) - 1)
                tot_f = camp['final_checks_total'] or 2
                step_num = max(1, tot_f - left)
                done_now = left <= 0
                ev = 'Order Completed' if done_now else ('Views Increased' if delta > 0 else 'Post-Order Check')
                det = f'Post-order {step_num}/{tot_f} (+{delta:,}, total +{gained:,})' if delta > 0 else f'Post-order {step_num}/{tot_f} (total +{gained:,})'
                log_activity(conn, sc, ev, views, likes, comments, det)
                conn.execute("""
                    UPDATE campaigns
                    SET baseline_views=%s, previous_views=%s, latest_views=%s, video_likes=%s,
                        video_comments=%s, pk=COALESCE(%s, pk), owner=COALESCE(%s, owner),
                        last_checked_at=%s, final_checks_left=%s, last_error=''
                    WHERE shortcode=%s
                """, (baseline, prev, views, likes, comments, pk, owner, time.time(), left, sc))
                updated = conn.execute('SELECT * FROM campaigns WHERE shortcode=%s', (sc,)).fetchone()
                schedule_actions_for_campaign(conn, get_settings(conn), updated)
                if done_now:
                    conn.execute('DELETE FROM campaigns WHERE shortcode=%s', (sc,))
            else:
                if is_first:
                    log_activity(conn, sc, 'Baseline', views, likes, comments, 'Starting baseline recorded')
                else:
                    ev = 'Views Increased' if delta > 0 else 'View Check'
                    det = f'+{delta:,} views (total +{gained:,})' if delta > 0 else f'No new views (total +{gained:,})'
                    log_activity(conn, sc, ev, views, likes, comments, det)
                conn.execute("""
                    UPDATE campaigns
                    SET baseline_views=%s, previous_views=%s, latest_views=%s, video_likes=%s,
                        video_comments=%s, pk=COALESCE(%s, pk), owner=COALESCE(%s, owner),
                        last_checked_at=%s, last_error=''
                    WHERE shortcode=%s
                """, (baseline, prev, views, likes, comments, pk, owner, time.time(), sc))
                updated = conn.execute('SELECT * FROM campaigns WHERE shortcode=%s', (sc,)).fetchone()
                schedule_actions_for_campaign(conn, get_settings(conn), updated)

        elif kind == 'like':
            st = res.get('status', 'liked')
            v_likes = res.get('likeCount')
            v_comms = res.get('commentCount')
            camp = conn.execute('SELECT latest_views FROM campaigns WHERE shortcode=%s', (sc,)).fetchone()
            cur_views = camp['latest_views'] if camp else None

            conn.execute("""
                INSERT INTO reel_likes(account_id, shortcode, status) VALUES (%s, %s, %s)
                ON CONFLICT (account_id, shortcode) DO UPDATE SET status=EXCLUDED.status
            """, (task['account_id'], sc, st))
            log_account_action(conn, sc, task['account_id'], task['account_name'], st, cur_views, v_likes, v_comms)

            if st == 'liked':
                w_sec = res.get('watchSeconds')
                v_dur = res.get('videoDuration')
                w_pc = res.get('watchPiece')
                w_tot = res.get('watchPieces')
                wnote = f' | watched {w_sec}s/{v_dur}s (piece {w_pc}/{w_tot})' if w_sec is not None else ''
                log_activity(conn, sc, 'Like Sent', cur_views, v_likes, v_comms, f"{task['account_name']} -> liked{wnote}")
            elif st == 'dropped':
                log_activity(conn, sc, 'Like Filtered', cur_views, v_likes, v_comms,
                             f"{task['account_name']} dropped by Instagram")

            if res.get('commentStatus') == 'commented' and task['comment_id']:
                conn.execute(
                    "UPDATE reel_comments SET status='posted', used_account=%s, posted_at=%s WHERE id=%s",
                    (task['account_name'], time.time(), task['comment_id']),
                )
                log_account_action(conn, sc, task['account_id'], task['account_name'], 'commented', cur_views, v_likes, v_comms)
                log_activity(conn, sc, 'Comment Posted', cur_views, v_likes, v_comms,
                             f"{task['account_name']}: \"{task['comment_text'][:60]}\"")
            elif res.get('commentError') and task['comment_id']:
                conn.execute(
                    "UPDATE reel_comments SET status='failed', used_account=%s, error=%s WHERE id=%s",
                    (task['account_name'], str(res['commentError'])[:180], task['comment_id']),
                )

            camp_full = conn.execute('SELECT * FROM campaigns WHERE shortcode=%s', (sc,)).fetchone()
            if camp_full:
                schedule_actions_for_campaign(conn, get_settings(conn), camp_full)

        elif kind == 'comment':
            v_likes = res.get('likeCount')
            v_comms = res.get('commentCount')
            camp = conn.execute('SELECT latest_views FROM campaigns WHERE shortcode=%s', (sc,)).fetchone()
            cur_views = camp['latest_views'] if camp else None
            if task['comment_id']:
                conn.execute(
                    "UPDATE reel_comments SET status='posted', used_account=%s, posted_at=%s WHERE id=%s",
                    (task['account_name'], time.time(), task['comment_id']),
                )
            log_account_action(conn, sc, task['account_id'], task['account_name'], 'commented', cur_views, v_likes, v_comms)
            log_activity(conn, sc, 'Comment Posted', cur_views, v_likes, v_comms,
                         f"{task['account_name']}: \"{task['comment_text'][:60]}\"")

        elif kind in ('save', 'share', 'repost'):
            v_likes = res.get('likeCount')
            v_comms = res.get('commentCount')
            camp = conn.execute('SELECT latest_views FROM campaigns WHERE shortcode=%s', (sc,)).fetchone()
            cur_views = camp['latest_views'] if camp else None
            log_account_action(conn, sc, task['account_id'], task['account_name'], kind + '_done', cur_views, v_likes, v_comms)
            log_activity(conn, sc, kind.capitalize() + ' Done', cur_views, v_likes, v_comms,
                         f"{task['account_name']} performed {kind}")

    return {'ok': True}


if __name__ == '__main__':
    import uvicorn
    port = int(os.environ.get('PORT', 8000))
    uvicorn.run('app:app', host='0.0.0.0', port=port)
