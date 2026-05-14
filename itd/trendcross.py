"""
TrendCross — кросспостинг в Telegram + тренд-детектор
Версия для Railway
"""

import asyncio
import json
import os
import sqlite3
import re
import sys
from collections import Counter
from datetime import datetime, timedelta, timezone
from typing import Optional

import httpx
from pyrogram import Client

# ============================================================
# КОНФИГУРАЦИЯ (Railway задаёт переменные окружения)
# ============================================================
BASE_URL = "https://xn--d1ah4a.com"
API_BASE = f"{BASE_URL}/api"
DB_PATH = "itd_posts.db"

# Переменные окружения
ITD_TOKEN = os.environ.get("ITD_TOKEN", "")
TELEGRAM_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHANNEL_ID = os.environ.get("TELEGRAM_CHANNEL_ID", "")

# Сбор
COLLECT_INTERVAL = int(os.environ.get("COLLECT_INTERVAL", "60"))
POSTS_PER_REQUEST = 20
MAX_PAGES_PER_RUN = 2

# Кросспостинг
MIN_LIKES_FOR_POST = int(os.environ.get("MIN_LIKES_FOR_POST", "5"))
MIN_LIKES_HOT = int(os.environ.get("MIN_LIKES_HOT", "30"))
MAX_POSTS_PER_HOUR = int(os.environ.get("MAX_POSTS_PER_HOUR", "5"))

# Тренды
TREND_WINDOW_MINUTES = 60
TREND_THRESHOLD = 3.0
TREND_TOP_N = 10

STOP_WORDS = {
    "это", "как", "что", "нет", "или", "уже", "ещё", "все", "был", "была",
    "были", "быть", "есть", "для", "под", "над", "при", "без", "про",
    "через", "очень", "там", "тут", "так", "где", "кто", "когда", "почему",
    "зачем", "да", "но", "а", "и", "в", "на", "с", "по", "к", "из", "от",
    "о", "то", "не", "он", "она", "они", "мы", "вы", "ты", "я", "же", "бы",
    "ли", "ну", "вот", "весь", "этот", "эта", "эти", "мой", "твой", "свой",
    "наш", "ваш", "его", "её", "их", "который", "себя", "только", "просто",
    "вообще", "конечно", "наверно", "можно", "надо",
}

tg_app: Optional[Client] = None


def init_db():
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS posts (
            id TEXT PRIMARY KEY, content TEXT, author_id TEXT,
            author_username TEXT, author_display_name TEXT, author_avatar TEXT,
            author_verified INTEGER DEFAULT 0, author_has_nuksta INTEGER DEFAULT 0,
            likes_count INTEGER DEFAULT 0, comments_count INTEGER DEFAULT 0,
            reposts_count INTEGER DEFAULT 0, views_count INTEGER DEFAULT 0,
            is_repost INTEGER DEFAULT 0, original_post_id TEXT,
            original_post_json TEXT, has_attachments INTEGER DEFAULT 0,
            has_poll INTEGER DEFAULT 0, dominant_emoji TEXT,
            created_at TEXT, edited_at TEXT, raw_json TEXT,
            collected_at TEXT DEFAULT (datetime('now')), posted_to_tg INTEGER DEFAULT 0
        )
    """)
    cur.execute("""
        CREATE TABLE IF NOT EXISTS attachments (
            id TEXT PRIMARY KEY, post_id TEXT NOT NULL, type TEXT,
            url TEXT, width INTEGER, height INTEGER,
            mime_type TEXT, filename TEXT, size INTEGER,
            FOREIGN KEY (post_id) REFERENCES posts(id)
        )
    """)
    cur.execute("""
        CREATE TABLE IF NOT EXISTS hashtags (
            id INTEGER PRIMARY KEY AUTOINCREMENT, post_id TEXT NOT NULL,
            tag TEXT NOT NULL, FOREIGN KEY (post_id) REFERENCES posts(id)
        )
    """)
    cur.execute("""
        CREATE TABLE IF NOT EXISTS trend_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT, detected_at TEXT,
            word TEXT, count INTEGER, baseline REAL, ratio REAL
        )
    """)
    cur.execute("""
        CREATE TABLE IF NOT EXISTS tg_post_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT, post_id TEXT,
            posted_at TEXT, reason TEXT, FOREIGN KEY (post_id) REFERENCES posts(id)
        )
    """)
    cur.execute("PRAGMA table_info(posts)")
    existing = {row[1] for row in cur.fetchall()}
    for col, typ in [
        ("posted_to_tg", "INTEGER DEFAULT 0"), ("author_avatar", "TEXT"),
        ("author_verified", "INTEGER DEFAULT 0"), ("author_has_nuksta", "INTEGER DEFAULT 0"),
        ("original_post_json", "TEXT"), ("has_poll", "INTEGER DEFAULT 0"),
        ("dominant_emoji", "TEXT"),
    ]:
        if col not in existing:
            cur.execute(f"ALTER TABLE posts ADD COLUMN {col} {typ}")
    conn.commit()
    conn.close()
    print("[DB] Готово")


def save_posts(posts):
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()
    new = 0
    for p in posts:
        author = p.get("author", {})
        orig = p.get("originalPost")
        cur.execute(
            """INSERT OR IGNORE INTO posts
               (id,content,author_id,author_username,author_display_name,author_avatar,
                author_verified,author_has_nuksta,likes_count,comments_count,reposts_count,
                views_count,is_repost,original_post_id,original_post_json,has_attachments,
                has_poll,dominant_emoji,created_at,edited_at,raw_json)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (p["id"], p.get("content",""), author.get("id"), author.get("username"),
             author.get("displayName"), author.get("avatar"),
             1 if author.get("verified") else 0, 1 if author.get("hasNuksta") else 0,
             p.get("likesCount",0), p.get("commentsCount",0), p.get("repostsCount",0),
             p.get("viewsCount",0), 1 if orig else 0, orig["id"] if orig else None,
             json.dumps(orig, ensure_ascii=False) if orig else None,
             1 if p.get("attachments") else 0, 1 if p.get("poll") else 0,
             p.get("dominantEmoji"), p.get("createdAt"), p.get("editedAt"),
             json.dumps(p, ensure_ascii=False)))
        if cur.rowcount > 0:
            new += 1
            for a in p.get("attachments", []):
                cur.execute("""INSERT OR IGNORE INTO attachments
                    (id,post_id,type,url,width,height,mime_type,filename,size)
                    VALUES (?,?,?,?,?,?,?,?,?)""",
                    (a["id"], p["id"], a.get("type"), a.get("url"),
                     a.get("width"), a.get("height"), a.get("mimeType"),
                     a.get("filename"), a.get("size")))
            for s in p.get("spans", []):
                if s.get("type") == "hashtag":
                    cur.execute("INSERT OR IGNORE INTO hashtags (post_id,tag) VALUES (?,?)",
                                (p["id"], s["tag"]))
    conn.commit()
    conn.close()
    return new


async def fetch_posts(client, cursor=None, limit=20):
    params = {"limit": limit}
    if cursor:
        params["cursor"] = cursor
    r = await client.get(f"{API_BASE}/posts", params=params)
    if r.status_code == 401:
        return {"data": {"posts": [], "pagination": {"hasMore": False}}}
    if r.status_code == 429:
        await asyncio.sleep(10)
        return await fetch_posts(client, cursor, limit)
    r.raise_for_status()
    return r.json()


async def collect_new_posts(client, max_pages=2):
    posts = []
    cursor = None
    for _ in range(max_pages):
        data = await fetch_posts(client, cursor)
        batch = data.get("data", {}).get("posts", [])
        if not batch:
            break
        posts.extend(batch)
        if not data.get("data", {}).get("pagination", {}).get("hasMore"):
            break
        cursor = data["data"]["pagination"]["nextCursor"]
        await asyncio.sleep(0.3)
    return posts


def posted_count_last_hour():
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()
    ago = (datetime.now(timezone.utc) - timedelta(hours=1)).isoformat()
    cur.execute("SELECT COUNT(*) FROM tg_post_log WHERE posted_at > ?", (ago,))
    c = cur.fetchone()[0]
    conn.close()
    return c


def mark_posted(pid, reason):
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()
    cur.execute("INSERT INTO tg_post_log (post_id,posted_at,reason) VALUES (?,?,?)",
                (pid, datetime.now(timezone.utc).isoformat(), reason))
    cur.execute("UPDATE posts SET posted_to_tg=1 WHERE id=?", (pid,))
    conn.commit()
    conn.close()


def select_hot(posts):
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()
    hot = []
    rem = MAX_POSTS_PER_HOUR - posted_count_last_hour()
    if rem <= 0:
        conn.close()
        return []
    for p in sorted(posts, key=lambda x: x.get("likesCount", 0), reverse=True):
        if len(hot) >= rem:
            break
        cur.execute("SELECT id FROM tg_post_log WHERE post_id=?", (p["id"],))
        if cur.fetchone():
            continue
        likes = p.get("likesCount", 0)
        if likes < MIN_LIKES_FOR_POST:
            continue
        reason = f"hot ({likes} лайков)" if likes >= MIN_LIKES_HOT else f"rising ({likes} лайков)"
        hot.append({"post": p, "reason": reason})
    conn.close()
    return hot


def extract_words(text):
    return [w for w in re.findall(r"[а-яёa-z]{3,}", text.lower()) if w not in STOP_WORDS]


def detect_trends():
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()
    now = datetime.now(timezone.utc)
    w_start = (now - timedelta(minutes=60)).isoformat()
    b_start = (now - timedelta(hours=24)).isoformat()
    cur.execute("SELECT content FROM posts WHERE collected_at>? AND content!=''", (w_start,))
    recent = [w for (c,) in cur.fetchall() for w in extract_words(c)]
    cur.execute("SELECT content FROM posts WHERE collected_at>? AND content!=''", (b_start,))
    baseline = [w for (c,) in cur.fetchall() for w in extract_words(c)]
    conn.close()
    if not baseline:
        return []
    rc = Counter(recent)
    bc = Counter(baseline)
    trends = []
    for word, cnt in rc.most_common(50):
        bph = max(bc.get(word, 0) / 24, 1)
        ratio = cnt / bph
        if ratio >= 3.0 and cnt >= 3:
            trends.append({"word": word, "count": cnt, "baseline": round(bph, 1), "ratio": round(ratio, 1)})
    return sorted(trends, key=lambda t: t["ratio"], reverse=True)[:10]


def fmt_post(post):
    a = post.get("author", {})
    un = a.get("username", "?")
    dn = a.get("displayName", un)
    txt = post.get("content", "") or "🖼 [изображение]"
    if len(txt) > 900:
        txt = txt[:897] + "..."
    em = post.get("dominantEmoji", "")
    return (f"{em} <b>{dn}</b> (@{un})\n\n{txt}\n\n"
            f"👍 {post.get('likesCount',0)}  💬 {post.get('commentsCount',0)}  "
            f"🔄 {post.get('repostsCount',0)}  👁 {post.get('viewsCount',0)}\n"
            f"<a href=\"{BASE_URL}/@{un}/post/{post['id']}\">Открыть в ИТД</a>")


async def tg_send(post, reason):
    global tg_app
    if not tg_app:
        return
    txt = fmt_post(post)
    img = next((a["url"] for a in post.get("attachments", []) if a.get("type") == "image"), None)
    try:
        if img:
            async with httpx.AsyncClient(timeout=30) as h:
                r = await h.get(img)
                if r.status_code == 200:
                    await tg_app.send_photo(TELEGRAM_CHANNEL_ID, r.content, caption=txt, parse_mode="html")
                else:
                    await tg_app.send_message(TELEGRAM_CHANNEL_ID, txt, parse_mode="html", disable_web_page_preview=True)
        else:
            await tg_app.send_message(TELEGRAM_CHANNEL_ID, txt, parse_mode="html", disable_web_page_preview=True)
        print(f"  [TG] ✅ @{post['author']['username']} ({reason})")
        mark_posted(post["id"], reason)
    except Exception as e:
        print(f"  [TG] ❌ {e}")


async def tg_trends(trends):
    global tg_app
    if not tg_app or not trends:
        return
    lines = ["🔥 <b>Тренды за час:</b>\n"]
    for i, t in enumerate(trends[:5], 1):
        lines.append(f"{i}. «{t['word']}» — ×{t['ratio']} ({t['count']} упоминаний)")
    try:
        await tg_app.send_message(TELEGRAM_CHANNEL_ID, "\n".join(lines), parse_mode="html")
        print("  [TG] ✅ Тренд-отчёт")
    except Exception as e:
        print(f"  [TG] ❌ {e}")


async def init_tg():
    global tg_app
    tg_app = Client("itd_railway", bot_token=TELEGRAM_BOT_TOKEN, api_id=12345, api_hash="abc123", in_memory=True)
    try:
        await tg_app.start()
        me = await tg_app.get_me()
        print(f"[TG] ✅ @{me.username}")
        return True
    except Exception as e:
        print(f"[TG] ❌ {e}")
        return False


async def main_loop(token):
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json", "Accept": "application/json",
        "User-Agent": "Mozilla/5.0 Chrome/147.0.0.0 Safari/537.36",
        "X-Requested-With": "XMLHttpRequest", "Referer": BASE_URL, "Origin": BASE_URL,
    }
    print("\n🔄 Цикл запущен\n")
    async with httpx.AsyncClient(base_url=BASE_URL, headers=headers, timeout=30, follow_redirects=True) as cl:
        lt = datetime.now(timezone.utc) - timedelta(hours=1)
        while True:
            try:
                print(f"[{datetime.now().strftime('%H:%M:%S')}] Сбор...")
                posts = await collect_new_posts(cl)
                if posts:
                    n = save_posts(posts)
                    print(f"  [DB] +{n} новых ({len(posts)} собрано)")
                    for item in select_hot(posts):
                        print(f"  🔥 TG: {item['reason']}")
                        await tg_send(item["post"], item["reason"])
                        await asyncio.sleep(2)
                now = datetime.now(timezone.utc)
                if (now - lt).total_seconds() > 900:
                    print("  📊 Тренды...")
                    tr = detect_trends()
                    if tr:
                        for t in tr[:5]:
                            print(f"     • {t['word']} (×{t['ratio']})")
                        await tg_trends(tr)
                    lt = now
                print(f"  ⏳ Ожидание {COLLECT_INTERVAL} сек...\n")
                await asyncio.sleep(COLLECT_INTERVAL)
            except KeyboardInterrupt:
                raise
            except Exception as e:
                print(f"  ❌ {e}")
                await asyncio.sleep(10)


async def main():
    print("=" * 50)
    print("  📡 TrendCross on Railway")
    print("=" * 50)
    init_db()
    if not ITD_TOKEN:
        print("❌ ITD_TOKEN не задан!")
        sys.exit(1)
    print(f"[TG] Канал: {TELEGRAM_CHANNEL_ID}")
    if not await init_tg():
        sys.exit(1)
    await main_loop(ITD_TOKEN)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n👋 Стоп")
    finally:
        if tg_app:
            asyncio.run(tg_app.stop())