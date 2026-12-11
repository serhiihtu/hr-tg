import asyncio
import hashlib
import hmac
import os
import re
import time
import traceback
from datetime import datetime
from typing import List
from urllib.parse import quote_plus

from dotenv import load_dotenv
from fastapi import FastAPI, Request, Form, UploadFile, File
from fastapi.responses import HTMLResponse, RedirectResponse, JSONResponse, FileResponse

import accounts
import schedule_rules
import supabase_store as store


load_dotenv()


ACCESS_PASSWORD = os.getenv("BOT_ACCESS_PASSWORD", "1234")
SESSION_SECRET = os.getenv("WEB_SECRET", ACCESS_PASSWORD + "_hr_simple_secret")


def _owner_id() -> int:
    """Номер робочого простору (під ним зберігаються картинки й розклад). Для збереження наявних даних
    вкажіть тут той самий ID, під яким ви раніше заходили (змінна WEB_OWNER_ID)."""
    raw = (os.getenv("WEB_OWNER_ID") or "1").strip()
    return int(raw) if raw.isdigit() else 1


def _parse_passwords() -> dict:
    """{пароль: номер робочого простору}.
    BOT_ACCESS_PASSWORD         -> простір WEB_OWNER_ID (основний пароль)
    WEB_PASSWORDS="пароль2:5"   -> необов'язково: додаткові паролі з окремими просторами (картинки не спільні)"""
    spaces = {}
    for part in os.getenv("WEB_PASSWORDS", "").split(","):
        if ":" in part:
            pw, wid = part.rsplit(":", 1)
            if pw.strip() and wid.strip().isdigit():
                spaces[pw.strip()] = int(wid)
    if ACCESS_PASSWORD:
        spaces[ACCESS_PASSWORD] = _owner_id()
    return spaces


PASSWORDS = _parse_passwords()
VALID_SPACES = set(PASSWORDS.values())


def is_allowed(uid: int) -> bool:
    return uid in VALID_SPACES


def workspace_for_password(password: str):
    """Номер простору за паролем або None. Усі паролі перевіряються без раннього виходу."""
    pw = (password or "").strip().encode("utf-8")
    found = None
    for known, wid in PASSWORDS.items():
        if hmac.compare_digest(pw, known.encode("utf-8")):
            found = wid
    return found


# Захист від підбору пароля: після MAX_FAILS помилок з однієї адреси вхід блокується на LOCK_SEC секунд
MAX_FAILS = 5
LOCK_SEC = 300
_FAILS = {}  # ip -> (кількість помилок, час першої)


def client_ip(request: Request) -> str:
    fwd = request.headers.get("x-forwarded-for")
    if fwd:
        return fwd.split(",")[0].strip()
    return request.client.host if request.client else "?"


def is_locked(ip: str) -> bool:
    rec = _FAILS.get(ip)
    if not rec:
        return False
    count, first = rec
    if time.time() - first > LOCK_SEC:
        _FAILS.pop(ip, None)
        return False
    return count >= MAX_FAILS


def register_fail(ip: str):
    count, first = _FAILS.get(ip, (0, time.time()))
    if time.time() - first > LOCK_SEC:
        count, first = 0, time.time()
    _FAILS[ip] = (count + 1, first)


CHATS_FILE = "chats.json"
LABELS_FILE = "chat_labels.json"
SCHEDULE_FILE = "schedule_jobs.json"
HISTORY_FILE = "send_history.json"
QUEUE_FILE = "command_queue.json"
RESULT_FILE = "bot_result.json"


app = FastAPI(title="HR Відправка")

# Читання/запис JSON іде через supabase_store: база для чатів, розкладу, каталогів, історії;
# решта файлів (черга команд) лишається локальною.
load_json = store.load_json
save_json = store.save_json

store.log_status()


def make_cookie_token(user_id: int) -> str:
    sig = hmac.new(SESSION_SECRET.encode("utf-8"), str(user_id).encode("utf-8"), hashlib.sha256).hexdigest()[:24]
    return f"{user_id}:{sig}"


def parse_cookie_user(request: Request) -> int | None:
    token = request.cookies.get("hr_auth")
    if not token or ":" not in token:
        return None
    uid_str, sig = token.split(":", 1)
    if not uid_str.isdigit():
        return None
    expected = make_cookie_token(int(uid_str)).split(":", 1)[1]
    if hmac.compare_digest(sig, expected) and is_allowed(int(uid_str)):
        return int(uid_str)
    return None


def user_images_dir(user_id: int) -> str:
    path = f"images_{user_id}"
    os.makedirs(path, exist_ok=True)
    return path


def ensure_catalog(user_id: int) -> str:
    """Ім'я каталогу користувача; якщо його ще немає, створює з catalog.json або порожній."""
    name = f"catalog_{user_id}.json"
    if not store.exists(name):
        base = store.load_json("catalog.json", []) if os.path.exists("catalog.json") else []
        store.save_json(name, base)
    return name


def load_catalog(user_id: int):
    return load_json(ensure_catalog(user_id), [])


def save_catalog(user_id: int, items):
    save_json(f"catalog_{user_id}.json", items)


def make_unique_post_id(title: str, existing_ids: set) -> str:
    clean = re.sub(r"\s+", " ", (title or "").strip())
    if not clean:
        clean = f"Пост {datetime.now().strftime('%H:%M:%S')}"
    clean = clean[:40]
    candidate = clean
    idx = 2
    while candidate in existing_ids:
        candidate = f"{clean} ({idx})"
        idx += 1
    return candidate


def safe_filename_part(post_id: str) -> str:
    return re.sub(r"[^a-zA-Z0-9а-яА-ЯіїєґІЇЄҐ_-]+", "_", post_id).strip("_") or "post"


def get_chat_name(chat_ref) -> str:
    key = str(chat_ref)
    labels = load_json(LABELS_FILE, {})
    if isinstance(labels, dict) and key in labels:
        val = labels[key]
        if isinstance(val, dict) and val.get("title"):
            return str(val["title"])
        if isinstance(val, str) and val.strip():
            return val.strip()
    return key


def push_command(action: str, owner_user_id: int, extra: dict | None = None):
    queue = load_json(QUEUE_FILE, [])
    entry = {
        "action": action,
        "owner_user_id": owner_user_id,
        "created_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }
    if extra:
        entry.update(extra)
    queue.append(entry)
    save_json(QUEUE_FILE, queue)


def esc(val) -> str:
    s = str(val or "")
    return (
        s.replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
        .replace('"', "&quot;")
    )


def normalize_chat_id(raw: str):
    """@username або t.me/name -> @name; числовий ID зберігається як є.
    Запрошувальні посилання t.me/+... не підтримуються."""
    s = (raw or "").strip()
    if not s:
        raise ValueError("Порожній ID")
    if re.fullmatch(r"-?\d+", s):
        return int(s)
    m = re.fullmatch(r"(?:https?://)?(?:t\.me/|telegram\.me/)?@?([A-Za-z][A-Za-z0-9_]{3,31})", s)
    if m:
        return "@" + m.group(1)
    raise ValueError("Невірний ID. Приклад: -5514894896, -1001234567890 або @username")


def msg_redirect(text: str) -> RedirectResponse:
    return RedirectResponse("/?msg=" + quote_plus(text), status_code=303)


def safe_describe(job) -> str:
    """Опис розкладу, який не валить сторінку навіть для пошкодженого запису."""
    try:
        return schedule_rules.describe(job)
    except Exception:
        return "розклад (не вдалося прочитати)"


def available_accounts() -> list:
    """Імена акаунтів зі змінних середовища (без значень сесій). Якщо жодного не знайдено, лишається main."""
    return accounts.account_ids() or ["main"]


def image_src(uid: int, image: str) -> str:
    """Посилання на картинку: хмарне (Supabase) або локальне через /media."""
    image = (image or "").strip()
    if image.startswith(("http://", "https://")):
        return image
    fname = os.path.basename(image)
    return f"/media/{uid}/{fname}" if fname else ""


# Скрипт «Вибрати всі» для списків картинок і чатів (звичайний рядок, не f-рядок)
SELECT_ALL_JS = """<script>
(function () {
  function boxes(name) {
    return Array.prototype.slice.call(document.querySelectorAll('input[type="checkbox"][name="' + name + '"]'));
  }
  function sync(name) {
    var master = document.getElementById('all_' + name);
    if (!master) return;
    var b = boxes(name);
    var n = b.filter(function (x) { return x.checked; }).length;
    master.checked = b.length > 0 && n === b.length;
    master.indeterminate = n > 0 && n < b.length;
    var cnt = document.getElementById('cnt_' + name);
    if (cnt) cnt.textContent = '(' + n + ' / ' + b.length + ')';
  }
  ['posts', 'chats'].forEach(function (name) {
    var master = document.getElementById('all_' + name);
    if (master) {
      master.addEventListener('change', function () {
        boxes(name).forEach(function (x) { x.checked = master.checked; });
        sync(name);
      });
    }
    boxes(name).forEach(function (x) { x.addEventListener('change', function () { sync(name); }); });
    sync(name);
  });
})();
</script>"""


@app.get("/health")
async def health():
    return JSONResponse({"status": "ok"})


@app.get("/media/{user_id}/{filename}")
async def serve_media(user_id: int, filename: str):
    safe_name = os.path.basename(filename)
    path = os.path.join(f"images_{user_id}", safe_name)
    if os.path.exists(path):
        return FileResponse(path)
    return JSONResponse({"error": "not found"}, status_code=404)


def page_html(content: str, uid: int | None = None, active: str = "main") -> str:
    top = ""
    if uid is not None:
        m_cls = "nav-btn active" if active == "main" else "nav-btn"
        c_cls = "nav-btn active" if active == "cabinet" else "nav-btn"
        top = f"""
        <div class="bar">
            <div class="row" style="gap:12px;">
                <strong>HR Відправка</strong>
                <a href="/" class="{m_cls}">🖼 Головна</a>
                <a href="/cabinet" class="{c_cls}">👤 Кабінет і Звіт</a>
            </div>
            <div><a href="/logout" class="link-out">Вийти</a></div>
        </div>
        """
    return f"""<!DOCTYPE html>
<html lang="uk">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>HR Відправка</title>
<style>
    body {{
        margin: 0;
        font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
        background: #0f172a;
        color: #f1f5f9;
    }}
    .bar {{
        display: flex;
        flex-wrap: wrap;
        justify-content: space-between;
        align-items: center;
        gap: 10px;
        padding: 12px 20px;
        background: #1e293b;
        border-bottom: 1px solid #334155;
    }}
    .nav-btn {{
        color: #cbd5e1;
        text-decoration: none;
        padding: 6px 12px;
        border-radius: 8px;
        font-size: 14px;
        font-weight: 600;
    }}
    .nav-btn.active, .nav-btn:hover {{
        background: #3b82f6;
        color: #fff;
    }}
    .link-out {{ color: #94a3b8; text-decoration: none; font-size: 14px; }}
    .wrap {{ max-width: 1080px; margin: 20px auto; padding: 0 14px; }}
    .box {{
        background: #1e293b;
        border: 1px solid #334155;
        border-radius: 12px;
        padding: 16px;
        margin-bottom: 16px;
    }}
    .two-col {{ display: grid; grid-template-columns: 1fr 1fr; gap: 16px; }}
    @media (max-width: 760px) {{ .two-col {{ grid-template-columns: 1fr; }} }}
    .pick-card {{
        display: flex;
        gap: 10px;
        align-items: center;
        background: #0f172a;
        border: 1px solid #334155;
        border-radius: 10px;
        padding: 8px;
        margin-bottom: 8px;
    }}
    .pick-card img {{
        width: 64px;
        height: 64px;
        object-fit: cover;
        border-radius: 8px;
        flex-shrink: 0;
    }}
    input[type="text"], input[type="time"], input[type="date"], input[type="password"], input[type="number"], select {{
        width: 100%;
        box-sizing: border-box;
        padding: 9px 11px;
        border-radius: 8px;
        border: 1px solid #475569;
        background: #0f172a;
        color: #f1f5f9;
        font-size: 14px;
        color-scheme: dark;
    }}
    .btn {{
        border: none;
        border-radius: 8px;
        padding: 10px 16px;
        font-size: 14px;
        font-weight: 600;
        cursor: pointer;
        color: #fff;
        background: #3b82f6;
    }}
    .btn-green {{ background: #10b981; }}
    .btn-red {{ background: #ef4444; padding: 6px 10px; font-size: 12px; }}
    .btn-gray {{ background: #475569; padding: 6px 10px; font-size: 12px; }}
    .row {{ display: flex; flex-wrap: wrap; gap: 10px; align-items: center; }}
    .notice {{
        background: #064e3b;
        border: 1px solid #10b981;
        color: #d1fae5;
        padding: 10px 14px;
        border-radius: 10px;
        margin-bottom: 14px;
    }}
    .sched-row {{
        display: flex;
        justify-content: space-between;
        align-items: center;
        gap: 10px;
        background: #0f172a;
        border: 1px solid #334155;
        border-radius: 10px;
        padding: 10px 12px;
        margin-bottom: 8px;
    }}
    .stats-grid {{
        display: grid;
        grid-template-columns: repeat(auto-fit, minmax(180px, 1fr));
        gap: 12px;
    }}
    .stat-card {{
        background: #0f172a;
        border: 1px solid #334155;
        border-radius: 10px;
        padding: 14px;
    }}
    .stat-val {{
        font-size: 24px;
        font-weight: 700;
        margin-top: 6px;
    }}
</style>
</head>
<body>
{top}
<div class="wrap">
{content}
</div>
</body>
</html>"""


@app.get("/login", response_class=HTMLResponse)
async def login_page(err: str = ""):
    err_box = f'<p style="color:#fca5a5;">{esc(err)}</p>' if err else ""
    return page_html(f"""
    <div class="box" style="max-width:400px;margin:60px auto;">
        <h2 style="margin-top:0;">Вхід</h2>
        {err_box}
        <form method="post" action="/login">
            <p><label>Пароль</label><input type="password" name="password" required autofocus></p>
            <button class="btn" type="submit" style="width:100%;">Увійти</button>
        </form>
    </div>
    """)


@app.post("/login")
async def login_submit(request: Request, password: str = Form(...)):
    ip = client_ip(request)
    if is_locked(ip):
        return RedirectResponse("/login?err=Забагато+невдалих+спроб.+Зачекайте+5+хвилин", status_code=303)
    user_id = workspace_for_password(password)
    if user_id is None:
        register_fail(ip)
        return RedirectResponse("/login?err=Невірний+пароль", status_code=303)
    _FAILS.pop(ip, None)
    ensure_catalog(user_id)
    resp = RedirectResponse("/", status_code=303)
    resp.set_cookie("hr_auth", make_cookie_token(user_id), httponly=True, samesite="lax",
                    max_age=60 * 60 * 24 * 30)
    return resp


@app.get("/logout")
async def logout():
    resp = RedirectResponse("/login", status_code=303)
    resp.delete_cookie("hr_auth")
    return resp


@app.get("/", response_class=HTMLResponse)
async def main_page(request: Request, msg: str = ""):
    uid = parse_cookie_user(request)
    if uid is None:
        return RedirectResponse("/login", status_code=303)

    posts = load_catalog(uid)
    chats = load_json(CHATS_FILE, [])
    jobs = load_json(SCHEDULE_FILE, [])
    res = load_json(RESULT_FILE, {})
    acc_ids = available_accounts()

    notice_html = f'<div class="notice">✅ {esc(msg)}</div>' if msg else ""
    storage_box = f'<div style="font-size:12px;color:#94a3b8;margin-bottom:12px;">{esc(store.status_line())}</div>'

    post_cards = []
    for p in posts:
        pid = p["id"]
        txt = (p.get("text") or "").strip()
        src = image_src(uid, p.get("image") or "")
        img_tag = f'<img src="{esc(src)}" alt="">' if src else ""
        post_cards.append(f"""
        <div class="pick-card">
            <input type="checkbox" name="posts" value="{esc(pid)}" form="actionForm" style="transform:scale(1.25);">
            {img_tag}
            <div style="flex:1;min-width:0;">
                <div><strong>{esc(pid)}</strong></div>
                <div style="color:#94a3b8;font-size:13px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;">{esc(txt or "без тексту")}</div>
            </div>
            <button class="btn btn-red" type="submit" form="delPostForm" name="post_id" value="{esc(pid)}">✕</button>
        </div>
        """)

    chat_cards = []
    for idx_c, c in enumerate(chats):
        ckey = str(c)
        cname = get_chat_name(c)
        chat_cards.append(f"""
        <div class="pick-card">
            <input type="checkbox" name="chats" value="{esc(ckey)}" form="actionForm" style="transform:scale(1.25);">
            <div style="flex:1;min-width:0;">
                <div><strong>{esc(cname)}</strong></div>
                <div style="color:#94a3b8;font-size:12px;"><code>{esc(ckey)}</code></div>
            </div>
            <div style="display:flex;flex-direction:column;gap:6px;">
                <div class="row" style="gap:6px;margin:0;">
                    <input type="hidden" name="chat_key" value="{esc(ckey)}" form="labelChatForm_{idx_c}">
                    <input type="text" name="label" value="{esc(cname)}" form="labelChatForm_{idx_c}" style="width:130px;padding:6px 8px;font-size:12px;">
                    <button class="btn btn-gray" type="submit" form="labelChatForm_{idx_c}">Назва</button>
                </div>
                <div class="row" style="gap:6px;margin:0;">
                    <input type="hidden" name="old_key" value="{esc(ckey)}" form="idChatForm_{idx_c}">
                    <input type="text" name="new_id" value="{esc(ckey)}" form="idChatForm_{idx_c}" style="width:130px;padding:6px 8px;font-size:12px;">
                    <button class="btn btn-gray" type="submit" form="idChatForm_{idx_c}">ID</button>
                    <button class="btn btn-red" type="submit" form="delChatForm" name="chat_key" value="{esc(ckey)}"
                            onclick="return confirm('Видалити чат?')">✕</button>
                </div>
            </div>
        </div>
        """)

    label_forms_hidden = "".join(
        f'<form id="labelChatForm_{i}" method="post" action="/chat/label" style="display:none;"></form>'
        for i in range(len(chats))
    )
    id_forms_hidden = "".join(
        f'<form id="idChatForm_{i}" method="post" action="/chat/edit_id" style="display:none;"></form>'
        for i in range(len(chats))
    )

    account_options = "".join(
        f'<option value="{esc(a)}">{esc(accounts.label(a))}</option>' for a in acc_ids
    )

    job_items = []
    for idx, j in enumerate(jobs):
        if not isinstance(j, dict):
            continue
        c_names = ", ".join(get_chat_name(x) for x in j.get("chats", []))
        p_names = ", ".join(str(x) for x in j.get("posts", []))
        acc_name = j.get("account") or "main"
        job_items.append(f"""
        <div class="sched-row">
            <div>
                <strong>⏰ {esc(safe_describe(j))}</strong> →
                <span>Пости: <strong>{esc(p_names)}</strong></span> ·
                <span>Чати: <strong>{esc(c_names)}</strong></span> ·
                <span>Акаунт: <strong>{esc(acc_name)}</strong></span>
            </div>
            <button class="btn btn-red" type="submit" form="delJobForm" name="idx" value="{idx}">Видалити</button>
        </div>
        """)

    last_status = res.get("message", "")
    status_box = f'<div class="box" style="font-size:14px;"><strong>Останнє сповіщення:</strong> {last_status}</div>' if last_status else ""

    return page_html(f"""
    {notice_html}
    {status_box}
    {storage_box}

    <form id="delPostForm" method="post" action="/post/delete" style="display:none;"></form>
    <form id="delJobForm" method="post" action="/schedule/delete" style="display:none;"></form>
    <form id="delChatForm" method="post" action="/chat/delete" style="display:none;"></form>
    {label_forms_hidden}
    {id_forms_hidden}

    <div class="box">
        <h3 style="margin-top:0;">➕ Додати картинку</h3>
        <form method="post" action="/post/add" enctype="multipart/form-data" class="row">
            <input type="text" name="title" placeholder="Назва (напр. Водій)" required style="max-width:220px;">
            <input type="text" name="text" placeholder="Текст (необов'язково)" style="max-width:260px;">
            <input type="file" name="photo" accept="image/*" required style="max-width:240px;">
            <button class="btn btn-green" type="submit">Додати</button>
        </form>
    </div>

    <div class="box">
        <div class="row" style="justify-content:space-between;margin-bottom:10px;">
            <h3 style="margin:0;">➕ Додати чат</h3>
            <form method="post" action="/chat/sync" style="margin:0;">
                <button class="btn btn-gray" type="submit">🔄 Підтягнути назви з Telegram</button>
            </form>
        </div>
        <form method="post" action="/chat/add" class="row">
            <input type="text" name="new_chat" placeholder="ID (-100...) або @username" required style="max-width:260px;">
            <input type="text" name="new_label" placeholder="Своя назва чату (необов'язково)" style="max-width:240px;">
            <button class="btn" type="submit">Додати чат</button>
        </form>
    </div>

    <form id="actionForm" method="post" action="/send_or_schedule">
        <div class="two-col">
            <div class="box">
                <div class="row" style="justify-content:space-between;margin-bottom:10px;">
                    <h3 style="margin:0;">🖼 1. Обери картинки</h3>
                    <label style="font-size:13px;color:#cbd5e1;"><input type="checkbox" id="all_posts" style="transform:scale(1.2);"> Вибрати всі <span id="cnt_posts" style="color:#94a3b8;"></span></label>
                </div>
                {"".join(post_cards) if post_cards else "<p style='color:#94a3b8;'>Картинок поки немає.</p>"}
            </div>
            <div class="box">
                <div class="row" style="justify-content:space-between;margin-bottom:10px;">
                    <h3 style="margin:0;">💬 2. Обери чати</h3>
                    <label style="font-size:13px;color:#cbd5e1;"><input type="checkbox" id="all_chats" style="transform:scale(1.2);"> Вибрати всі <span id="cnt_chats" style="color:#94a3b8;"></span></label>
                </div>
                {"".join(chat_cards) if chat_cards else "<p style='color:#94a3b8;'>Чатів поки немає.</p>"}
            </div>
        </div>

        <div class="box">
            <h3 style="margin-top:0;">⚡ 3. Відправити одразу або поставити в розклад</h3>
            <div class="row" style="margin-bottom:12px;">
                <label for="account_sel" style="color:#cbd5e1;">📤 З якого акаунта відправляти:</label>
                <select name="account" id="account_sel" style="max-width:320px;">{account_options}</select>
            </div>
            <div class="row" style="margin-bottom:12px;">
                <button class="btn btn-green" type="submit" name="mode" value="now">🚀 Відправити зараз</button>
            </div>
            <div style="border-top:1px solid #334155;padding-top:12px;">
                <div style="color:#94a3b8;margin-bottom:8px;">Розклад (час за Києвом):</div>
                <div class="row" style="margin-bottom:8px;">
                    <label><input type="radio" name="sched_mode" value="daily" checked> Щодня</label>
                    <label><input type="radio" name="sched_mode" value="days"> У вибрані дні тижня</label>
                    <label><input type="radio" name="sched_mode" value="date"> У конкретну дату</label>
                </div>
                <div class="row" style="margin-bottom:8px;">
                    <label><input type="checkbox" name="days" value="0"> Пн</label>
                    <label><input type="checkbox" name="days" value="1"> Вт</label>
                    <label><input type="checkbox" name="days" value="2"> Ср</label>
                    <label><input type="checkbox" name="days" value="3"> Чт</label>
                    <label><input type="checkbox" name="days" value="4"> Пт</label>
                    <label><input type="checkbox" name="days" value="5"> Сб</label>
                    <label><input type="checkbox" name="days" value="6"> Нд</label>
                </div>
                <div class="row">
                    <label>Дата: <input type="date" name="date_str" style="width:170px;"></label>
                    <label>Час: <input type="time" name="time_str" value="10:00" style="width:140px;"></label>
                    <button class="btn" type="submit" name="mode" value="schedule">🕒 Зберегти в розклад</button>
                </div>
            </div>
        </div>
    </form>

    <div class="box">
        <h3 style="margin-top:0;">🕒 Розклад</h3>
        {"".join(job_items) if job_items else "<p style='color:#94a3b8;'>Поки порожньо.</p>"}
    </div>
    {SELECT_ALL_JS}
    """, uid=uid, active="main")


@app.get("/cabinet", response_class=HTMLResponse)
async def cabinet_page(request: Request, msg: str = ""):
    uid = parse_cookie_user(request)
    if uid is None:
        return RedirectResponse("/login", status_code=303)

    today = datetime.now().strftime("%Y-%m-%d")
    history = load_json(HISTORY_FILE, [])
    posts = load_catalog(uid)
    jobs = load_json(SCHEDULE_FILE, [])
    res = load_json(RESULT_FILE, {})

    today_runs = [h for h in history if h.get("date") == today]
    my_today_ok = sum(h.get("ok", 0) for h in today_runs if h.get("owner_user_id") == uid)
    all_today_ok = sum(h.get("ok", 0) for h in today_runs)
    all_today_fail = sum(h.get("fail", 0) for h in today_runs)
    my_total_ok = sum(h.get("ok", 0) for h in history if h.get("owner_user_id") == uid)

    notice_html = f'<div class="notice">✅ {esc(msg)}</div>' if msg else ""
    last_report_html = res.get("message") or "Звіт по переглядах і реакціях ще не формувався. Натисніть «Оновити звіт»."
    report_updated = esc(res.get("updated_at") or "—")

    return page_html(f"""
    {notice_html}

    <div class="box">
        <h2 style="margin-top:0;">👤 Кабінет · Статистика за день ({esc(today)})</h2>
        <div class="stats-grid">
            <div class="stat-card">
                <div style="color:#94a3b8;font-size:13px;">Мої відправки сьогодні</div>
                <div class="stat-val">{my_today_ok}</div>
            </div>
            <div class="stat-card">
                <div style="color:#94a3b8;font-size:13px;">Всього відправлено сьогодні</div>
                <div class="stat-val">{all_today_ok}</div>
            </div>
            <div class="stat-card">
                <div style="color:#94a3b8;font-size:13px;">Помилок сьогодні</div>
                <div class="stat-val">{all_today_fail}</div>
            </div>
            <div class="stat-card">
                <div style="color:#94a3b8;font-size:13px;">Моїх відправок за весь час</div>
                <div class="stat-val">{my_total_ok}</div>
            </div>
            <div class="stat-card">
                <div style="color:#94a3b8;font-size:13px;">Картинок у моїй базі</div>
                <div class="stat-val">{len(posts)}</div>
            </div>
            <div class="stat-card">
                <div style="color:#94a3b8;font-size:13px;">Правил у розкладі</div>
                <div class="stat-val">{len(jobs)}</div>
            </div>
        </div>
    </div>

    <div class="box">
        <div class="row" style="justify-content:space-between;margin-bottom:10px;">
            <div>
                <h2 style="margin:0;">📊 Звіт по переглядах та реакціях</h2>
                <div style="color:#94a3b8;font-size:12px;margin-top:4px;">Оновлено: {report_updated}</div>
            </div>
            <form method="post" action="/cabinet/report" style="margin:0;">
                <button class="btn btn-green" type="submit">🔄 Оновити звіт</button>
            </form>
        </div>
        <div style="background:#0f172a;border:1px solid #334155;border-radius:10px;padding:14px;line-height:1.5;">
            {last_report_html}
        </div>
    </div>
    """, uid=uid, active="cabinet")


@app.post("/cabinet/report")
async def cabinet_report(request: Request):
    uid = parse_cookie_user(request)
    if uid is None:
        return RedirectResponse("/login", status_code=303)
    push_command("report", owner_user_id=uid)
    return RedirectResponse("/cabinet?msg=Запит+на+звіт+відправлено.+Оновіть+сторінку+через+3-5+секунд", status_code=303)


@app.post("/post/add")
async def post_add(
    request: Request,
    title: str = Form(...),
    text: str = Form(""),
    photo: UploadFile = File(...),
):
    uid = parse_cookie_user(request)
    if uid is None:
        return RedirectResponse("/login", status_code=303)
    data = await photo.read()
    if not data:
        return msg_redirect("Порожній файл картинки")

    items = load_catalog(uid)
    existing_ids = {x["id"] for x in items}
    post_id = make_unique_post_id(title, existing_ids)
    ext, ctype = store.sniff_image(data)
    item = {"id": post_id, "text": text.strip()}
    note = ""

    if store.storage_enabled():
        key = store.new_image_key(uid, ext)
        try:
            url = await asyncio.to_thread(store.upload_image, key, data, ctype)
            item["image"] = url
            item["image_key"] = key
        except Exception as e:
            note = f" УВАГА: у хмару не збережено ({str(e)[:120]}). Картинка лише локальна й зникне після деплою."

    if "image" not in item:
        stamp = datetime.now().strftime("%Y%m%d_%H%M%S_%f")
        fname = f"{safe_filename_part(post_id)}_{stamp}.{ext}"
        rel_path = os.path.join(user_images_dir(uid), fname).replace("\\", "/")
        with open(rel_path, "wb") as f:
            f.write(data)
        item["image"] = rel_path
        if not note and not store.storage_enabled():
            note = " УВАГА: хмара картинок не налаштована, картинка зникне після деплою."

    items.append(item)
    save_catalog(uid, items)
    return msg_redirect("Картинку додано." + note)


@app.post("/post/delete")
async def post_delete(request: Request, post_id: str = Form(...)):
    uid = parse_cookie_user(request)
    if uid is None:
        return RedirectResponse("/login", status_code=303)
    items = load_catalog(uid)
    target = next((x for x in items if x["id"] == post_id), None)
    save_catalog(uid, [x for x in items if x["id"] != post_id])

    if target:
        key = target.get("image_key")
        image = (target.get("image") or "").strip()
        if key and store.storage_enabled():
            try:
                await asyncio.to_thread(store.delete_image, key)
            except Exception as e:
                print(f"[web] Не вдалося видалити {key} із хмари: {e}", flush=True)
        elif image and not image.startswith(("http://", "https://")) and os.path.exists(image):
            try:
                os.remove(image)
            except OSError:
                pass
    return RedirectResponse("/?msg=Видалено", status_code=303)


@app.post("/chat/add")
async def chat_add(request: Request, new_chat: str = Form(...), new_label: str = Form("")):
    uid = parse_cookie_user(request)
    if uid is None:
        return RedirectResponse("/login", status_code=303)
    try:
        parsed = normalize_chat_id(new_chat)
    except ValueError as e:
        return msg_redirect(str(e))
    chats = load_json(CHATS_FILE, [])
    if str(parsed) not in {str(c) for c in chats}:
        chats.append(parsed)
        save_json(CHATS_FILE, chats)
    if new_label.strip():
        labels = load_json(LABELS_FILE, {})
        if not isinstance(labels, dict):
            labels = {}
        labels[str(parsed)] = {"title": new_label.strip(), "manual": True}
        save_json(LABELS_FILE, labels)
    return msg_redirect(f"Чат додано: {parsed}")


@app.post("/chat/label")
async def chat_label(request: Request, chat_key: str = Form(...), label: str = Form(...)):
    uid = parse_cookie_user(request)
    if uid is None:
        return RedirectResponse("/login", status_code=303)
    labels = load_json(LABELS_FILE, {})
    if not isinstance(labels, dict):
        labels = {}
    labels[chat_key] = {"title": label.strip(), "manual": True}
    save_json(LABELS_FILE, labels)
    return RedirectResponse("/?msg=Назву+збережено", status_code=303)


@app.post("/chat/delete")
async def chat_delete(request: Request, chat_key: str = Form(...)):
    uid = parse_cookie_user(request)
    if uid is None:
        return RedirectResponse("/login", status_code=303)

    save_json(CHATS_FILE, [c for c in load_json(CHATS_FILE, []) if str(c) != chat_key])

    labels = load_json(LABELS_FILE, {})
    if isinstance(labels, dict) and chat_key in labels:
        labels.pop(chat_key)
        save_json(LABELS_FILE, labels)

    # прибрати чат із розкладу; правила без чатів видаляються
    jobs, kept, dropped = load_json(SCHEDULE_FILE, []), [], 0
    for j in jobs:
        if not isinstance(j, dict):
            continue
        j["chats"] = [x for x in j.get("chats", []) if str(x) != chat_key]
        if j["chats"]:
            kept.append(j)
        else:
            dropped += 1
    save_json(SCHEDULE_FILE, kept)

    extra = f" (видалено правил розкладу без чатів: {dropped})" if dropped else ""
    return msg_redirect("Чат видалено" + extra)


@app.post("/chat/edit_id")
async def chat_edit_id(request: Request, old_key: str = Form(...), new_id: str = Form(...)):
    uid = parse_cookie_user(request)
    if uid is None:
        return RedirectResponse("/login", status_code=303)
    try:
        new = normalize_chat_id(new_id)
    except ValueError as e:
        return msg_redirect(str(e))

    new_key = str(new)
    if new_key == old_key:
        return msg_redirect("ID не змінився")

    chats = load_json(CHATS_FILE, [])
    if new_key in {str(c) for c in chats}:
        return msg_redirect("Чат із таким ID уже є")
    save_json(CHATS_FILE, [new if str(c) == old_key else c for c in chats])

    labels = load_json(LABELS_FILE, {})
    if isinstance(labels, dict) and old_key in labels:
        labels[new_key] = labels.pop(old_key)
        save_json(LABELS_FILE, labels)

    jobs = load_json(SCHEDULE_FILE, [])
    for j in jobs:
        if not isinstance(j, dict):
            continue
        out = []
        for x in j.get("chats", []):
            v = new_key if str(x) == old_key else str(x)
            if v not in out:
                out.append(v)
        j["chats"] = out
    save_json(SCHEDULE_FILE, jobs)

    return msg_redirect(f"ID змінено на {new_key}")


@app.post("/chat/sync")
async def chat_sync(request: Request):
    uid = parse_cookie_user(request)
    if uid is None:
        return RedirectResponse("/login", status_code=303)
    push_command("sync_chats", owner_user_id=uid)
    return RedirectResponse("/?msg=Запит+на+оновлення+назв+відправлено", status_code=303)


@app.post("/send_or_schedule")
async def send_or_schedule(
    request: Request,
    mode: str = Form("now"),
    account: str = Form("main"),
    sched_mode: str = Form("daily"),
    time_str: str = Form("10:00"),
    date_str: str = Form(""),
    days: List[str] = Form([]),
    posts: List[str] = Form([]),
    chats: List[str] = Form([]),
):
    uid = parse_cookie_user(request)
    if uid is None:
        return RedirectResponse("/login", status_code=303)
    if not posts or not chats:
        return RedirectResponse("/?msg=Обери+хоча+б+одну+картинку+і+один+чат", status_code=303)

    account = (account or "main").strip() or "main"
    if account not in available_accounts():
        return msg_redirect(f"Невідомий акаунт: {account}")

    if mode == "now":
        push_command("send_custom", owner_user_id=uid, extra={"chats": chats, "posts": posts, "account": account})
        return msg_redirect(f"Відправку запущено з акаунта {account}")

    try:
        job = schedule_rules.build_job(uid, sched_mode, time_str, days, date_str, posts, chats, account=account)
    except ValueError as e:
        return msg_redirect(str(e))
    except TypeError:
        traceback.print_exc()
        return msg_redirect("ПОМИЛКА: на сервері стара версія schedule_rules.py. Замініть файл і зробіть деплой.")
    except Exception as e:
        traceback.print_exc()
        return msg_redirect(f"Помилка розкладу: {type(e).__name__}: {e}")

    try:
        jobs = load_json(SCHEDULE_FILE, [])
        jobs.append(job)
        save_json(SCHEDULE_FILE, jobs)
        return msg_redirect(f"Додано в розклад: {schedule_rules.describe(job)} (акаунт {account})")
    except Exception as e:
        traceback.print_exc()
        return msg_redirect(f"Помилка збереження розкладу: {type(e).__name__}: {e}")


@app.post("/schedule/delete")
async def schedule_delete(request: Request, idx: int = Form(...)):
    uid = parse_cookie_user(request)
    if uid is None:
        return RedirectResponse("/login", status_code=303)
    jobs = load_json(SCHEDULE_FILE, [])
    if 0 <= idx < len(jobs):
        jobs.pop(idx)
        save_json(SCHEDULE_FILE, jobs)
    return RedirectResponse("/?msg=Розклад+видалено", status_code=303)