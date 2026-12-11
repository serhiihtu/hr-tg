"""
Постійне сховище для Render через Supabase: дані в Postgres, картинки в Storage.

Змінні середовища (Render -> Environment):
  SUPABASE_DB_URL   рядок підключення до Postgres (Connect -> Session pooler).
                    Якщо його немає, береться DATABASE_URL.
  SUPABASE_URL      https://xxxxxxxx.supabase.co
  SUPABASE_KEY      секретний ключ (sb_secret_... або service_role). Лише на сервері!
  SUPABASE_BUCKET   назва публічного бакета, за замовчуванням hr-images
  STORE_CACHE_SEC   (необов'язково) скільки секунд тримати прочитане в пам'яті, за замовчуванням 5

У базі зберігаються: chats, chat_labels, schedule_jobs, schedule_state, send_history,
sent_messages, bot_result, last_report, catalog*.json. Решта файлів (наприклад, черга команд)
залишаються локальними. Якщо база недоступна, працюємо з локальними копіями й пишемо про це в лог.
"""
import json
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

DB_URL = (os.getenv("SUPABASE_DB_URL") or os.getenv("DATABASE_URL") or "").strip()


def normalize_base_url(raw: str) -> str:
    """Лише схема й хост: https://xxxx.supabase.co. Зайве (/rest/v1, /storage/v1, слеш, пробіли, лапки) відкидається,
    адреса без https:// отримує його."""
    raw = (raw or "").strip().strip("\"'")
    if not raw:
        return ""
    if "://" not in raw:
        raw = "https://" + raw
    p = urllib.parse.urlsplit(raw)
    return f"{p.scheme}://{p.netloc}" if p.netloc else ""


SUPABASE_URL = normalize_base_url(os.getenv("SUPABASE_URL"))
SUPABASE_KEY = (os.getenv("SUPABASE_KEY") or "").strip()
BUCKET = (os.getenv("SUPABASE_BUCKET") or "hr-images").strip()
CACHE_TTL = float(os.getenv("STORE_CACHE_SEC", "5"))

SYNCED_NAMES = {
    "chats.json",
    "chat_labels.json",
    "schedule_jobs.json",
    "schedule_state.json",
    "send_history.json",
    "sent_messages.json",
    "bot_result.json",
    "last_report.json",
}

LAST_ERROR = ""  # остання помилка Storage (для діагностики в панелі)


def log(msg: str):
    print(f"[store] {msg}", flush=True)


def is_synced(path: str) -> bool:
    base = os.path.basename(path)
    return base in SYNCED_NAMES or (base.startswith("catalog") and base.endswith(".json"))


# ---------------------------------------------------------------- локальні файли
def _local_write_raw(path: str, raw: str):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(raw)
    os.replace(tmp, path)


def _local_write(path: str, data):
    _local_write_raw(path, json.dumps(data, ensure_ascii=False, indent=2))


def _local_load(path: str, default):
    if not os.path.exists(path):
        _local_write(path, default)
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


# ---------------------------------------------------------------- база даних
class PgBackend:
    """Таблиця app_json(name, data). Кожна операція відкриває й закриває з'єднання."""

    def __init__(self, url: str):
        import psycopg2  # psycopg2-binary у requirements.txt
        self._pg = psycopg2
        self._url = url
        self._run(lambda cur: cur.execute(
            "create table if not exists app_json ("
            " name text primary key,"
            " data text not null,"
            " updated_at timestamptz not null default now())"
        ))

    def _run(self, fn):
        conn = self._pg.connect(self._url, connect_timeout=10, sslmode="require")
        try:
            with conn:
                with conn.cursor() as cur:
                    return fn(cur)
        finally:
            conn.close()

    def get(self, name: str):
        def q(cur):
            cur.execute("select data from app_json where name=%s", (name,))
            row = cur.fetchone()
            return row[0] if row else None
        return self._run(q)

    def get_legacy(self, name: str):
        """Дані зі старого persist.py (таблиця app_files), якщо вона є."""
        def q(cur):
            cur.execute("select data from app_files where path=%s", (name,))
            row = cur.fetchone()
            return bytes(row[0]).decode("utf-8") if row else None
        try:
            return self._run(q)
        except Exception:
            return None

    def put(self, name: str, raw: str):
        self._run(lambda cur: cur.execute(
            "insert into app_json(name, data) values (%s, %s) "
            "on conflict (name) do update set data=excluded.data, updated_at=now()", (name, raw)))

    def put_if_absent(self, name: str, raw: str):
        self._run(lambda cur: cur.execute(
            "insert into app_json(name, data) values (%s, %s) on conflict (name) do nothing", (name, raw)))


_lock = threading.Lock()
_backend = None
_backend_failed_at = 0.0
_cache = {}      # name -> (час, raw)
_mirror = {}     # name -> raw, що вже записано в локальний файл
_dirty = set()   # імена, які не вдалося зберегти в БД (лишаються локально)


def set_backend(b):
    """Для тестів."""
    global _backend
    _backend = b
    _cache.clear()
    _mirror.clear()
    _dirty.clear()


def backend():
    global _backend, _backend_failed_at
    if not DB_URL:
        return None
    if _backend is not None:
        return _backend
    if time.time() - _backend_failed_at < 60:
        return None
    with _lock:
        if _backend is not None:
            return _backend
        try:
            _backend = PgBackend(DB_URL)
            log("підключено до бази даних")
        except Exception as e:
            _backend_failed_at = time.time()
            log(f"НЕ вдалося підключитися до бази: {type(e).__name__}: {e}. Працюю з локальними файлами.")
    return _backend


def load_json(path: str, default):
    b = backend() if is_synced(path) else None
    if b is None:
        return _local_load(path, default)
    name = os.path.basename(path)

    if name in _dirty:  # раніше не вдалося зберегти в БД: повторюємо
        try:
            with open(path, "r", encoding="utf-8") as f:
                b.put(name, f.read())
            _dirty.discard(name)
            _cache.pop(name, None)
        except Exception:
            return _local_load(path, default)

    hit = _cache.get(name)
    if hit and time.time() - hit[0] < CACHE_TTL:
        return json.loads(hit[1])
    try:
        raw = b.get(name)
        if raw is None:
            legacy = b.get_legacy(name)
            if legacy is not None:
                b.put_if_absent(name, legacy)
            else:  # перший запуск: переносимо те, що лежить локально
                b.put_if_absent(name, json.dumps(_local_load(path, default), ensure_ascii=False))
            raw = b.get(name)
        data = json.loads(raw)
    except Exception as e:
        log(f"помилка читання {name} з бази: {type(e).__name__}: {e}. Беру локальну копію.")
        return _local_load(path, default)
    _cache[name] = (time.time(), raw)
    if _mirror.get(name) != raw:
        try:
            _local_write_raw(path, raw)
            _mirror[name] = raw
        except Exception:
            pass
    return data


def save_json(path: str, data):
    _local_write(path, data)
    b = backend() if is_synced(path) else None
    if b is None:
        return
    name = os.path.basename(path)
    raw = json.dumps(data, ensure_ascii=False)
    try:
        b.put(name, raw)
        _cache[name] = (time.time(), raw)
        _dirty.discard(name)
    except Exception as e:
        _dirty.add(name)
        log(f"НЕ вдалося зберегти {name} у базі: {type(e).__name__}: {e}. Дані лишилися локально, повторю пізніше.")


def exists(path: str) -> bool:
    if os.path.exists(path):
        return True
    b = backend() if is_synced(path) else None
    if b is None:
        return False
    name = os.path.basename(path)
    if name in _cache:
        return True
    try:
        return b.get(name) is not None
    except Exception:
        return False


# ---------------------------------------------------------------- Storage (картинки)
def storage_enabled() -> bool:
    return bool(SUPABASE_URL and SUPABASE_KEY and BUCKET)


def _headers(extra=None) -> dict:
    # Нові ключі sb_secret_... передаються в apikey. Bearer додаємо лише для старих JWT-ключів (service_role).
    h = {"apikey": SUPABASE_KEY}
    if SUPABASE_KEY.startswith("eyJ"):
        h["Authorization"] = "Bearer " + SUPABASE_KEY
    if extra:
        h.update(extra)
    return h


def _obj_url(key: str, public: bool = False) -> str:
    return f"{SUPABASE_URL}/storage/v1/object/{'public/' if public else ''}{BUCKET}/{urllib.parse.quote(key, safe='/')}"


def public_url(key: str) -> str:
    return _obj_url(key, public=True)


def _open(req, timeout=30) -> bytes:
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.read()
    except urllib.error.HTTPError as e:
        body = e.read()[:300].decode("utf-8", "replace")
        raise RuntimeError(f"Storage HTTP {e.code}: {body}") from None


def new_image_key(owner_id, ext: str) -> str:
    """Ключі в Storage лише з ASCII (кирилиця дає помилку Invalid key)."""
    return f"{owner_id}/{uuid.uuid4().hex[:16]}.{ext}"


def sniff_image(data: bytes):
    if data[:3] == b"\xff\xd8\xff":
        return "jpg", "image/jpeg"
    if data[:8] == b"\x89PNG\r\n\x1a\n":
        return "png", "image/png"
    if data[:4] == b"GIF8":
        return "gif", "image/gif"
    if data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return "webp", "image/webp"
    return "jpg", "image/jpeg"


def upload_image(key: str, data: bytes, content_type: str = "image/jpeg") -> str:
    global LAST_ERROR
    req = urllib.request.Request(_obj_url(key), data=data, method="POST",
                                 headers=_headers({"Content-Type": content_type, "x-upsert": "true"}))
    try:
        _open(req, timeout=60)
    except Exception as e:
        LAST_ERROR = f"{type(e).__name__}: {e}"[:200]
        raise
    LAST_ERROR = ""
    return public_url(key)


def delete_image(key: str):
    req = urllib.request.Request(_obj_url(key), method="DELETE", headers=_headers())
    try:
        _open(req)
    except RuntimeError as e:
        if "404" not in str(e):
            raise


def download(url: str, timeout: int = 30) -> bytes:
    return _open(urllib.request.Request(url, headers=_headers()), timeout=timeout)


# ---------------------------------------------------------------- стан
def status() -> dict:
    b = backend() if DB_URL else None
    return {"db_configured": bool(DB_URL), "db_ok": b is not None, "storage": storage_enabled()}


def status_line() -> str:
    s = status()
    db = "✅ база" if s["db_ok"] else ("❌ база не підключена" if s["db_configured"] else "⚠️ база не налаштована")
    st = "✅ хмара картинок" if s["storage"] else "⚠️ хмара картинок не налаштована"
    line = f"Збереження: {db} · {st}"
    if SUPABASE_URL:
        line += f" · {urllib.parse.urlsplit(SUPABASE_URL).netloc}"
    if LAST_ERROR:
        line += f" · остання помилка хмари: {LAST_ERROR}"
    return line


def log_status():
    s = status()
    log(f"БД: {'підключена' if s['db_ok'] else ('помилка підключення' if s['db_configured'] else 'не налаштована')}; "
        f"Storage: {'бакет ' + BUCKET if s['storage'] else 'не налаштований'}")