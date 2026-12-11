import asyncio
import io
import os
from datetime import datetime
from dotenv import load_dotenv
from telethon import TelegramClient
from telethon.sessions import StringSession
from telethon.tl.functions.messages import GetMessagesReactionsRequest

import accounts
import schedule_rules
import supabase_store as store


load_dotenv()


API_ID_RAW = os.getenv("TG_API_ID", "").strip()
API_HASH = os.getenv("TG_API_HASH", "").strip()


CHATS_FILE = "chats.json"
LABELS_FILE = "chat_labels.json"
SCHEDULE_FILE = "schedule_jobs.json"
HISTORY_FILE = "send_history.json"
LAST_REPORT_FILE = "last_report.json"
QUEUE_FILE = "command_queue.json"
RESULT_FILE = "bot_result.json"
SENT_FILE = "sent_messages.json"

# Підключені клієнти: {"main": TelegramClient, "HR2": TelegramClient, ...}
CLIENTS: dict = {}

# Читання/запис JSON іде через supabase_store: база для чатів, розкладу, каталогів, історії;
# решта файлів (черга команд) лишається локальною.
load_json = store.load_json
save_json = store.save_json


def esc_html(val) -> str:
    s = str(val or "")
    return (
        s.replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
    )


def get_chat_title(chat_ref) -> str:
    key = str(chat_ref)
    labels = load_json(LABELS_FILE, {})
    if isinstance(labels, dict) and key in labels:
        entry = labels[key]
        if isinstance(entry, dict) and entry.get("title"):
            return str(entry["title"])
        if isinstance(entry, str) and entry.strip():
            return entry.strip()
    return key


def save_chat_title(chat_ref, title: str, manual: bool = False):
    key = str(chat_ref)
    labels = load_json(LABELS_FILE, {})
    if not isinstance(labels, dict):
        labels = {}
    existing = labels.get(key)
    if isinstance(existing, dict) and existing.get("manual") and not manual:
        return
    labels[key] = {"title": title.strip(), "manual": manual}
    save_json(LABELS_FILE, labels)


def load_user_catalog(user_id: int):
    name = f"catalog_{user_id}.json"
    if store.exists(name):
        return load_json(name, [])
    return load_json("catalog.json", [])


def append_history(owner_user_id: int, ok_count: int, fail_count: int, posts_count: int, chats_count: int):
    history = load_json(HISTORY_FILE, [])
    if not isinstance(history, list):
        history = []
    now = datetime.now()
    history.append({
        "owner_user_id": owner_user_id,
        "date": now.strftime("%Y-%m-%d"),
        "time": now.strftime("%H:%M:%S"),
        "ok": ok_count,
        "fail": fail_count,
        "posts": posts_count,
        "chats": chats_count,
    })
    save_json(HISTORY_FILE, history[-500:])


def write_result(message: str, extra: dict | None = None):
    payload = {
        "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "message": message,
    }
    if extra:
        payload.update(extra)
    save_json(RESULT_FILE, payload)
    save_json(LAST_REPORT_FILE, payload)


def parse_chat_ref(raw):
    s = str(raw).strip()
    if s.lstrip("-").isdigit():
        return int(s)
    return s


def get_client(account: str | None):
    """Клієнт за іменем акаунта. Порожнє ім'я = main. Якщо акаунт не підключений, повертає None."""
    return CLIENTS.get((account or "main").strip() or "main")


async def refresh_dialogs(client: TelegramClient):
    """Наповнює кеш чатів акаунта. Без цього після перезапуску групи за числовим ID не знаходяться."""
    try:
        await client.get_dialogs()
    except Exception as e:
        print(f"[dialogs] Не вдалося завантажити список чатів: {type(e).__name__}: {e}", flush=True)


async def get_entity_safe(client: TelegramClient, peer):
    try:
        return await client.get_entity(peer)
    except Exception:
        await refresh_dialogs(client)  # одна повторна спроба після оновлення кешу
        return await client.get_entity(peer)


async def sync_chats_from_tg(client: TelegramClient, owner_user_id: int):
    chats = load_json(CHATS_FILE, [])
    updated = 0
    for c in chats:
        try:
            entity = await get_entity_safe(client, parse_chat_ref(c))
            title = (
                getattr(entity, "title", None)
                or getattr(entity, "username", None)
                or " ".join(filter(None, [getattr(entity, "first_name", ""), getattr(entity, "last_name", "")]))
                or str(c)
            )
            save_chat_title(c, str(title), manual=False)
            updated += 1
        except Exception as e:
            print(f"[sync_chats] Не вдалося отримати назву чату {c}: {type(e).__name__}: {e}", flush=True)
    write_result(f"Оновлено назв чатів: <strong>{updated}</strong>")


async def get_image_bytes(img_path: str, cache: dict):
    """Картинка з хмари (URL) завантажується один раз на всю відправку й тримається в пам'яті."""
    if img_path not in cache:
        cache[img_path] = await asyncio.to_thread(store.download, img_path)
    return cache[img_path]


async def send_selected(client: TelegramClient, owner_user_id: int, chat_refs: list, post_ids: list,
                        account: str = "main"):
    catalog = load_user_catalog(owner_user_id)
    posts_map = {str(p.get("id")): p for p in catalog}
    selected_posts = [posts_map[pid] for pid in post_ids if str(pid) in posts_map]

    if not selected_posts:
        write_result("Помилка: обрані пости не знайдено в каталозі.")
        return

    target_chats = chat_refs if chat_refs else load_json(CHATS_FILE, [])
    if not target_chats:
        write_result("Помилка: список чатів для відправки порожній.")
        return

    ok_count = 0
    fail_count = 0
    errors = []  # короткі причини помилок для звіту в панелі
    image_cache = {}
    sent_records = load_json(SENT_FILE, [])
    if not isinstance(sent_records, list):
        sent_records = []

    for c_ref in target_chats:
        peer = parse_chat_ref(c_ref)
        try:
            entity = await get_entity_safe(client, peer)
        except Exception as e:
            print(f"[send:{account}] Помилка доступу до чату {c_ref}: {type(e).__name__}: {e}", flush=True)
            fail_count += len(selected_posts)
            errors.append(f"{get_chat_title(c_ref)}: {type(e).__name__}")
            continue

        for post in selected_posts:
            pid = str(post.get("id"))
            caption = (post.get("text") or "").strip()
            img_path = (post.get("image") or "").strip()
            try:
                if img_path.startswith(("http://", "https://")):
                    data = await get_image_bytes(img_path, image_cache)
                    ext = store.sniff_image(data)[0]
                    file_obj = io.BytesIO(data)
                    file_obj.name = f"photo.{ext}"
                    msg = await client.send_file(entity, file_obj, caption=caption or None)
                elif img_path and os.path.exists(img_path):
                    msg = await client.send_file(entity, img_path, caption=caption or None)
                elif img_path:
                    raise FileNotFoundError("картинку не знайдено (файл зник після деплою; додайте її заново)")
                else:
                    msg = await client.send_message(entity, caption or pid)

                ok_count += 1
                sent_records.append({
                    "owner_user_id": owner_user_id,
                    "account": account,
                    "chat_ref": str(c_ref),
                    "chat_title": get_chat_title(c_ref),
                    "post_id": pid,
                    "msg_id": getattr(msg, "id", None),
                    "sent_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                })
                await asyncio.sleep(1.2)
            except Exception as e:
                print(f"[send:{account}] Не вдалося надіслати '{pid}' у {c_ref}: {type(e).__name__}: {e}", flush=True)
                fail_count += 1
                errors.append(f"{get_chat_title(c_ref)}: {type(e).__name__}")

    save_json(SENT_FILE, sent_records[-200:])
    append_history(owner_user_id, ok_count, fail_count, len(selected_posts), len(target_chats))

    summary = (
        f"Акаунт <strong>{esc_html(account)}</strong>. "
        f"Відправлено: <strong>{ok_count}</strong>, помилок: <strong>{fail_count}</strong> "
        f"(постів: {len(selected_posts)}, чатів: {len(target_chats)})."
    )
    if errors:
        uniq = list(dict.fromkeys(errors))[:8]
        summary += "<br>Причини помилок: " + "; ".join(esc_html(x) for x in uniq)
    print(f"[send_selected:{account}] {summary}", flush=True)
    write_result(summary, {"ok": ok_count, "fail": fail_count})


def report_missing_account(account: str):
    known = ", ".join(sorted(CLIENTS)) or "немає"
    msg = (f"Помилка: акаунт <strong>{esc_html(account)}</strong> не підключений. "
           f"Підключені акаунти: {esc_html(known)}.")
    print(f"[accounts] {msg}", flush=True)
    write_result(msg)


async def collect_stats_report(owner_user_id: int):
    sent_records = load_json(SENT_FILE, [])
    if not isinstance(sent_records, list) or not sent_records:
        write_result("Ще немає надісланих повідомлень для збору статистики переглядів та реакцій.")
        return

    recent = sent_records[-15:]
    lines = []
    total_views = 0
    total_reactions = 0

    for rec in reversed(recent):
        c_ref = rec.get("chat_ref")
        msg_id = rec.get("msg_id")
        pid = rec.get("post_id", "пост")
        cname = rec.get("chat_title") or get_chat_title(c_ref)
        if not msg_id:
            continue

        # звіт збираємо тим акаунтом, який відправляв; якщо його немає, береться main
        client = get_client(rec.get("account")) or get_client("main") or next(iter(CLIENTS.values()), None)
        if client is None:
            continue

        views_str = "—"
        react_count = 0
        try:
            entity = await get_entity_safe(client, parse_chat_ref(c_ref))
            msgs = await client.get_messages(entity, ids=[int(msg_id)])
            m = msgs[0] if msgs else None
            if m:
                if getattr(m, "views", None) is not None:
                    total_views += int(m.views)
                    views_str = str(m.views)
                reactions_obj = getattr(m, "reactions", None)
                if reactions_obj and getattr(reactions_obj, "results", None):
                    for r in reactions_obj.results:
                        react_count += int(getattr(r, "count", 0) or 0)
                else:
                    try:
                        res_r = await client(GetMessagesReactionsRequest(peer=entity, id=[int(msg_id)]))
                        for upd in getattr(res_r, "updates", []):
                            reac = getattr(upd, "reactions", None)
                            if reac and getattr(reac, "results", None):
                                for r in reac.results:
                                    react_count += int(getattr(r, "count", 0) or 0)
                    except Exception:
                        pass
            total_reactions += react_count
        except Exception as e:
            print(f"[report] Помилка збору метрик для {cname} ({msg_id}): {type(e).__name__}: {e}", flush=True)

        lines.append(
            f"• <strong>{esc_html(cname)}</strong> — <code>{esc_html(pid)}</code>: "
            f"👁 переглядів: <strong>{esc_html(views_str)}</strong>, ❤️ реакцій: <strong>{react_count}</strong>"
        )

    header = (
        f"<div><strong>Разом по останніх {len(lines)} відправках:</strong> "
        f"👁 <strong>{total_views}</strong> переглядів · ❤️ <strong>{total_reactions}</strong> реакцій</div><br>"
    )
    html_report = header + "<br>".join(lines) if lines else "Немає даних для звіту."
    write_result(html_report, {"views": total_views, "reactions": total_reactions})
    print("[report] Звіт переглядів та реакцій оновлено.", flush=True)


async def process_queue():
    queue = load_json(QUEUE_FILE, [])
    if not isinstance(queue, list) or not queue:
        return

    save_json(QUEUE_FILE, [])
    for cmd in queue:
        if not isinstance(cmd, dict):
            continue
        action = cmd.get("action")
        owner_id = int(cmd.get("owner_user_id") or 0)
        account = (cmd.get("account") or "main").strip() or "main"

        if action == "send_custom":
            client = get_client(account)
            if client is None:
                report_missing_account(account)
                continue
            await send_selected(
                client,
                owner_user_id=owner_id,
                chat_refs=cmd.get("chats", []),
                post_ids=cmd.get("posts", []),
                account=account,
            )
        elif action == "sync_chats":
            client = get_client(account) or get_client("main") or next(iter(CLIENTS.values()), None)
            if client is not None:
                await sync_chats_from_tg(client, owner_user_id=owner_id)
        elif action == "report":
            await collect_stats_report(owner_user_id=owner_id)


async def process_schedule(now=None):
    """Розклад за днями тижня / датою / щодня, час за Києвом (див. schedule_rules.py)."""
    jobs = load_json(SCHEDULE_FILE, [])
    if not isinstance(jobs, list) or not jobs:
        return

    for job, key in schedule_rules.due_jobs([j for j in jobs if isinstance(j, dict)], now):
        schedule_rules.mark_done(job, key)  # позначаємо ДО відправки, щоб не було дублів
        owner_id = int(job.get("owner_user_id") or 0)
        account = (job.get("account") or "main").strip() or "main"
        print(f"[schedule] Запуск: {schedule_rules.describe(job)} ({key}), акаунт {account}", flush=True)
        client = get_client(account)
        if client is None:
            report_missing_account(account)
            continue
        await send_selected(
            client,
            owner_user_id=owner_id,
            chat_refs=job.get("chats", []),
            post_ids=job.get("posts", []),
            account=account,
        )


async def connect_accounts() -> dict:
    """Підключає всі акаунти зі змінних середовища. Недійсна сесія одного акаунта не зупиняє інші."""
    sessions = accounts.load_sessions()
    if not API_ID_RAW or not API_HASH or not sessions:
        raise RuntimeError("Не задані TG_API_ID, TG_API_HASH або жодна сесія "
                           "(TG_SESSION_STRING / TG_SESSION_STRING_<ім'я>) у змінних середовища.")

    info = {}
    for acc_id, session in sessions.items():
        client = TelegramClient(StringSession(session), int(API_ID_RAW), API_HASH)
        try:
            await client.connect()
            if not await client.is_user_authorized():
                print(f"[accounts] Акаунт {acc_id}: сесія недійсна, пропускаю. Створіть нову сесію.", flush=True)
                await client.disconnect()
                continue
            me = await client.get_me()
            name = (getattr(me, "first_name", "") or "").strip() or "без імені"
            uname = getattr(me, "username", None)
            info[acc_id] = f"{name}" + (f" @{uname}" if uname else "") + f" (id {getattr(me, 'id', '?')})"
            CLIENTS[acc_id] = client
            print(f"[accounts] Підключено {acc_id}: {info[acc_id]}", flush=True)
            await refresh_dialogs(client)
        except Exception as e:
            print(f"[accounts] Акаунт {acc_id}: не вдалося підключитися: {type(e).__name__}: {e}", flush=True)

    accounts.save_info(info)
    if not CLIENTS:
        raise RuntimeError("Жоден Telegram-акаунт не підключився. Перевірте TG_SESSION_STRING та інші сесії.")
    return CLIENTS


async def main():
    store.log_status()
    await connect_accounts()
    print(f"[poster_userbot] Запущено. Акаунтів підключено: {len(CLIENTS)} ({', '.join(CLIENTS)})", flush=True)

    while True:
        try:
            await process_queue()
            await process_schedule()
        except Exception as e:
            print(f"[poster_userbot] Помилка в циклі: {type(e).__name__}: {e}", flush=True)
        await asyncio.sleep(2)


if __name__ == "__main__":
    asyncio.run(main())