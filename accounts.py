"""
Список Telegram-акаунтів для відправки. Береться зі змінних середовища (значення сесій НЕ показуються):

  TG_SESSION_STRING          -> акаунт "main" (основний, як і раніше)
  TG_SESSION_STRING_HR2      -> акаунт "HR2"
  TG_SESSION_STRING_ANNA     -> акаунт "ANNA"
  ...будь-яка кількість змінних із префіксом TG_SESSION_STRING_

Імена акаунтів: літери, цифри, підкреслення. Ім'я = частина після TG_SESSION_STRING_.
Для всіх акаунтів використовуються однакові TG_API_ID і TG_API_HASH.

Файл accounts_info.json (id -> ім'я з Telegram) пише poster_userbot.py після підключення;
вебпанель використовує його лише для підписів у списку.
"""
import json
import os

PREFIX = "TG_SESSION_STRING_"
INFO_FILE = "accounts_info.json"


def load_sessions() -> dict:
    """{'main': '<рядок сесії>', 'HR2': '...'}. Лише непорожні значення."""
    out = {}
    main = os.getenv("TG_SESSION_STRING", "").strip()
    if main:
        out["main"] = main
    for key, val in os.environ.items():
        if key.startswith(PREFIX) and val.strip():
            name = key[len(PREFIX):].strip()
            if name and name.replace("_", "").isalnum() and name.lower() != "main":
                out[name] = val.strip()
    return out


def account_ids() -> list:
    """Імена акаунтів без значень сесій: main першим, решта за алфавітом."""
    ids = list(load_sessions().keys())
    return sorted(ids, key=lambda x: (x != "main", x.lower()))


def load_info() -> dict:
    try:
        with open(INFO_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
            return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def save_info(info: dict):
    tmp = INFO_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(info, f, ensure_ascii=False, indent=2)
    os.replace(tmp, INFO_FILE)


def label(acc_id: str) -> str:
    """Підпис для вебу: 'main — Anna (id 123)' або просто 'main'."""
    name = load_info().get(acc_id)
    return f"{acc_id} — {name}" if name else acc_id