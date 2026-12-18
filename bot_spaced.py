import os
import json
import logging
import threading
from http.server import HTTPServer, BaseHTTPRequestHandler
from datetime import datetime, timezone, timedelta
import httpx
from dotenv import load_dotenv
from telegram import (
    Update,
    ReplyKeyboardMarkup,
    InlineKeyboardMarkup,
    InlineKeyboardButton,
    BotCommand,
)
from telegram.error import Conflict
from telegram.ext import (
    ApplicationBuilder,
    MessageHandler,
    CommandHandler,
    CallbackQueryHandler,
    ContextTypes,
    filters,
)

logging.basicConfig(
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    level=logging.INFO,
    handlers=[
        logging.FileHandler("all_bot.log", encoding="utf-8"),
        logging.StreamHandler(),
    ],
)
logging.getLogger("httpx").setLevel(logging.WARNING)
logger = logging.getLogger(__name__)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
load_dotenv(os.path.join(BASE_DIR, ".env"))

TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
ALLOWED_GROUP_ID = int(os.getenv("TELEGRAM_CHAT_ID", "0"))
USERS_FILE = os.path.join(BASE_DIR, "users.json")
DEFAULT_QUEUE = "5.1"
OWNER_USERNAME = "x_bipol9rka_x"

TIME_SERIES_URL = "https://off.energy.mk.ua/api/v2/schedule/time-series"
QUEUES_URL = "https://off.energy.mk.ua/api/v2/outage-queue/by-type/3"
ACTIVE_SCHEDULE_URL = "https://off.energy.mk.ua/api/v2/schedule/active"

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Accept": "application/json, text/plain, */*",
    "Origin": "https://off.energy.mk.ua",
    "Referer": "https://off.energy.mk.ua/",
}

VALID_QUEUES = [
    "1.1", "1.2",
    "2.1", "2.2",
    "3.1", "3.2",
    "4.1", "4.2",
    "5.1", "5.2",
    "6.1", "6.2",
]

MAIN_MENU = [
    ["💡 Свет сейчас", "📅 Сегодня"],
    ["📆 Завтра", "🏠 Очередь"],
    ["📖 Справка", "👨‍💻 Владелец"],
]

QUEUES_MENU = [
    ["1.1", "1.2", "2.1", "2.2"],
    ["3.1", "3.2", "4.1", "4.2"],
    ["5.1", "5.2", "6.1", "6.2"],
    ["🔙 Назад"],
]

STATUS_LABELS = {
    "ON": ("🟢", "Есть свет"),
    "OFF": ("🔴", "Света нет (плановое)"),
    "CURRENT_OFF": ("🔴", "Света нет (актуальное)"),
    "POSSIBLE_ON": ("🟡", "Электроснабжение возможно"),
    "POSSIBLE_OFF": ("⚪️", "Отключение возможно"),
}

last_schedule_hash = None
cached_schedule_data = None
sent_15min_alerts: set[str] = set()
debug_logged = False


class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-type", "text/plain; charset=utf-8")
        self.end_headers()
        self.wfile.write(b"OK")

    def log_message(self, format, *args):
        return


def start_health_server() -> None:
    port_str = os.getenv("PORT")
    if not port_str:
        return
    try:
        port = int(port_str)
        server = HTTPServer(("0.0.0.0", port), HealthHandler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        logger.info(f"HTTP health-сервер запущен на порту {port}")
    except Exception as e:
        logger.warning(f"Не удалось запустить HTTP-сервер: {e}")


def load_users() -> dict:
    if not os.path.exists(USERS_FILE):
        return {}
    try:
        with open(USERS_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
            cleaned = {}
            for uid, val in data.items():
                if isinstance(val, dict):
                    cleaned[str(uid)] = val.get("queue", DEFAULT_QUEUE)
                else:
                    cleaned[str(uid)] = str(val)
            return cleaned
    except Exception:
        return {}


def save_user(chat_id: int, queue: str) -> None:
    users = load_users()
    users[str(chat_id)] = queue
    with open(USERS_FILE, "w", encoding="utf-8") as f:
        json.dump(users, f, ensure_ascii=False, indent=2)


def is_new_user(chat_id: int) -> bool:
    return str(chat_id) not in load_users()


def get_kyiv_now() -> datetime:
    kyiv_tz = timezone(timedelta(hours=2))
    return datetime.now(kyiv_tz)


def slot_id_to_range(slot_id: int) -> tuple[str, str]:
    start_min = (slot_id - 1) * 30
    end_min = slot_id * 30
    sh, sm = divmod(start_min, 60)
    eh, em = divmod(end_min, 60)
    start_str = f"{sh:02d}:{sm:02d}"
    end_str = "24:00" if eh == 24 else f"{eh:02d}:{em:02d}"
    return start_str, end_str


def map_api_status(item: dict | str) -> str:
    if isinstance(item, dict):
        raw_type = (
            item.get("type")
            or item.get("status")
            or item.get("outage_type_id")
            or item.get("state")
            or ""
        )
    else:
        raw_type = item

    st = str(raw_type or "").upper().strip()

    if st in ("ON", "CONNECTED", "LIGHT", "0"):
        return "ON"
    if st in ("OFF", "DISCONNECTED", "PLANNED_OFF", "SCHEDULED", "OUTAGE", "1"):
        return "OFF"
    if st in ("ACTIVE_OFF", "EMERGENCY", "CURRENT", "CURRENT_OFF", "ACTUAL_OFF", "3"):
        return "CURRENT_OFF"
    if st in ("PROBABLY_ON", "POSSIBLE_ON", "SWITCHING", "2"):
        return "POSSIBLE_ON"
    if st in ("PROBABLE_OFF", "POSSIBLE_OFF", "MAYBE", "POSSIBLE", "PROBABLE", "4", "5"):
        return "POSSIBLE_OFF"

    if st:
        logger.warning(f"Неизвестный статус из API: {raw_type!r} (item={item})")
    return "ON"


def resolve_queue_id(queues_list: list, series: list, user_queue: str) -> int | None:
    for q in queues_list:
        if isinstance(q, dict):
            q_name = str(q.get("name", "")).strip()
            if q_name == user_queue or user_queue in q_name:
                if q.get("id") is not None:
                    return int(q["id"])

    unique_ids = sorted({
        int(item["outage_queue_id"])
        for item in series
        if isinstance(item, dict) and item.get("outage_queue_id") is not None
    })

    if user_queue in VALID_QUEUES:
        idx = VALID_QUEUES.index(user_queue)
        if len(unique_ids) == 12:
            return unique_ids[idx]
        if unique_ids:
            base_id = unique_ids[0]
            if base_id % 2 == 0:
                base_id -= 1
            return base_id + idx

    return None


def build_full_day_timeline(
    series: list[dict],
    target_queue_id: int | None,
    time_map: dict[int, tuple[str, str]],
) -> list[tuple[str, str, str]]:
    slot_status = {i: "ON" for i in range(1, 49)}

    if target_queue_id is not None:
        for item in series:
            if not isinstance(item, dict):
                continue
            q_id = item.get("outage_queue_id")
            if q_id is not None and int(q_id) == int(target_queue_id):
                ts_id = item.get("time_series_id")
                if ts_id is not None and 1 <= int(ts_id) <= 48:
                    slot_status[int(ts_id)] = map_api_status(item)

    has_explicit_probable = any(
        st in ("PROBABLE", "POSSIBLE_ON", "POSSIBLE_OFF") for st in slot_status.values()
    )
    if not has_explicit_probable:
        original = dict(slot_status)
        for i in range(1, 49):
            if original[i] == "ON":
                prev_off = (i > 1 and original[i - 1] in ("OFF", "CURRENT_OFF"))
                next_off = (i < 48 and original[i + 1] in ("OFF", "CURRENT_OFF"))
                if prev_off or next_off:
                    slot_status[i] = "POSSIBLE_ON"

    raw_intervals = []
    for i in range(1, 49):
        s_start, s_end = time_map.get(i) or slot_id_to_range(i)
        raw_intervals.append((s_start, s_end, slot_status[i]))

    merged = []
    cur_start, cur_end, cur_st = raw_intervals[0]
    for nxt_start, nxt_end, nxt_st in raw_intervals[1:]:
        if cur_end == nxt_start and cur_st == nxt_st:
            cur_end = nxt_end
        else:
            merged.append((cur_start, cur_end, cur_st))
            cur_start, cur_end, cur_st = nxt_start, nxt_end, nxt_st
    merged.append((cur_start, cur_end, cur_st))
    return merged


async def fetch_schedule_data() -> dict | None:
    global cached_schedule_data
    try:
        async with httpx.AsyncClient(timeout=15.0, headers=HEADERS, verify=False) as client:
            r_active = await client.get(ACTIVE_SCHEDULE_URL)
            r_active.raise_for_status()
            active_data = r_active.json()

            times_data = []
            queues_data = []
            for q_url in (QUEUES_URL, "https://off.energy.mk.ua/api/outage-queue/by-type/3"):
                try:
                    r_q = await client.get(q_url)
                    if r_q.status_code == 200:
                        queues_data = r_q.json()
                        break
                except Exception:
                    pass

            for t_url in (TIME_SERIES_URL, "https://off.energy.mk.ua/api/schedule/time-series"):
                try:
                    r_t = await client.get(t_url)
                    if r_t.status_code == 200:
                        times_data = r_t.json()
                        break
                except Exception:
                    pass

            result = {
                "times": times_data,
                "queues": queues_data,
                "active": active_data,
            }
            cached_schedule_data = result
            return result
    except Exception as e:
        logger.error(f"Ошибка получения графика: {e}")
        return cached_schedule_data


def parse_schedules(data: dict, user_queue: str) -> list[dict]:
    global debug_logged
    queues_list = data.get("queues", [])
    times_list = data.get("times", [])
    active_raw = data.get("active", [])

    if isinstance(active_raw, dict):
        active_list = active_raw.get("data", [active_raw])
    else:
        active_list = active_raw

    if isinstance(queues_list, dict):
        queues_list = queues_list.get("data", [])
    if isinstance(times_list, dict):
        times_list = times_list.get("data", [])

    logger.info(f"RAW_ACTIVE: {str(active_list)[:800]}")
    logger.info(f"RAW_QUEUES: {str(queues_list)[:400]}")

    if not debug_logged:
        debug_logged = True
        logger.info(f"DEBUG API queues={queues_list[:4]}")
        logger.info(f"DEBUG API active count={len(active_list)}")
        for idx, item in enumerate(active_list[:3]):
            if isinstance(item, dict):
                s_sample = item.get("series", [])[:3]
                logger.info(
                    f"DEBUG active[{idx}] from={item.get('from')} to={item.get('to')} "
                    f"type={item.get('type')} series_len={len(item.get('series', []))} sample={s_sample}"
                )

    time_map = {}
    for t in times_list:
        if isinstance(t, dict):
            s = str(t.get("start", ""))[:5]
            e = str(t.get("end", ""))[:5]
            if s and e:
                if e == "00:00":
                    e = "24:00"
                time_map[t.get("id")] = (s, e)

    kyiv_tz = timezone(timedelta(hours=2))
    parsed_days = []

    for sched in active_list:
        if not isinstance(sched, dict):
            continue

        date_obj = None
        from_str = sched.get("from", "")
        if from_str:
            try:
                dt_utc = datetime.fromisoformat(from_str.replace("Z", "+00:00"))
                dt_kyiv = dt_utc.astimezone(kyiv_tz)
                if dt_kyiv.hour >= 22:
                    dt_kyiv = dt_kyiv + timedelta(hours=3)
                date_obj = dt_kyiv
            except Exception:
                pass

        series = sched.get("series", [])
        target_queue_id = resolve_queue_id(queues_list, series, user_queue)
        timeline = build_full_day_timeline(series, target_queue_id, time_map)
        parsed_days.append({
            "date_obj": date_obj,
            "date_str": date_obj.strftime("%d.%m.%Y") if date_obj else "",
            "timeline": timeline,
        })

    parsed_days.sort(key=lambda x: x["date_obj"] or datetime.min.replace(tzinfo=kyiv_tz))
    return parsed_days


def get_today_and_tomorrow(parsed_days: list[dict]) -> tuple[dict | None, dict | None]:
    now_kyiv = get_kyiv_now()
    today_str = now_kyiv.strftime("%d.%m.%Y")
    tomorrow_str = (now_kyiv + timedelta(days=1)).strftime("%d.%m.%Y")

    today_data = next((d for d in parsed_days if d.get("date_str") == today_str), None)
    tomorrow_data = next((d for d in parsed_days if d.get("date_str") == tomorrow_str), None)

    if not today_data and parsed_days:
        today_data = parsed_days[0]
    return today_data, tomorrow_data


def format_minutes(total_mins: int) -> str:
    if total_mins <= 0:
        return ""
    h, m = divmod(total_mins, 60)
    if h and m:
        return f"{h}ч {m}м"
    if h:
        return f"{h}ч"
    return f"{m}м"


def calc_duration_short(start_str: str, end_str: str) -> str:
    sh, sm = map(int, start_str.split(":"))
    eh, em = map(int, end_str.split(":"))
    return format_minutes((eh * 60 + em) - (sh * 60 + sm))


def format_day_schedule(
    day_data: dict,
    user_queue: str,
    title_prefix: str = "📅 Сегодня",
    next_day_data: dict | None = None,
) -> str:
    date_part = f" • {day_data['date_str']}" if day_data.get("date_str") else ""
    lines = [
        f"<b>{title_prefix}{date_part}</b>",
        f"🔌 Черга: <b>{user_queue}</b>",
        "",
    ]

    timeline = day_data["timeline"]
    off_mins = 0
    rows = []

    for start, end, st in timeline:
        emoji, label = STATUS_LABELS.get(st, ("🟢", "Есть свет"))
        if st in ("PROBABLE", "POSSIBLE_ON", "POSSIBLE_OFF"):
            dur_str = ""
        else:
            dur = calc_duration_short(start, end)
            dur_str = f" <i>({dur})</i>" if dur else ""
        rows.append(f"{emoji} <code>{start}–{end}</code> • {label}{dur_str}")

        if st in ("OFF", "CURRENT_OFF"):
            sh, sm = map(int, start.split(":"))
            eh, em = map(int, end.split(":"))
            off_mins += (eh * 60 + em) - (sh * 60 + sm)

    if next_day_data and timeline:
        _, last_end, last_st = timeline[-1]
        next_tl = next_day_data.get("timeline", [])
        if last_end == "24:00" and last_st != "ON" and next_tl:
            n_start, n_end, n_st = next_tl[0]
            if n_start == "00:00" and n_st == last_st:
                rows.append(f"   ↳ <i>до {n_end} завтра</i>")

    lines.extend(rows)
    lines.append("")

    if off_mins > 0:
        lines.append(f"⏱ Без света: <b>{format_minutes(off_mins)}</b>")
    else:
        lines.append("✨ <b>Без отключений!</b>")

    return "\n".join(lines)


def build_status_card(parsed_days: list[dict], user_queue: str) -> tuple[str, InlineKeyboardMarkup | None]:
    inline_kb = InlineKeyboardMarkup([
        [InlineKeyboardButton(f"📅 Черга {user_queue}", callback_data=f"show_sched:{user_queue}")]
    ])

    today, _ = get_today_and_tomorrow(parsed_days)
    if not today:
        return f"🔌 Черга: <b>{user_queue}</b>\n\nДанные сейчас недоступны.", inline_kb

    now_kyiv = get_kyiv_now()
    now_str = now_kyiv.strftime("%H:%M")

    timeline = today["timeline"]

    current_idx = None
    for idx, (start, end, st) in enumerate(timeline):
        if start <= now_str < end:
            current_idx = idx
            break

    if current_idx is None:
        return format_day_schedule(today, user_queue, "📅 Сегодня"), None

    c_start, c_end, c_st = timeline[current_idx]

    until_time = c_end
    if c_st in ("ON", "PROBABLE", "POSSIBLE_ON", "POSSIBLE_OFF"):
        for j in range(current_idx + 1, len(timeline)):
            n_start, n_end, n_st = timeline[j]
            if n_st in ("OFF", "CURRENT_OFF"):
                until_time = n_start
                break
            until_time = n_end
    else:
        for j in range(current_idx + 1, len(timeline)):
            n_start, n_end, n_st = timeline[j]
            if n_st not in ("OFF", "CURRENT_OFF"):
                until_time = n_start
                break
            until_time = n_end

    if c_st == "ON":
        status_line = f"🟢 <b>{user_queue}:</b> Электроснабжение есть до {until_time}"
    elif c_st in ("PROBABLE", "POSSIBLE_ON"):
        status_line = f"🟡 <b>{user_queue}:</b> Электроснабжение возможно до {until_time}"
    elif c_st == "POSSIBLE_OFF":
        status_line = f"⚪️ <b>{user_queue}:</b> Отключение возможно до {until_time}"
    else:
        status_line = f"🔴 <b>{user_queue}:</b> Отключение света до {until_time}"

    text = (
        f"🕒 {c_start} - {c_end}\n\n"
        f"{status_line}"
    )
    return text, inline_kb


async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    chat_id = update.effective_chat.id
    first_time = is_new_user(chat_id)
    users = load_users()
    queue = users.get(str(chat_id))

    if not queue:
        queue = DEFAULT_QUEUE
        save_user(chat_id, queue)

    keyboard = ReplyKeyboardMarkup(MAIN_MENU, resize_keyboard=True)

    if first_time:
        inline_kb = InlineKeyboardMarkup([
            [InlineKeyboardButton("🔍 Узнать очередь по адресу", url="https://off.energy.mk.ua/")]
        ])
        await update.message.reply_text(
            "👋 <b>Привет! Я бот графиков отключения света (Николаев и область).</b>\n\n"
            "• Показываю, есть ли свет сейчас, и график на сегодня/завтра\n"
            "• <b>Сам присылаю</b> новый график при обновлении на сайте\n"
            "• <b>Предупреждаю за 15 минут</b> до отключения света\n\n"
            f"🏠 Текущая очередь: <b>{queue}</b>\n"
            "Нажмите <b>«🏠 Очередь»</b> в меню внизу, чтобы выбрать свою (или напишите её номер, например: <code>3.1</code>).",
            reply_markup=keyboard,
            parse_mode="HTML",
        )
        await update.message.reply_text(
            "Не знаете свою очередь? Проверьте на сайте:",
            reply_markup=inline_kb,
        )
        return

    data = await fetch_schedule_data()
    if not data:
        await update.message.reply_text(
            "❌ Сайт облэнерго не отвечает. Попробуйте позже.",
            reply_markup=keyboard,
        )
        return

    parsed_days = parse_schedules(data, queue)
    today_data, tomorrow_data = get_today_and_tomorrow(parsed_days)
    if not today_data:
        await update.message.reply_text(
            f"📅 График для очереди <b>{queue}</b> ещё не опубликован.",
            reply_markup=keyboard,
            parse_mode="HTML",
        )
        return

    msg = format_day_schedule(today_data, queue, "📅 Сегодня", tomorrow_data)
    await update.message.reply_text(msg, reply_markup=keyboard, parse_mode="HTML")


async def cmd_schedule(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    chat_id = update.effective_chat.id
    users = load_users()
    queue = users.get(str(chat_id), DEFAULT_QUEUE)
    if str(chat_id) not in users:
        save_user(chat_id, queue)

    keyboard = ReplyKeyboardMarkup(MAIN_MENU, resize_keyboard=True)
    data = await fetch_schedule_data()
    if not data:
        await update.message.reply_text(
            "❌ Сайт облэнерго не отвечает. Попробуйте позже.",
            reply_markup=keyboard,
        )
        return

    parsed_days = parse_schedules(data, queue)
    today_data, tomorrow_data = get_today_and_tomorrow(parsed_days)
    if not today_data:
        await update.message.reply_text(
            f"📅 График для очереди <b>{queue}</b> ещё не опубликован.",
            reply_markup=keyboard,
            parse_mode="HTML",
        )
        return

    msg = format_day_schedule(today_data, queue, "📅 Сегодня", tomorrow_data)
    await update.message.reply_text(msg, reply_markup=keyboard, parse_mode="HTML")


async def cmd_tomorrow(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    chat_id = str(update.effective_chat.id)
    queue = load_users().get(chat_id, DEFAULT_QUEUE)
    keyboard = ReplyKeyboardMarkup(MAIN_MENU, resize_keyboard=True)

    data = await fetch_schedule_data()
    if not data:
        await update.message.reply_text("❌ Сайт облэнерго не отвечает.", reply_markup=keyboard)
        return

    parsed_days = parse_schedules(data, queue)
    _, tomorrow_data = get_today_and_tomorrow(parsed_days)
    if not tomorrow_data:
        await update.message.reply_text(
            f"📆 График на завтра для очереди <b>{queue}</b> ещё не опубликован.",
            reply_markup=keyboard,
            parse_mode="HTML",
        )
        return

    msg = format_day_schedule(tomorrow_data, queue, "📆 Завтра")
    await update.message.reply_text(msg, reply_markup=keyboard, parse_mode="HTML")


async def cmd_status(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    chat_id = str(update.effective_chat.id)
    queue = load_users().get(chat_id, DEFAULT_QUEUE)
    keyboard = ReplyKeyboardMarkup(MAIN_MENU, resize_keyboard=True)

    data = await fetch_schedule_data()
    if not data:
        await update.message.reply_text("❌ Сайт облэнерго не отвечает.", reply_markup=keyboard)
        return

    parsed_days = parse_schedules(data, queue)
    msg, inline_kb = build_status_card(parsed_days, queue)
    await update.message.reply_text(
        msg,
        reply_markup=inline_kb or keyboard,
        parse_mode="HTML",
    )


async def handle_inline_schedule(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    await query.answer()

    chat_id = str(query.from_user.id)
    parts = (query.data or "").split(":", 1)
    queue = parts[1] if len(parts) > 1 and parts[1] in VALID_QUEUES else load_users().get(chat_id, DEFAULT_QUEUE)

    data = await fetch_schedule_data()
    if not data:
        await query.message.reply_text("❌ Сайт облэнерго не отвечает.")
        return

    parsed_days = parse_schedules(data, queue)
    today_data, tomorrow_data = get_today_and_tomorrow(parsed_days)
    if not today_data:
        await query.message.reply_text(
            f"📅 График для очереди <b>{queue}</b> ещё не опубликован.",
            parse_mode="HTML",
        )
        return

    msg = format_day_schedule(today_data, queue, "📅 Сегодня", tomorrow_data)

    buttons = [[InlineKeyboardButton("💡 Вернуться к статусу сейчас", callback_data=f"show_now:{queue}")]]
    if tomorrow_data:
        buttons.insert(0, [InlineKeyboardButton("📆 Посмотреть на завтра", callback_data=f"show_tomorrow:{queue}")])

    await query.edit_message_text(
        text=msg,
        reply_markup=InlineKeyboardMarkup(buttons),
        parse_mode="HTML",
    )


async def handle_inline_tomorrow(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    await query.answer()

    chat_id = str(query.from_user.id)
    parts = (query.data or "").split(":", 1)
    queue = parts[1] if len(parts) > 1 and parts[1] in VALID_QUEUES else load_users().get(chat_id, DEFAULT_QUEUE)

    data = await fetch_schedule_data()
    if not data:
        await query.message.reply_text("❌ Сайт облэнерго не отвечает.")
        return

    parsed_days = parse_schedules(data, queue)
    _, tomorrow_data = get_today_and_tomorrow(parsed_days)
    if not tomorrow_data:
        await query.answer("График на завтра ещё не опубликован", show_alert=True)
        return

    msg = format_day_schedule(tomorrow_data, queue, "📆 Завтра")
    buttons = [
        [InlineKeyboardButton("📅 Вернуться на сегодня", callback_data=f"show_sched:{queue}")],
        [InlineKeyboardButton("💡 Статус сейчас", callback_data=f"show_now:{queue}")],
    ]
    await query.edit_message_text(
        text=msg,
        reply_markup=InlineKeyboardMarkup(buttons),
        parse_mode="HTML",
    )


async def handle_inline_now(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    await query.answer()

    chat_id = str(query.from_user.id)
    parts = (query.data or "").split(":", 1)
    queue = parts[1] if len(parts) > 1 and parts[1] in VALID_QUEUES else load_users().get(chat_id, DEFAULT_QUEUE)

    data = await fetch_schedule_data()
    if not data:
        await query.message.reply_text("❌ Сайт облэнерго не отвечает.")
        return

    parsed_days = parse_schedules(data, queue)
    msg, inline_kb = build_status_card(parsed_days, queue)
    await query.edit_message_text(
        text=msg,
        reply_markup=inline_kb,
        parse_mode="HTML",
    )


async def cmd_my_queues(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    chat_id = str(update.effective_chat.id)
    queue = load_users().get(chat_id, DEFAULT_QUEUE)
    keyboard = ReplyKeyboardMarkup(QUEUES_MENU, resize_keyboard=True)
    inline_kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("🔍 Узнать очередь по адресу", url="https://off.energy.mk.ua/")]
    ])

    await update.message.reply_text(
        f"🏠 Текущая очередь: <b>{queue}</b>\n\n"
        "Выберите свою очередь кнопкой ниже или напишите номер (например: <code>3.1</code>):",
        reply_markup=keyboard,
        parse_mode="HTML",
    )
    await update.message.reply_text(
        "Не знаете свою очередь? Проверьте на сайте:",
        reply_markup=inline_kb,
    )


async def cmd_help(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    keyboard = ReplyKeyboardMarkup(MAIN_MENU, resize_keyboard=True)
    text = (
        "📖 <b>Краткая справка</b>\n\n"
        "1️⃣ Нажмите <b>«🏠 Очередь»</b> и выберите свою (или отправьте цифры, например: <code>5.1</code>).\n"
        "2️⃣ Смотрите статус через <b>«💡 Свет сейчас»</b> и <b>«📅 Сегодня»</b>.\n"
        "3️⃣ Бот сам пришлёт новый график, как только облэнерго его обновит, и напомнит за <b>15 минут</b> до отключения.\n\n"
        "<b>Цвета:</b>\n"
        "🟢 <b>Есть свет</b> — подача по графику\n"
        "🔴 <b>Света нет</b> — отключение\n"
        "🟡 <b>Возможно</b> — ±30 мин на смену очередей\n"
        "⚪️ <b>Отключение возможно</b> — вероятная зона\n\n"
        f"👨‍💻 Владелец: @{OWNER_USERNAME}"
    )
    await update.message.reply_text(text, reply_markup=keyboard, parse_mode="HTML")


async def cmd_owner(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    inline_kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("✉️ Написать владельцу", url=f"https://t.me/{OWNER_USERNAME}")]
    ])
    await update.message.reply_text(
        "👨‍💻 <b>Связь с владельцем</b>\n\n"
        f"По всем вопросам и предложениям пишите: @{OWNER_USERNAME}",
        reply_markup=inline_kb,
        parse_mode="HTML",
    )


async def set_queue(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    queue = update.message.text.strip().replace(",", ".")
    keyboard = ReplyKeyboardMarkup(MAIN_MENU, resize_keyboard=True)

    if queue not in VALID_QUEUES:
        await update.message.reply_text(
            f"⚠️ Очереди <b>{queue}</b> не существует.\n"
            f"Выберите вариант из списка: <code>{', '.join(VALID_QUEUES)}</code>",
            parse_mode="HTML",
        )
        return

    chat_id = update.effective_chat.id
    save_user(chat_id, queue)

    data = await fetch_schedule_data()
    if data:
        parsed_days = parse_schedules(data, queue)
        today_data, tomorrow_data = get_today_and_tomorrow(parsed_days)
        if today_data:
            msg = format_day_schedule(today_data, queue, "📅 Сегодня", tomorrow_data)
            await update.message.reply_text(
                f"✅ Выбрана очередь <b>{queue}</b>\n\n{msg}",
                reply_markup=keyboard,
                parse_mode="HTML",
            )
            return

    await update.message.reply_text(
        f"✅ Очередь <b>{queue}</b> сохранена!",
        reply_markup=keyboard,
        parse_mode="HTML",
    )


async def back_to_menu(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    keyboard = ReplyKeyboardMarkup(MAIN_MENU, resize_keyboard=True)
    await update.message.reply_text("📋 Главное меню:", reply_markup=keyboard)


async def unknown_message(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    keyboard = ReplyKeyboardMarkup(MAIN_MENU, resize_keyboard=True)
    await update.message.reply_text(
        "🤔 Не понял сообщение.\n"
        "Выберите кнопку в меню внизу или напишите номер очереди (например: <code>5.1</code>).",
        reply_markup=keyboard,
        parse_mode="HTML",
    )


async def check_power_job(context: ContextTypes.DEFAULT_TYPE) -> None:
    global last_schedule_hash
    data = await fetch_schedule_data()
    if not data:
        return

    current_hash = json.dumps(data.get("active"), ensure_ascii=False, sort_keys=True)
    if current_hash != last_schedule_hash:
        if last_schedule_hash is None:
            last_schedule_hash = current_hash
            logger.info("Начальный график успешно загружен и сохранён.")
            return

        last_schedule_hash = current_hash
        users = load_users()
        for chat_id, queue in users.items():
            try:
                parsed_days = parse_schedules(data, queue)
                today_data, tomorrow_data = get_today_and_tomorrow(parsed_days)
                if not today_data:
                    continue
                msg = format_day_schedule(today_data, queue, "🔄 Обновление графика!", tomorrow_data)
                await context.bot.send_message(
                    chat_id=int(chat_id),
                    text=msg,
                    parse_mode="HTML",
                )
            except Exception as e:
                logger.warning(f"Не удалось отправить пользователю {chat_id}: {e}")


async def check_15min_reminder_job(context: ContextTypes.DEFAULT_TYPE) -> None:
    global sent_15min_alerts
    data = cached_schedule_data or await fetch_schedule_data()
    if not data:
        return

    now_kyiv = get_kyiv_now()
    today_date_str = now_kyiv.strftime("%Y-%m-%d")
    now_mins = now_kyiv.hour * 60 + now_kyiv.minute
    target_mins = now_mins + 15

    if len(sent_15min_alerts) > 1000:
        sent_15min_alerts = {k for k in sent_15min_alerts if k.startswith(today_date_str)}

    users = load_users()
    for chat_id, queue in users.items():
        try:
            parsed_days = parse_schedules(data, queue)
            today, _ = get_today_and_tomorrow(parsed_days)
            if not today:
                continue

            timeline = today["timeline"]

            for idx, (start, end, st) in enumerate(timeline):
                if st not in ("OFF", "CURRENT_OFF"):
                    continue

                if idx > 0 and timeline[idx - 1][2] in ("OFF", "CURRENT_OFF"):
                    continue

                sh, sm = map(int, start.split(":"))
                slot_start_mins = sh * 60 + sm

                if slot_start_mins == target_mins:
                    alert_key = f"{today_date_str}_{chat_id}_{start}"
                    if alert_key in sent_15min_alerts:
                        continue

                    sent_15min_alerts.add(alert_key)
                    dur = calc_duration_short(start, end)
                    dur_text = f" (на <b>{dur}</b>)" if dur else ""
                    await context.bot.send_message(
                        chat_id=int(chat_id),
                        text=(
                            f"⏰ <b>Напоминание! Через 15 минут отключение света</b>\n\n"
                            f"🔌 Очередь: <b>{queue}</b>\n"
                            f"🔴 Время: <code>{start}–{end}</code>{dur_text}"
                        ),
                        parse_mode="HTML",
                    )
        except Exception as e:
            logger.warning(f"Ошибка при отправке 15-мин напоминания {chat_id}: {e}")


async def reply_to_top(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not update.effective_chat:
        return
    thread_id = update.effective_message.message_thread_id if update.effective_message else None
    await context.bot.send_message(
        chat_id=update.effective_chat.id,
        message_thread_id=thread_id,
        text="гей",
    )


async def error_handler(update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
    if isinstance(context.error, Conflict):
        logger.warning("Обнаружен конфликт запущенных копий бота (Conflict). Ожидаю завершения старой копии...")
        return
    logger.error("Ошибка при обработке обновления:", exc_info=context.error)


async def post_init(application) -> None:
    try:
        await application.bot.set_my_commands([
            BotCommand("start", "Запустить бота"),
            BotCommand("status", "Свет сейчас"),
            BotCommand("schedule", "Сегодня"),
            BotCommand("tomorrow", "Завтра"),
            BotCommand("mystatus", "Выбрать очередь"),
            BotCommand("help", "Справка"),
            BotCommand("owner", "Владелец"),
        ])
    except Exception as e:
        logger.warning(f"Не удалось установить список команд меню: {e}")


def main() -> None:
    if not TOKEN:
        logger.critical("TELEGRAM_BOT_TOKEN не найден в файле .env или переменных окружения!")
        return

    start_health_server()

    application = ApplicationBuilder().token(TOKEN).post_init(post_init).build()
    application.add_error_handler(error_handler)

    if ALLOWED_GROUP_ID != 0:
        group_filter = filters.Chat(chat_id=ALLOWED_GROUP_ID)
        application.add_handler(
            MessageHandler(
                group_filter & filters.TEXT & ~filters.COMMAND & filters.Regex(r"(?i)^(!?топ|!?top)$"),
                reply_to_top,
            )
        )

    private_filter = filters.ChatType.PRIVATE

    application.add_handler(CommandHandler("start", cmd_start, filters=private_filter))
    application.add_handler(CommandHandler("schedule", cmd_schedule, filters=private_filter))
    application.add_handler(CommandHandler("light", cmd_schedule, filters=private_filter))
    application.add_handler(CommandHandler("tomorrow", cmd_tomorrow, filters=private_filter))
    application.add_handler(CommandHandler("status", cmd_status, filters=private_filter))
    application.add_handler(CommandHandler("mystatus", cmd_my_queues, filters=private_filter))
    application.add_handler(CommandHandler("register", cmd_my_queues, filters=private_filter))
    application.add_handler(CommandHandler("help", cmd_help, filters=private_filter))
    application.add_handler(CommandHandler("owner", cmd_owner, filters=private_filter))

    application.add_handler(CallbackQueryHandler(handle_inline_schedule, pattern=r"^show_sched:"))
    application.add_handler(CallbackQueryHandler(handle_inline_tomorrow, pattern=r"^show_tomorrow:"))
    application.add_handler(CallbackQueryHandler(handle_inline_now, pattern=r"^show_now:"))

    application.add_handler(MessageHandler(private_filter & filters.Regex(r"^(💡 Свет сейчас|💡 Есть ли свет сейчас\?)$"), cmd_status))
    application.add_handler(MessageHandler(private_filter & filters.Regex(r"^(📅 Сегодня|📅 График на сегодня)$"), cmd_schedule))
    application.add_handler(MessageHandler(private_filter & filters.Regex(r"^(📆 Завтра|📆 График на завтра)$"), cmd_tomorrow))
    application.add_handler(MessageHandler(private_filter & filters.Regex(r"^(🏠 Очередь|🏠 Выбрать очередь)$"), cmd_my_queues))
    application.add_handler(MessageHandler(private_filter & filters.Regex(r"^(📖 Справка|❓ Как пользоваться)$"), cmd_help))
    application.add_handler(MessageHandler(private_filter & filters.Regex(r"^👨‍💻 Владелец$"), cmd_owner))
    application.add_handler(MessageHandler(private_filter & filters.Regex(r"^(🔙 Назад|🔙 Назад в меню)$"), back_to_menu))

    application.add_handler(
        MessageHandler(
            private_filter & filters.TEXT & ~filters.COMMAND & filters.Regex(r"^\d[.,]\d$"),
            set_queue,
        )
    )

    application.add_handler(
        MessageHandler(
            private_filter & filters.TEXT & ~filters.COMMAND,
            unknown_message,
        )
    )

    if application.job_queue:
        application.job_queue.run_repeating(check_power_job, interval=300, first=10)
        application.job_queue.run_repeating(check_15min_reminder_job, interval=60, first=15)

    logger.info("Бот запущен для группы и всех пользователей в ЛС.")
    application.run_polling(drop_pending_updates=True)


if __name__ == "__main__":
    main()
