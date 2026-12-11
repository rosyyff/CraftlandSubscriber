import os
from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup

BOT_TOKEN: str = os.getenv("BOT_TOKEN", "").strip()
PORT: int = int(os.getenv("PORT", "8080"))

ADMIN_USER_ID: int = 8536757095

BASE_URL: str = "https://ff-craftland-subscriber.up.railway.app"
REGISTER_URL: str = f"{BASE_URL}/api/auth/signup"
LOGIN_URL: str = f"{BASE_URL}/api/auth/login"
MAP_START_URL: str = f"{BASE_URL}/api/start"
STATUS_URL: str = f"{BASE_URL}/api/status"

SUBSCRIBER_COUNT: int = 10000
SERVER_REGION: str = "India (IND)"
CONCURRENCY_LIMIT: int = 2
REQUEST_DELAY_SEC: float = 0.6

BATCH_SIZE: int = 10
BATCH_GAP_SEC: float = 10.0

FINAL_RETRY_ROUNDS: int = 3
FINAL_RETRY_GAP_SEC: float = 35.0

FORCE_JOIN_CHANNEL: str = ""

_SC_MAP = {
    "a": "ᴀ", "b": "ʙ", "c": "ᴄ", "d": "ᴅ", "e": "ᴇ", "f": "ꜰ", "g": "ɢ",
    "h": "ʜ", "i": "ɪ", "j": "ᴊ", "k": "ᴋ", "l": "ʟ", "m": "ᴍ", "n": "ɴ",
    "o": "ᴏ", "p": "ᴘ", "q": "Q", "r": "ʀ", "s": "ꜱ", "t": "ᴛ", "u": "ᴜ",
    "v": "ᴠ", "w": "ᴡ", "x": "X", "y": "ʏ", "z": "ᴢ",
    "A": "ᴀ", "B": "ʙ", "C": "ᴄ", "D": "ᴅ", "E": "ᴇ", "F": "ꜰ", "G": "ɢ",
    "H": "ʜ", "I": "ɪ", "J": "ᴊ", "K": "ᴋ", "L": "ʟ", "M": "ᴍ", "N": "ɴ",
    "O": "ᴏ", "P": "ᴘ", "Q": "Q", "R": "ʀ", "S": "ꜱ", "T": "ᴛ", "U": "ᴜ",
    "V": "ᴠ", "W": "ᴡ", "X": "X", "Y": "ʏ", "Z": "ᴢ",
}


def sc(text: str) -> str:
    return "".join(_SC_MAP.get(ch, ch) for ch in text)


def stop_keyboard(job_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text=f"🛑 {sc('stop')}", callback_data=f"stop:{job_id}")]
        ]
    )


def start_maps_keyboard(job_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text=f"▶ {sc('start')}", callback_data=f"start_maps:{job_id}")]
        ]
    )
    