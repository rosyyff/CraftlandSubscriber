import asyncio
import csv
import io
import random
import re
import string
import aiohttp
from config import (
    BASE_URL,
    MAP_START_URL,
    REGISTER_URL,
    SERVER_REGION,
    SUBSCRIBER_COUNT,
    sc,
)

DEFAULT_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Linux; Android 13) AppleWebKit/537.36 Chrome/120.0.0.0 Mobile Safari/537.36",
    "Referer": f"{BASE_URL}/",
}

REPORT_FIELDS = [
    "username",
    "password",
    "map_code",
    "subscriber_count",
    "subscribers_received",
    "server_region",
    "status",
    "reason",
]


def is_valid_prefix(text: str) -> bool:
    return bool(re.fullmatch(r"[A-Za-z0-9]+", text))


def generate_unique_username(prefix: str, index: int) -> str:
    suffix = "".join(random.choices(string.ascii_lowercase + string.digits, k=6))
    return f"{prefix}{index + 1}{suffix}"


def extract_subscribers_received(data: object) -> str:
    if isinstance(data, dict):
        for key in (
            "subscribers_added",
            "received_subscribers",
            "added_subscribers",
            "subscribers",
            "count",
            "total_subscribers",
        ):
            if key in data and data[key] is not None:
                return str(data[key])
        nested = data.get("data")
        if isinstance(nested, dict):
            return extract_subscribers_received(nested)
    return sc("n/a")


async def create_single_account(
    session: aiohttp.ClientSession,
    ref_code: str,
    username: str,
    password: str,
    semaphore: asyncio.Semaphore,
    stop_event: asyncio.Event,
) -> dict:
    if stop_event.is_set():
        return {
            "username": username,
            "password": password,
            "created": False,
            "token": "",
            "reason": sc("stopped by user"),
        }

    async with semaphore:
        if stop_event.is_set():
            return {
                "username": username,
                "password": password,
                "created": False,
                "token": "",
                "reason": sc("stopped by user"),
            }

        payload = {
            "username": username,
            "password": password,
            "referral_code": ref_code,
        }

        try:
            async with session.post(
                REGISTER_URL,
                json=payload,
                headers=DEFAULT_HEADERS,
                timeout=aiohttp.ClientTimeout(total=20),
            ) as resp:
                raw_text = await resp.text()
                try:
                    data = await resp.json()
                except Exception:
                    data = {"raw": raw_text[:250]}

                if resp.status not in (200, 201):
                    return {
                        "username": username,
                        "password": password,
                        "created": False,
                        "token": "",
                        "reason": f"{sc('reg http')} {resp.status}: {data}",
                    }

                token = ""
                if isinstance(data, dict):
                    token = (
                        data.get("token")
                        or data.get("access_token")
                        or (data.get("data") or {}).get("token")
                        or ""
                    )

                return {
                    "username": username,
                    "password": password,
                    "created": True,
                    "token": str(token),
                    "reason": sc("account created"),
                }

        except Exception as exc:
            return {
                "username": username,
                "password": password,
                "created": False,
                "token": "",
                "reason": str(exc),
            }


async def start_map_for_account(
    session: aiohttp.ClientSession,
    acc: dict,
    map_code: str,
    semaphore: asyncio.Semaphore,
    stop_event: asyncio.Event,
) -> dict:
    username = acc["username"]
    password = acc["password"]

    if stop_event.is_set():
        return {
            "status": "error",
            "username": username,
            "password": password,
            "map_code": map_code,
            "subscriber_count": SUBSCRIBER_COUNT,
            "subscribers_received": sc("n/a"),
            "server_region": SERVER_REGION,
            "reason": sc("stopped by user"),
        }

    async with semaphore:
        if stop_event.is_set():
            return {
                "status": "error",
                "username": username,
                "password": password,
                "map_code": map_code,
                "subscriber_count": SUBSCRIBER_COUNT,
                "subscribers_received": sc("n/a"),
                "server_region": SERVER_REGION,
                "reason": sc("stopped by user"),
            }

        headers = dict(DEFAULT_HEADERS)
        if acc.get("token"):
            headers["Authorization"] = f"Bearer {acc['token']}"

        payload = {
            "map_code": map_code,
            "subscriber_count": SUBSCRIBER_COUNT,
            "server_region": SERVER_REGION,
            "username": username,
            "action": "start",
        }

        try:
            async with session.post(
                MAP_START_URL,
                json=payload,
                headers=headers,
                timeout=aiohttp.ClientTimeout(total=20),
            ) as resp:
                raw_text = await resp.text()
                try:
                    data = await resp.json()
                except Exception:
                    data = {"raw": raw_text[:250]}

                received_subs = extract_subscribers_received(data)

                if resp.status not in (200, 201):
                    return {
                        "status": "error",
                        "username": username,
                        "password": password,
                        "map_code": map_code,
                        "subscriber_count": SUBSCRIBER_COUNT,
                        "subscribers_received": received_subs,
                        "server_region": SERVER_REGION,
                        "reason": f"{sc('start http')} {resp.status}: {data}",
                    }

                return {
                    "status": "success",
                    "username": username,
                    "password": password,
                    "map_code": map_code,
                    "subscriber_count": SUBSCRIBER_COUNT,
                    "subscribers_received": received_subs,
                    "server_region": SERVER_REGION,
                    "reason": sc("map started"),
                }

        except Exception as exc:
            return {
                "status": "error",
                "username": username,
                "password": password,
                "map_code": map_code,
                "subscriber_count": SUBSCRIBER_COUNT,
                "subscribers_received": sc("n/a"),
                "server_region": SERVER_REGION,
                "reason": str(exc),
            }


def build_csv_bytes(rows: list[dict]) -> bytes:
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=REPORT_FIELDS)
    writer.writeheader()
    writer.writerows(rows)
    return buf.getvalue().encode("utf-8")
    