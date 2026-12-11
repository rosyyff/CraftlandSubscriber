import asyncio
import csv
import io
import random
import re
import string
import aiohttp
from config import (
    BASE_URL,
    LOGIN_URL,
    MAP_START_URL,
    REGISTER_URL,
    SERVER_REGION,
    STATUS_URL,
    SUBSCRIBER_COUNT,
    sc,
)

DEFAULT_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Linux; Android 13) AppleWebKit/537.36 Chrome/120.0.0.0 Mobile Safari/537.36",
    "Origin": BASE_URL,
    "Referer": f"{BASE_URL}/",
    "Content-Type": "application/json",
}

REPORT_FIELDS = [
    "username",
    "password",
    "map_code",
    "target",
    "subscribers_received",
    "region",
    "status",
    "reason",
]

ACCOUNT_FILE_FIELDS = [
    "username",
    "password",
    "referral_code",
]


def is_valid_prefix(text: str) -> bool:
    return bool(re.fullmatch(r"[A-Za-z0-9]+", text))


def is_valid_map_code(code: str) -> bool:
    return bool(re.fullmatch(r"#[A-Za-z0-9_-]{4,120}", code.strip()))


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
            "delivered",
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
    request_delay: float = 0.6,
) -> dict:
    if stop_event.is_set():
        return {
            "username": username,
            "password": password,
            "referral_code": ref_code,
            "created": False,
            "token": "",
            "reason": sc("stopped by user"),
        }

    async with semaphore:
        if stop_event.is_set():
            return {
                "username": username,
                "password": password,
                "referral_code": ref_code,
                "created": False,
                "token": "",
                "reason": sc("stopped by user"),
            }

        payload = {
            "username": username,
            "password": password,
            "referral_code": ref_code,
        }

        last_reason = sc("signup failed")
        for attempt in range(2):
            if stop_event.is_set():
                return {
                    "username": username,
                    "password": password,
                    "referral_code": ref_code,
                    "created": False,
                    "token": "",
                    "reason": sc("stopped by user"),
                }

            await asyncio.sleep(request_delay + (attempt * 1.2))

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

                    is_ok = resp.status in (200, 201) and not (
                        isinstance(data, dict) and data.get("ok") is False
                    )

                    if is_ok:
                        token = ""
                        if isinstance(data, dict):
                            nested = data.get("data") if isinstance(data.get("data"), dict) else {}
                            token = (
                                data.get("token")
                                or data.get("access_token")
                                or nested.get("token")
                                or ""
                            )

                        return {
                            "username": username,
                            "password": password,
                            "referral_code": ref_code,
                            "created": True,
                            "token": str(token),
                            "reason": sc("account created"),
                        }

                    last_reason = f"{sc('signup http')} {resp.status}: {data}"
                    if resp.status not in (429, 500, 502, 503, 504):
                        break

            except Exception as exc:
                last_reason = str(exc)

        return {
            "username": username,
            "password": password,
            "referral_code": ref_code,
            "created": False,
            "token": "",
            "reason": last_reason,
        }


async def start_map_for_account(
    session: aiohttp.ClientSession,
    acc: dict,
    map_code: str,
    semaphore: asyncio.Semaphore,
    stop_event: asyncio.Event,
    request_delay: float = 0.6,
) -> dict:
    username = acc["username"]
    password = acc["password"]

    if stop_event.is_set():
        return {
            "status": "error",
            "username": username,
            "password": password,
            "map_code": map_code,
            "target": SUBSCRIBER_COUNT,
            "subscribers_received": sc("n/a"),
            "region": SERVER_REGION,
            "reason": sc("stopped by user"),
        }

    async with semaphore:
        if stop_event.is_set():
            return {
                "status": "error",
                "username": username,
                "password": password,
                "map_code": map_code,
                "target": SUBSCRIBER_COUNT,
                "subscribers_received": sc("n/a"),
                "region": SERVER_REGION,
                "reason": sc("stopped by user"),
            }

        await asyncio.sleep(request_delay)

        headers = dict(DEFAULT_HEADERS)
        login_debug = ""

        async with aiohttp.ClientSession(cookie_jar=aiohttp.CookieJar(unsafe=True)) as user_session:
            try:
                login_payload = {
                    "username": username,
                    "password": password,
                }
                async with user_session.post(
                    LOGIN_URL,
                    json=login_payload,
                    headers=headers,
                    timeout=aiohttp.ClientTimeout(total=20),
                ) as login_resp:
                    login_text = await login_resp.text()
                    try:
                        login_data = await login_resp.json()
                    except Exception:
                        login_data = login_text[:200]

                    login_debug = f"login[{login_resp.status}]={str(login_data)[:140]}"

                    if isinstance(login_data, dict):
                        nested = login_data.get("data") if isinstance(login_data.get("data"), dict) else {}
                        token = (
                            login_data.get("token")
                            or login_data.get("access_token")
                            or login_data.get("session_token")
                            or nested.get("token")
                            or nested.get("access_token")
                        )
                        if token:
                            headers["Authorization"] = f"Bearer {token}"

                payload = {
                    "target": SUBSCRIBER_COUNT,
                    "map_code": map_code,
                    "region": SERVER_REGION,
                }

                async with user_session.post(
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

                    if received_subs == sc("n/a"):
                        try:
                            async with user_session.get(
                                STATUS_URL,
                                headers=headers,
                                timeout=aiohttp.ClientTimeout(total=10),
                            ) as st_resp:
                                if st_resp.status == 200:
                                    st_data = await st_resp.json()
                                    received_subs = extract_subscribers_received(st_data)
                        except Exception:
                            pass

                    is_ok = resp.status in (200, 201) and not (
                        isinstance(data, dict) and data.get("ok") is False
                    )

                    if not is_ok:
                        return {
                            "status": "error",
                            "username": username,
                            "password": password,
                            "map_code": map_code,
                            "target": SUBSCRIBER_COUNT,
                            "subscribers_received": received_subs,
                            "region": SERVER_REGION,
                            "reason": f"{sc('start http')} {resp.status}: {data} | {login_debug}",
                        }

                    return {
                        "status": "success",
                        "username": username,
                        "password": password,
                        "map_code": map_code,
                        "target": SUBSCRIBER_COUNT,
                        "subscribers_received": received_subs,
                        "region": SERVER_REGION,
                        "reason": sc("job started"),
                    }

            except Exception as exc:
                return {
                    "status": "error",
                    "username": username,
                    "password": password,
                    "map_code": map_code,
                    "target": SUBSCRIBER_COUNT,
                    "subscribers_received": sc("n/a"),
                    "region": SERVER_REGION,
                    "reason": f"{exc} | {login_debug}",
                }


def build_accounts_csv_bytes(accounts: list[dict]) -> bytes:
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=ACCOUNT_FILE_FIELDS)
    writer.writeheader()
    for acc in accounts:
        writer.writerow(
            {
                "username": acc.get("username", ""),
                "password": acc.get("password", ""),
                "referral_code": acc.get("referral_code", ""),
            }
        )
    return buf.getvalue().encode("utf-8")


def build_csv_bytes(rows: list[dict]) -> bytes:
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=REPORT_FIELDS)
    writer.writeheader()
    writer.writerows(rows)
    return buf.getvalue().encode("utf-8")
    