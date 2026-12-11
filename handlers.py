import asyncio
import aiohttp
from aiogram import Bot, Dispatcher, F, types
from aiogram.filters import Command
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import BufferedInputFile, InlineKeyboardButton, InlineKeyboardMarkup

from config import (
    ADMIN_USER_ID,
    BATCH_GAP_SEC,
    BATCH_SIZE,
    CONCURRENCY_LIMIT,
    FINAL_RETRY_GAP_SEC,
    FINAL_RETRY_ROUNDS,
    FORCE_JOIN_CHANNEL,
    REQUEST_DELAY_SEC,
    SERVER_REGION,
    SUBSCRIBER_COUNT,
    sc,
    start_maps_keyboard,
    stop_keyboard,
)
from engine import (
    build_accounts_csv_bytes,
    build_csv_bytes,
    create_single_account,
    generate_unique_username,
    is_valid_map_code,
    is_valid_prefix,
    start_map_for_account,
)

dp = Dispatcher()
ACTIVE_JOBS: dict[str, dict] = {}

RUNTIME_SETTINGS: dict[str, float | int | str] = {
    "batch_size": BATCH_SIZE,
    "batch_gap": BATCH_GAP_SEC,
    "retry_rounds": FINAL_RETRY_ROUNDS,
    "retry_gap": FINAL_RETRY_GAP_SEC,
    "request_delay": REQUEST_DELAY_SEC,
    "concurrency": CONCURRENCY_LIMIT,
    "force_channel": FORCE_JOIN_CHANNEL,
}


class SetupStates(StatesGroup):
    waiting_for_prefix = State()
    waiting_for_password = State()
    waiting_for_ref = State()
    waiting_for_count = State()
    waiting_for_maps = State()


def _is_admin(user_id: int | None) -> bool:
    return user_id == ADMIN_USER_ID


def _channel_chat_ref(raw: str) -> int | str:
    val = raw.strip()
    if val.lstrip("-").isdigit():
        return int(val)
    if not val.startswith("@"):
        return f"@{val}"
    return val


def _channel_url(raw: str) -> str | None:
    val = raw.strip().lstrip("@")
    if val.isdigit() or val.startswith("-100"):
        return None
    return f"https://t.me/{val}"


async def _check_force_join(bot: Bot, user_id: int) -> tuple[bool, str | None]:
    ch = str(RUNTIME_SETTINGS.get("force_channel") or "").strip()
    if not ch or _is_admin(user_id):
        return True, None
    chat_ref = _channel_chat_ref(ch)
    try:
        member = await bot.get_chat_member(chat_id=chat_ref, user_id=user_id)
        if member.status in ("creator", "administrator", "member"):
            return True, None
        if getattr(member, "is_member", False):
            return True, None
        return False, ch
    except Exception:
        return False, ch


def _force_join_markup(ch: str) -> InlineKeyboardMarkup | None:
    url = _channel_url(ch)
    if not url:
        return None
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text=f"📢 {sc('join channel')}", url=url)]
        ]
    )


async def _sleep_with_stop(seconds: float, stop_event: asyncio.Event) -> None:
    step = 0.5
    elapsed = 0.0
    while elapsed < seconds and not stop_event.is_set():
        await asyncio.sleep(min(step, seconds - elapsed))
        elapsed += step


@dp.message(Command("id"))
async def cmd_id(message: types.Message):
    uid = message.from_user.id if message.from_user else 0
    await message.answer(
        f"🆔 {sc('your telegram id')}: `{uid}`",
        parse_mode="Markdown",
    )


@dp.message(Command("start"))
async def cmd_start(message: types.Message, bot: Bot):
    uid = message.from_user.id if message.from_user else 0
    ok, ch = await _check_force_join(bot, uid)
    if not ok and ch:
        await message.answer(
            f"🔒 {sc('please join our channel first to use this bot')}: `{ch}`\n"
            f"{sc('after joining, tap')} /start {sc('again')}.",
            parse_mode="Markdown",
            reply_markup=_force_join_markup(ch),
        )
        return

    await message.answer(
        f"✨ {sc('bot is ready')}\n"
        f"{sc('tap')} /run {sc('to start setup')}, /id {sc('for your id')}, {sc('or')} /help {sc('for guide')}.",
        parse_mode="Markdown",
    )


@dp.message(Command("help"))
async def cmd_help(message: types.Message):
    batch_size = int(RUNTIME_SETTINGS["batch_size"])
    batch_gap = float(RUNTIME_SETTINGS["batch_gap"])
    retry_rounds = int(RUNTIME_SETTINGS["retry_rounds"])
    retry_gap = float(RUNTIME_SETTINGS["retry_gap"])
    ch_disp = str(RUNTIME_SETTINGS["force_channel"] or sc("none"))

    admin_block = ""
    if _is_admin(message.from_user.id if message.from_user else 0):
        admin_block = (
            f"\n🛠 {sc('admin commands')}\n"
            f"• /settings - {sc('view current gaps and settings')}\n"
            f"• /setchannel `@channel` {sc('or')} `off` - {sc('set force join channel')}\n"
            f"• /setgap `batch <sec>` - {sc('set batch gap')} (e.g. `/setgap batch 15`)\n"
            f"• /setgap `retry <sec>` - {sc('set retry gap')} (e.g. `/setgap retry 40`)\n"
            f"• /setgap `rounds <num>` - {sc('set retry rounds')} (e.g. `/setgap rounds 3`)\n"
            f"• /setgap `delay <sec>` - {sc('set request delay')} (e.g. `/setgap delay 0.6`)\n"
            f"• /setgap `size <num>` - {sc('set batch size')} (e.g. `/setgap size 10`)\n"
            f"• /setgap `conc <num>` - {sc('set concurrency')} (e.g. `/setgap conc 2`)\n"
        )

    await message.answer(
        f"📖 {sc('command guide')}\n\n"
        f"• /start - {sc('check bot status')}\n"
        f"• /run - {sc('start account creation and map job setup')}\n"
        f"• /id - {sc('show your telegram id')}\n"
        f"• /help - {sc('show this help menu')}\n\n"
        f"⚙ {sc('current config')}\n"
        f"• {sc('batch size')}: `{batch_size}` | {sc('batch gap')}: `{batch_gap}s`\n"
        f"• {sc('retry rounds')}: `{retry_rounds}` | {sc('retry gap')}: `{retry_gap}s`\n"
        f"• {sc('force channel')}: `{ch_disp}`\n"
        f"• {sc('target subscribers')}: `{SUBSCRIBER_COUNT}`\n"
        f"• {sc('server region')}: `{SERVER_REGION}`"
        f"{admin_block}",
        parse_mode="Markdown",
    )


@dp.message(Command("setchannel"))
async def cmd_setchannel(message: types.Message):
    if not _is_admin(message.from_user.id if message.from_user else 0):
        await message.answer(sc("admin only command."))
        return

    parts = (message.text or "").split(maxsplit=1)
    if len(parts) < 2 or not parts[1].strip():
        await message.answer(
            f"{sc('usage')}: `/setchannel @channelusername` {sc('or')} `/setchannel off`",
            parse_mode="Markdown",
        )
        return

    target = parts[1].strip()
    if target.lower() in ("off", "none", "disable", "remove"):
        RUNTIME_SETTINGS["force_channel"] = ""
        await message.answer(f"✅ {sc('force join channel disabled')}.")
        return

    RUNTIME_SETTINGS["force_channel"] = target
    await message.answer(
        f"✅ {sc('force join channel set to')}: `{target}`",
        parse_mode="Markdown",
    )


@dp.message(Command("settings"))
async def cmd_settings(message: types.Message):
    if not _is_admin(message.from_user.id if message.from_user else 0):
        await message.answer(sc("admin only command."))
        return

    await message.answer(
        f"⚙ {sc('live bot settings')}\n\n"
        f"• `batch_size`: `{RUNTIME_SETTINGS['batch_size']}`\n"
        f"• `batch_gap`: `{RUNTIME_SETTINGS['batch_gap']}s`\n"
        f"• `retry_rounds`: `{RUNTIME_SETTINGS['retry_rounds']}`\n"
        f"• `retry_gap`: `{RUNTIME_SETTINGS['retry_gap']}s`\n"
        f"• `request_delay`: `{RUNTIME_SETTINGS['request_delay']}s`\n"
        f"• `concurrency`: `{RUNTIME_SETTINGS['concurrency']}`\n"
        f"• `force_channel`: `{RUNTIME_SETTINGS['force_channel'] or sc('none')}`\n\n"
        f"{sc('use')} `/setgap <key> <value>` {sc('to update')}.",
        parse_mode="Markdown",
    )


@dp.message(Command("setgap"))
async def cmd_setgap(message: types.Message):
    if not _is_admin(message.from_user.id if message.from_user else 0):
        await message.answer(sc("admin only command."))
        return

    parts = (message.text or "").split()
    if len(parts) != 3:
        await message.answer(
            f"{sc('usage')}: `/setgap batch 15` | `/setgap retry 40` | `/setgap rounds 3` | `/setgap delay 0.6` | `/setgap size 10` | `/setgap conc 2`",
            parse_mode="Markdown",
        )
        return

    key = parts[1].strip().lower()
    raw_val = parts[2].strip()

    try:
        if key in ("batch", "batch_gap"):
            val = float(raw_val)
            if val < 0 or val > 3600:
                raise ValueError()
            RUNTIME_SETTINGS["batch_gap"] = val
        elif key in ("retry", "retry_gap"):
            val = float(raw_val)
            if val < 0 or val > 3600:
                raise ValueError()
            RUNTIME_SETTINGS["retry_gap"] = val
        elif key in ("delay", "request_delay"):
            val = float(raw_val)
            if val < 0 or val > 30:
                raise ValueError()
            RUNTIME_SETTINGS["request_delay"] = val
        elif key in ("rounds", "retry_rounds"):
            ival = int(raw_val)
            if ival < 0 or ival > 20:
                raise ValueError()
            RUNTIME_SETTINGS["retry_rounds"] = ival
        elif key in ("size", "batch_size"):
            ival = int(raw_val)
            if ival < 1 or ival > 200:
                raise ValueError()
            RUNTIME_SETTINGS["batch_size"] = ival
        elif key in ("conc", "concurrency"):
            ival = int(raw_val)
            if ival < 1 or ival > 25:
                raise ValueError()
            RUNTIME_SETTINGS["concurrency"] = ival
        else:
            await message.answer(
                f"❌ {sc('unknown key')}: `{key}`",
                parse_mode="Markdown",
            )
            return
    except ValueError:
        await message.answer(f"❌ {sc('invalid value')}: `{raw_val}`", parse_mode="Markdown")
        return

    await message.answer(
        f"✅ {sc('updated')} `{key}` -> `{raw_val}`",
        parse_mode="Markdown",
    )
    @dp.message(Command("run"))
    async def cmd_run(message: types.Message, state: FSMContext, bot: Bot):
    uid = message.from_user.id if message.from_user else 0
    ok, ch = await _check_force_join(bot, uid)
    if not ok and ch:
        await message.answer(
            f"🔒 {sc('please join our channel first to use this bot')}: `{ch}`\n"
            f"{sc('after joining, tap')} /run {sc('again')}.",
            parse_mode="Markdown",
            reply_markup=_force_join_markup(ch),
        )
        return

    await state.clear()
    batch_size = int(RUNTIME_SETTINGS["batch_size"])
    batch_gap = float(RUNTIME_SETTINGS["batch_gap"])
    retry_rounds = int(RUNTIME_SETTINGS["retry_rounds"])

    await message.answer(
        f"⚙ {sc('setup initialization')}\n"
        f"• {sc('subscriber count')}: `{SUBSCRIBER_COUNT}`\n"
        f"• {sc('server region')}: `{SERVER_REGION}`\n"
        f"• {sc('batch size')}: `{batch_size}` ({sc('gap')}: `{batch_gap}s`, {sc('end retry')}: `{retry_rounds}x`)\n\n"
        f"1️⃣ {sc('enter username prefix')} ({sc('letters and numbers only, no spaces')}, e.g. `chikuu`):",
        parse_mode="Markdown",
    )
    await state.set_state(SetupStates.waiting_for_prefix)


@dp.message(SetupStates.waiting_for_prefix)
async def got_prefix(message: types.Message, state: FSMContext):
    prefix = (message.text or "").strip()
    if not is_valid_prefix(prefix):
        await message.answer(
            f"❌ {sc('invalid prefix. use only letters and numbers with no spaces')} (e.g. `chikuu`):",
            parse_mode="Markdown",
        )
        return

    await state.update_data(prefix=prefix)
    await message.answer(
        f"2️⃣ {sc('enter common password for all accounts')}:",
        parse_mode="Markdown",
    )
    await state.set_state(SetupStates.waiting_for_password)


@dp.message(SetupStates.waiting_for_password)
async def got_password(message: types.Message, state: FSMContext):
    password = (message.text or "").strip()
    if len(password) < 4:
        await message.answer(f"❌ {sc('password must be at least 4 characters')}:")
        return

    await state.update_data(password=password)
    await message.answer(
        f"3️⃣ {sc('enter referral code')}:",
        parse_mode="Markdown",
    )
    await state.set_state(SetupStates.waiting_for_ref)


@dp.message(SetupStates.waiting_for_ref)
async def got_ref(message: types.Message, state: FSMContext):
    ref_code = (message.text or "").strip()
    if not ref_code:
        await message.answer(sc("please enter a valid referral code."))
        return

    await state.update_data(ref_code=ref_code)
    await message.answer(
        f"4️⃣ {sc('how many accounts do you want? enter a number')} (e.g. `10`, `25`, `50`):",
        parse_mode="Markdown",
    )
    await state.set_state(SetupStates.waiting_for_count)


@dp.message(SetupStates.waiting_for_count)
async def got_count(message: types.Message, state: FSMContext, bot: Bot):
    if not message.text or not message.text.strip().isdigit():
        await message.answer(sc("please enter a valid number (e.g. 10, 25, 50)."))
        return

    count = int(message.text.strip())
    if count <= 0 or count > 500:
        await message.answer(sc("enter a number between 1 and 500."))
        return

    data = await state.get_data()
    prefix = data["prefix"]
    password = data["password"]
    ref_code = data["ref_code"]
    await state.clear()

    batch_size = int(RUNTIME_SETTINGS["batch_size"])
    batch_gap = float(RUNTIME_SETTINGS["batch_gap"])
    retry_rounds = int(RUNTIME_SETTINGS["retry_rounds"])
    retry_gap = float(RUNTIME_SETTINGS["retry_gap"])
    request_delay = float(RUNTIME_SETTINGS["request_delay"])
    concurrency = int(RUNTIME_SETTINGS["concurrency"])

    job_id = f"{message.from_user.id}_{message.message_id}"
    stop_event = asyncio.Event()

    live_msg = await message.answer(
        f"🔄 {sc('live processing: creating accounts')}\n\n"
        f"• {sc('prefix')}: `{prefix}`\n"
        f"• {sc('password')}: `{password}`\n"
        f"• {sc('referral code')}: `{ref_code}`\n"
        f"• {sc('target accounts')}: `{count}`\n"
        f"• {sc('created')}: `0/{count}`\n"
        f"• {sc('failed')}: `0`",
        parse_mode="Markdown",
        reply_markup=stop_keyboard(job_id),
    )

    ACTIVE_JOBS[job_id] = {
        "stop_event": stop_event,
        "prefix": prefix,
        "password": password,
        "ref_code": ref_code,
        "accounts": [],
        "chat_id": message.chat.id,
        "live_msg_id": live_msg.message_id,
    }

    semaphore = asyncio.Semaphore(concurrency)
    cookie_jar = aiohttp.CookieJar(unsafe=True)
    created_accounts = []
    failed_items = []
    done_count = 0

    batches = [list(range(start, min(start + batch_size, count))) for start in range(0, count, batch_size)]

    async with aiohttp.ClientSession(cookie_jar=cookie_jar) as session:
        for batch_idx, indices in enumerate(batches):
            if stop_event.is_set():
                break

            tasks = [
                asyncio.create_task(
                    create_single_account(
                        session=session,
                        ref_code=ref_code,
                        username=generate_unique_username(prefix, i),
                        password=password,
                        semaphore=semaphore,
                        stop_event=stop_event,
                        request_delay=request_delay,
                    )
                )
                for i in indices
            ]

            for coro in asyncio.as_completed(tasks):
                res = await coro
                done_count += 1
                if res["created"]:
                    created_accounts.append(res)
                else:
                    failed_items.append(res)

                if done_count % 2 == 0 or done_count == count or stop_event.is_set():
                    try:
                        await bot.edit_message_text(
                            chat_id=message.chat.id,
                            message_id=live_msg.message_id,
                            text=(
                                f"🔄 {sc('live processing: creating accounts')}\n\n"
                                f"• {sc('batch')}: `{batch_idx + 1}/{len(batches)}`\n"
                                f"• {sc('progress')}: `{done_count}/{count}`\n"
                                f"• {sc('created')}: `{len(created_accounts)}`\n"
                                f"• {sc('pending retry')}: `{len(failed_items)}`\n"
                                f"• {sc('status')}: `{sc('stopped') if stop_event.is_set() else sc('running')}`"
                            ),
                            parse_mode="Markdown",
                            reply_markup=None if stop_event.is_set() else stop_keyboard(job_id),
                        )
                    except Exception:
                        pass

                if stop_event.is_set():
                    for t in tasks:
                        if not t.done():
                            t.cancel()
                    break

            has_more_batches = (batch_idx + 1) < len(batches)
            if has_more_batches and not stop_event.is_set():
                try:
                    await bot.edit_message_text(
                        chat_id=message.chat.id,
                        message_id=live_msg.message_id,
                        text=(
                            f"⏳ {sc('batch gap')}\n\n"
                            f"• {sc('completed batch')}: `{batch_idx + 1}/{len(batches)}`\n"
                            f"• {sc('created so far')}: `{len(created_accounts)}`\n"
                            f"• {sc('waiting')}: `{batch_gap}s` {sc('before next batch')}..."
                        ),
                        parse_mode="Markdown",
                        reply_markup=stop_keyboard(job_id),
                    )
                except Exception:
                    pass
                await _sleep_with_stop(batch_gap, stop_event)

        for retry_round in range(1, retry_rounds + 1):
            if stop_event.is_set() or not failed_items:
                break

            try:
                await bot.edit_message_text(
                    chat_id=message.chat.id,
                    message_id=live_msg.message_id,
                    text=(
                        f"🔁 {sc('retrying failed accounts')}\n\n"
                        f"• {sc('retry round')}: `{retry_round}/{retry_rounds}`\n"
                        f"• {sc('failed to retry')}: `{len(failed_items)}`\n"
                        f"• {sc('cooling down')}: `{retry_gap}s`..."
                    ),
                    parse_mode="Markdown",
                    reply_markup=stop_keyboard(job_id),
                )
            except Exception:
                pass
            await _sleep_with_stop(retry_gap, stop_event)

            if stop_event.is_set():
                break

            to_retry = failed_items
            failed_items = []
            retry_done = 0

            retry_tasks = [
                asyncio.create_task(
                    create_single_account(
                        session=session,
                        ref_code=ref_code,
                        username=generate_unique_username(prefix, len(created_accounts) + idx),
                        password=password,
                        semaphore=semaphore,
                        stop_event=stop_event,
                        request_delay=request_delay,
                    )
                )
                for idx, _ in enumerate(to_retry)
            ]

            for coro in asyncio.as_completed(retry_tasks):
                res = await coro
                retry_done += 1
                if res["created"]:
                    created_accounts.append(res)
                else:
                    failed_items.append(res)

                if retry_done % 2 == 0 or retry_done == len(to_retry) or stop_event.is_set():
                    try:
                        await bot.edit_message_text(
                            chat_id=message.chat.id,
                            message_id=live_msg.message_id,
                            text=(
                                f"🔁 {sc('retrying failed accounts')}\n\n"
                                f"• {sc('retry round')}: `{retry_round}/{retry_rounds}`\n"
                                f"• {sc('retry progress')}: `{retry_done}/{len(to_retry)}`\n"
                                f"• {sc('total created')}: `{len(created_accounts)}/{count}`\n"
                                f"• {sc('still failed')}: `{len(failed_items)}`"
                            ),
                            parse_mode="Markdown",
                            reply_markup=None if stop_event.is_set() else stop_keyboard(job_id),
                        )
                    except Exception:
                        pass

                if stop_event.is_set():
                    for t in retry_tasks:
                        if not t.done():
                            t.cancel()
                    break

    ACTIVE_JOBS[job_id]["accounts"] = created_accounts

    if not created_accounts:
        await bot.edit_message_text(
            chat_id=message.chat.id,
            message_id=live_msg.message_id,
            text=(
                f"❌ {sc('no accounts were created')}\n"
                f"• {sc('created')}: `0`\n"
                f"• {sc('failed')}: `{len(failed_items)}`"
            ),
            parse_mode="Markdown",
        )
        return

    acc_file = BufferedInputFile(
        build_accounts_csv_bytes(created_accounts),
        filename="created_accounts.csv",
    )
    await message.answer_document(
        acc_file,
        caption=f"📄 {sc('created accounts')} (`{len(created_accounts)}`)",
        parse_mode="Markdown",
    )

    await bot.edit_message_text(
        chat_id=message.chat.id,
        message_id=live_msg.message_id,
        text=(
            f"✅ {sc('accounts are ready')}\n\n"
            f"• {sc('prefix')}: `{prefix}`\n"
            f"• {sc('password')}: `{password}`\n"
            f"• {sc('referral code')}: `{ref_code}`\n"
            f"• {sc('total created')}: `{len(created_accounts)}/{count}`\n\n"
            f"5️⃣ {sc('send map code(s) now')}:\n"
            f"• {sc('single map')}: `M1`\n"
            f"• {sc('multiple maps')}: `M1, M2, M3`"
        ),
        parse_mode="Markdown",
    )

    await state.update_data(active_job_id=job_id)
    await state.set_state(SetupStates.waiting_for_maps)


@dp.message(SetupStates.waiting_for_maps)
async def got_maps(message: types.Message, state: FSMContext):
    raw_items = [m.strip() for m in (message.text or "").split(",") if m.strip()]
    if not raw_items or not all(is_valid_map_code(m) for m in raw_items):
        await message.answer(
            f"❌ {sc('invalid map code. only valid map codes starting with # are accepted')} (e.g. `#FREEFIRE...`):",
            parse_mode="Markdown",
        )
        return

    maps = raw_items
    data = await state.get_data()
    job_id = data.get("active_job_id")
    await state.clear()

    job = ACTIVE_JOBS.get(job_id)
    if not job or not job.get("accounts"):
        await message.answer(
            f"{sc('no active accounts found. tap')} /run {sc('to start again.')}"
        )
        return

    job["maps"] = maps
    acc_total = len(job["accounts"])

    await message.answer(
        f"🗺 {sc('maps configured')}\n\n"
        f"• {sc('ready accounts')}: `{acc_total}`\n"
        f"• {sc('map codes')}: `{', '.join(maps)}`\n"
        f"• {sc('subscriber count')}: `{SUBSCRIBER_COUNT}`\n"
        f"• {sc('region')}: `{SERVER_REGION}`\n\n"
        f"{sc('press start below to begin')}:",
        parse_mode="Markdown",
        reply_markup=start_maps_keyboard(job_id),
    )


@dp.callback_query(F.data.startswith("start_maps:"))
async def cb_start_maps(callback: types.CallbackQuery):
    job_id = callback.data.split(":", 1)[1]
    job = ACTIVE_JOBS.get(job_id)
    if not job:
        await callback.answer(sc("job has expired"), show_alert=True)
        return

    await callback.answer(sc("starting map processing"))

    accounts = job["accounts"]
    maps = job["maps"]
    stop_event: asyncio.Event = job["stop_event"]
    stop_event.clear()

    request_delay = float(RUNTIME_SETTINGS["request_delay"])
    concurrency = int(RUNTIME_SETTINGS["concurrency"])

    total = len(accounts)
    status_msg = await callback.message.edit_text(
        f"⚡ {sc('live processing: starting maps')}\n\n"
        f"• {sc('total accounts')}: `{total}`\n"
        f"• {sc('maps')}: `{', '.join(maps)}`\n"
        f"• {sc('subscriber count')}: `{SUBSCRIBER_COUNT}`\n"
        f"• {sc('progress')}: `0/{total}`",
        parse_mode="Markdown",
        reply_markup=stop_keyboard(job_id),
    )

    semaphore = asyncio.Semaphore(concurrency)
    cookie_jar = aiohttp.CookieJar(unsafe=True)
    success_rows = []
    error_rows = []

    async with aiohttp.ClientSession(cookie_jar=cookie_jar) as session:
        tasks = [
            asyncio.create_task(
                start_map_for_account(
                    session=session,
                    acc=acc,
                    map_code=maps[i % len(maps)],
                    semaphore=semaphore,
                    stop_event=stop_event,
                    request_delay=request_delay,
                )
            )
            for i, acc in enumerate(accounts)
        ]

        done = 0
        for coro in asyncio.as_completed(tasks):
            res = await coro
            done += 1
            if res["status"] == "success":
                success_rows.append(res)
            else:
                error_rows.append(res)

            if done % 3 == 0 or done == total or stop_event.is_set():
                try:
                    await status_msg.edit_text(
                        f"⚡ {sc('live processing: starting maps')}\n\n"
                        f"• {sc('progress')}: `{done}/{total}`\n"
                        f"• {sc('success')}: `{len(success_rows)}`\n"
                        f"• {sc('errors')}: `{len(error_rows)}`\n"
                        f"• {sc('status')}: `{sc('stopped') if stop_event.is_set() else sc('running')}`",
                        parse_mode="Markdown",
                        reply_markup=None if stop_event.is_set() else stop_keyboard(job_id),
                    )
                except Exception:
                    pass

            if stop_event.is_set():
                for t in tasks:
                    if not t.done():
                        t.cancel()
                break

    na_label = sc("n/a")
    received_vals = [
        r["subscribers_received"]
        for r in success_rows
        if r.get("subscribers_received") not in (None, "", na_label)
    ]
    result_summary = ", ".join(received_vals[:10]) if received_vals else sc("not returned by api")

    final_text = (
        f"📊 {sc('final result')}\n\n"
        f"• {sc('referral code')}: `{job['ref_code']}`\n"
        f"• {sc('password')}: `{job['password']}`\n"
        f"• {sc('maps')}: `{', '.join(maps)}`\n"
        f"• {sc('target count')}: `{SUBSCRIBER_COUNT}`\n"
        f"• {sc('success')}: `{len(success_rows)}`\n"
        f"• {sc('errors')}: `{len(error_rows)}`\n"
        f"• {sc('subscribers result')}: `{result_summary}`"
    )
    await status_msg.edit_text(final_text, parse_mode="Markdown")

    if success_rows:
        s_file = BufferedInputFile(build_csv_bytes(success_rows), filename="success_accounts.csv")
        await callback.message.answer_document(s_file, caption=f"✅ {sc('success accounts and map codes')}")

    if error_rows:
        e_file = BufferedInputFile(build_csv_bytes(error_rows), filename="error_logs.csv")
        await callback.message.answer_document(e_file, caption=f"❌ {sc('error logs')}")


@dp.callback_query(F.data.startswith("stop:"))
async def cb_stop(callback: types.CallbackQuery):
    job_id = callback.data.split(":", 1)[1]
    job = ACTIVE_JOBS.get(job_id)
    if not job:
        await callback.answer(sc("no active process found"), show_alert=False)
        return

    job["stop_event"].set()
    await callback.answer(sc("stopping process..."), show_alert=False)
    try:
        await callback.message.edit_reply_markup(reply_markup=None)
    except Exception:
        pass
        
