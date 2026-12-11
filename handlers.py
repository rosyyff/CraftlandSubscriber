import asyncio
import aiohttp
from aiogram import Bot, Dispatcher, F, types
from aiogram.filters import Command
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import BufferedInputFile

from config import (
    BATCH_GAP_SEC,
    BATCH_SIZE,
    CONCURRENCY_LIMIT,
    SERVER_REGION,
    SUBSCRIBER_COUNT,
    sc,
    start_maps_keyboard,
    stop_keyboard,
)
from engine import (
    build_csv_bytes,
    create_single_account,
    generate_unique_username,
    is_valid_prefix,
    start_map_for_account,
)

dp = Dispatcher()
ACTIVE_JOBS: dict[str, dict] = {}


class SetupStates(StatesGroup):
    waiting_for_prefix = State()
    waiting_for_password = State()
    waiting_for_ref = State()
    waiting_for_count = State()
    waiting_for_maps = State()


async def _sleep_with_stop(seconds: float, stop_event: asyncio.Event) -> None:
    step = 0.5
    elapsed = 0.0
    while elapsed < seconds and not stop_event.is_set():
        await asyncio.sleep(min(step, seconds - elapsed))
        elapsed += step


@dp.message(Command("start"))
async def cmd_start(message: types.Message):
    await message.answer(
        f"✨ {sc('bot is ready')}\n"
        f"{sc('tap')} /run {sc('to start setup or')} /help {sc('for guide')}.",
        parse_mode="Markdown",
    )


@dp.message(Command("help"))
async def cmd_help(message: types.Message):
    await message.answer(
        f"📖 {sc('command guide')}\n\n"
        f"• /start - {sc('check bot status')}\n"
        f"• /run - {sc('start account creation and map job setup')}\n"
        f"• /help - {sc('show this help menu')}\n\n"
        f"⚙ {sc('flow overview')}\n"
        f"1. {sc('prefix')} ({sc('letters and numbers, no spaces')})\n"
        f"2. {sc('common password')}\n"
        f"3. {sc('referral code')}\n"
        f"4. {sc('account count')} ({sc('creates in batches of')} {BATCH_SIZE} {sc('with')} {int(BATCH_GAP_SEC)}s {sc('gap')})\n"
        f"5. {sc('single or multiple map codes')} -> {sc('tap start')}\n\n"
        f"• {sc('target subscribers')}: `{SUBSCRIBER_COUNT}`\n"
        f"• {sc('server region')}: `{SERVER_REGION}`",
        parse_mode="Markdown",
    )


@dp.message(Command("run"))
async def cmd_run(message: types.Message, state: FSMContext):
    await state.clear()
    await message.answer(
        f"⚙ {sc('setup initialization')}\n"
        f"• {sc('subscriber count')}: `{SUBSCRIBER_COUNT}`\n"
        f"• {sc('server region')}: `{SERVER_REGION}`\n"
        f"• {sc('batch size')}: `{BATCH_SIZE}` ({sc('gap')}: `{int(BATCH_GAP_SEC)}s`)\n\n"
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

    semaphore = asyncio.Semaphore(CONCURRENCY_LIMIT)
    cookie_jar = aiohttp.CookieJar(unsafe=True)
    created_accounts = []
    failed_accounts = []
    done_count = 0

    batches = [list(range(start, min(start + BATCH_SIZE, count))) for start in range(0, count, BATCH_SIZE)]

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
                    failed_accounts.append(res)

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
                                f"• {sc('failed')}: `{len(failed_accounts)}`\n"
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
                            f"⏳ {sc('safe gap / cooldown')}\n\n"
                            f"• {sc('completed batch')}: `{batch_idx + 1}/{len(batches)}`\n"
                            f"• {sc('created so far')}: `{len(created_accounts)}`\n"
                            f"• {sc('waiting')}: `{int(BATCH_GAP_SEC)}s` {sc('before next 10 accounts')}..."
                        ),
                        parse_mode="Markdown",
                        reply_markup=stop_keyboard(job_id),
                    )
                except Exception:
                    pass
                await _sleep_with_stop(BATCH_GAP_SEC, stop_event)

    ACTIVE_JOBS[job_id]["accounts"] = created_accounts

    if not created_accounts:
        await bot.edit_message_text(
            chat_id=message.chat.id,
            message_id=live_msg.message_id,
            text=(
                f"❌ {sc('no accounts were created')}\n"
                f"• {sc('created')}: `0`\n"
                f"• {sc('failed')}: `{len(failed_accounts)}`"
            ),
            parse_mode="Markdown",
        )
        return

    await bot.edit_message_text(
        chat_id=message.chat.id,
        message_id=live_msg.message_id,
        text=(
            f"✅ {sc('accounts are ready')}\n\n"
            f"• {sc('prefix')}: `{prefix}`\n"
            f"• {sc('password')}: `{password}`\n"
            f"• {sc('referral code')}: `{ref_code}`\n"
            f"• {sc('total created')}: `{len(created_accounts)}`\n\n"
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
    maps = [m.strip() for m in (message.text or "").split(",") if m.strip()]
    if not maps:
        await message.answer(sc("please enter at least one valid map code."))
        return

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

    semaphore = asyncio.Semaphore(CONCURRENCY_LIMIT)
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
        