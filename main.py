import asyncio
from aiohttp import web
from aiogram import Bot, types
from config import BOT_TOKEN, PORT
from handlers import dp


async def health_handler(request: web.Request) -> web.Response:
    return web.Response(text="OK")


async def start_web_server() -> web.AppRunner:
    app = web.Application()
    app.router.add_get("/", health_handler)
    app.router.add_get("/health", health_handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", PORT)
    await site.start()
    return runner


async def main() -> None:
    if not BOT_TOKEN:
        raise RuntimeError("BOT_TOKEN environment variable is missing.")

    runner = await start_web_server()
    bot = Bot(token=BOT_TOKEN)
    try:
        await bot.set_my_commands(
            [
                types.BotCommand(command="start", description="Start the bot"),
                types.BotCommand(command="run", description="Create accounts and run map job"),
                types.BotCommand(command="id", description="Show your Telegram ID"),
                types.BotCommand(command="help", description="Show commands and usage guide"),
                types.BotCommand(command="settings", description="Admin: view current bot settings"),
                types.BotCommand(command="setgap", description="Admin: edit gaps and batch settings"),
                types.BotCommand(command="setchannel", description="Admin: set or disable force join channel"),
            ]
        )
        await dp.start_polling(bot)
    finally:
        await runner.cleanup()
        await bot.session.close()


if __name__ == "__main__":
    asyncio.run(main())
