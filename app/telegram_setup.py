"""Single-operator Telegram onboarding. Challenges never leave process memory."""
import asyncio
import re
import time

from fastapi import FastAPI, HTTPException, Request
from telethon import errors

from app.config import Settings
from app.db import Database
from app.telegram_client import TelegramSessionManager


def register_setup(app: FastAPI, cfg: Settings, db: Database, pool: TelegramSessionManager):
    pending = None
    lock = asyncio.Lock()

    @app.post("/api/telegram/sign-in")
    async def sign_in(request: Request):
        nonlocal pending
        if not getattr(request.state, "dashboard_user", None) or not db.crypto:
            raise HTTPException(403, "Configure dashboard authentication and APP_ENCRYPTION_KEY first.")
        if request.headers.get("X-Studio-Setup") != "1":
            raise HTTPException(403, "Use the Telegram Channels form.")
        try:
            body = await request.json()
            if not isinstance(body, dict):
                raise ValueError
            action = body["action"]
            if action not in ("send", "code", "password"):
                raise ValueError
            if action == "send":
                if bool(body.get("api_id")) != bool(body.get("api_hash")):
                    raise ValueError
                saved = db.telegram_api() if not cfg.api_id else {}
                api_id = int(body.get("api_id") or saved.get("api_id") or cfg.api_id)
                api_hash = str(body.get("api_hash") or saved.get("api_hash") or cfg.api_hash).strip()
                if cfg.api_id and cfg.api_hash and (api_id, api_hash) != (cfg.api_id, cfg.api_hash):
                    raise HTTPException(400, "API credentials are managed in the environment. Leave both fields blank.")
                phone = str(body["phone"]).strip()
                if not (0 < api_id < 2**31 and re.fullmatch(r"[a-fA-F0-9]{32}", api_hash)
                        and re.fullmatch(r"\+[0-9]{6,15}", phone)):
                    raise ValueError
            elif not isinstance(body.get(action), str) or not body[action]:
                raise ValueError
        except (ValueError, KeyError, TypeError, OverflowError):
            raise HTTPException(400, "Check your API credentials, international phone number or verification input.") from None

        async with lock:
            if action == "send":
                pending = None
            elif not pending or pending["expires"] <= time.monotonic() or pending["step"] != action:
                pending = None
                raise HTTPException(409, "Start again to request a fresh code.")
            try:
                async with pool.sign_in_client((api_id, api_hash) if action == "send" else None) as client:
                    if await client.is_user_authorized():
                        pending = None
                        return {"step": "connected"}
                    if action == "send":
                        sent = await client.send_code_request(phone)
                        if not (cfg.api_id and cfg.api_hash):
                            db.save_telegram_api(api_id, api_hash)
                        pending = dict(phone=phone, token=sent.phone_code_hash,
                                       expires=time.monotonic() + 300, step="code")
                    elif action == "code":
                        try:
                            await client.sign_in(phone=pending["phone"], code=body["code"].strip(),
                                                 phone_code_hash=pending["token"])
                        except errors.SessionPasswordNeededError:
                            pending["step"] = "password"
                        else:
                            pending = None
                    else:
                        await client.sign_in(password=body["password"])
                        pending = None
                    return {"step": pending["step"] if pending else "connected"}
            except errors.FloodWaitError as exc:
                raise HTTPException(429, f"Telegram requested a wait of {exc.seconds} seconds.") from None
            except errors.PhoneCodeExpiredError:
                pending = None
                raise HTTPException(409, "Code expired. Request a new one.") from None
            except errors.RPCError:
                raise HTTPException(400, "Telegram rejected this step. Check your details and try again.") from None
            except RuntimeError:
                raise HTTPException(409, "Wait for active Telegram work to finish, then try again.") from None
            except Exception:
                raise HTTPException(502, "Could not complete Telegram setup. Check connectivity and storage.") from None
