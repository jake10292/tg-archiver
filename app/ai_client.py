"""Multi-provider async LLM client (Gemini, Anthropic, OpenAI, OpenRouter, Ollama)."""

from __future__ import annotations

import json
import re
import time
from dataclasses import dataclass
from typing import Any

import httpx

from app.config import Settings
from app.db import Database

SUPPORTED_AI_PROVIDERS = ("gemini", "anthropic", "openai", "openrouter", "ollama")

DEFAULT_MODELS = {
    "gemini": "gemini-3.5-flash-lite",
    "anthropic": "claude-3-5-sonnet-latest",
    "openai": "gpt-4o-mini",
    "openrouter": "google/gemini-2.5-flash",
    "ollama": "qwen2.5:7b",
}

# Approximate per-1M token USD pricing for pre-run cost estimates and run summaries.
MODEL_PRICING_PER_1M_USD: dict[str, tuple[float, float]] = {
    "gemini-3.5-flash-lite": (0.30, 2.50),
    "gemini-2.5-flash-lite": (0.10, 0.40),
    "gemini-2.5-flash": (0.30, 2.50),
    "gemini-2.0-flash-lite": (0.075, 0.30),
    "gemini-2.0-flash": (0.10, 0.40),
    "gpt-4o-mini": (0.15, 0.60),
    "claude-3-5-sonnet-latest": (3.00, 15.00),
}


class AIRateLimitError(RuntimeError):
    """Raised on HTTP 429 / RESOURCE_EXHAUSTED with optional suggested backoff delay."""

    def __init__(self, message: str, *, retry_after_sec: float | None = None):
        super().__init__(message)
        self.retry_after_sec = retry_after_sec


class AIContentBlockedError(RuntimeError):
    """Raised when an LLM provider blocks a prompt or candidate via safety/content filtering."""

    def __init__(self, message: str, *, block_reason: str = ""):
        super().__init__(message)
        self.block_reason = block_reason


_GEMINI_SAFETY_SETTINGS = [
    {"category": "HARM_CATEGORY_HARASSMENT", "threshold": "BLOCK_LOW_AND_ABOVE"},
    {"category": "HARM_CATEGORY_HATE_SPEECH", "threshold": "BLOCK_LOW_AND_ABOVE"},
    {"category": "HARM_CATEGORY_SEXUALLY_EXPLICIT", "threshold": "BLOCK_LOW_AND_ABOVE"},
    {"category": "HARM_CATEGORY_DANGEROUS_CONTENT", "threshold": "BLOCK_LOW_AND_ABOVE"},
]


def estimate_text_tokens(text: str) -> int:
    """Estimate token count for mixed CJK + ASCII text conservatively."""
    if not text:
        return 0
    cjk_chars = len(re.findall(r"[\u3040-\u30ff\u3400-\u4dbf\u4e00-\u9fff\uf900-\ufaff\uac00-\ud7af]", text))
    other_chars = max(0, len(text) - cjk_chars)
    # CJK characters average ~1.1 tokens; ASCII/punctuation ~0.28 tokens/char
    return max(1, int(round(cjk_chars * 1.15 + other_chars * 0.28)))


def estimate_token_cost_usd(model: str, input_tokens: int, output_tokens: int) -> float:
    """Estimate USD cost from token counts using configured model pricing table."""
    m_low = (model or "").strip().lower().removeprefix("models/")
    in_price, out_price = (0.30, 2.50)
    for prefix, rates in MODEL_PRICING_PER_1M_USD.items():
        if m_low == prefix or m_low.startswith(prefix):
            in_price, out_price = rates
            break
    if "ollama" in m_low or ":" in m_low and m_low.startswith("qwen"):
        return 0.0
    cost = (max(0, int(input_tokens)) / 1_000_000.0) * in_price + (
        max(0, int(output_tokens)) / 1_000_000.0
    ) * out_price
    return round(cost, 6)


def _gemini_thinking_config(model_id: str) -> dict[str, Any] | None:
    """Return minimal/disabled thinkingConfig matching Gemini 3+ (`thinkingLevel`) vs 2.5 (`thinkingBudget`)."""
    low = (model_id or "").strip().lower().removeprefix("models/")
    if re.search(r"gemini-(?:3|4)(?:\.\d+)?", low):
        return {"thinkingLevel": "MINIMAL"}
    if "gemini-2.5" in low:
        return {"thinkingBudget": 0}
    return None


def _parse_retry_after(resp: httpx.Response) -> float | None:
    raw_hdr = resp.headers.get("retry-after") or resp.headers.get("Retry-After")
    if raw_hdr:
        try:
            val = float(raw_hdr.strip())
            if val > 0:
                return min(300.0, val)
        except ValueError:
            pass
    m = re.search(r'"retryDelay"\s*:\s*"(\d+(?:\.\d+)?)s"', resp.text or "")
    if m:
        try:
            return min(300.0, max(1.0, float(m.group(1))))
        except ValueError:
            pass
    return None


@dataclass
class AIConfig:
    provider: str
    model: str
    api_key: str
    ollama_base_url: str
    vision_enabled: bool


def resolve_ai_config(
    settings: Settings,
    db: Database,
    *,
    provider_override: str | None = None,
    model_override: str | None = None,
    api_key_override: str | None = None,
    ollama_base_url_override: str | None = None,
    vision_override: bool | None = None,
) -> AIConfig:
    """Merge encrypted UI AI settings from SQLite with `.env` defaults and optional overrides."""
    saved = db.get_ai_settings()
    provider = str(provider_override or saved.get("provider") or settings.ai_provider or "gemini").strip().lower()
    if provider not in SUPPORTED_AI_PROVIDERS:
        provider = "gemini"

    env_keys = {
        "gemini": settings.gemini_api_key,
        "anthropic": settings.anthropic_api_key,
        "openai": settings.openai_api_key,
        "openrouter": settings.openrouter_api_key,
        "ollama": "",
    }
    env_models = {
        "gemini": settings.gemini_model,
        "anthropic": settings.anthropic_model,
        "openai": settings.openai_model,
        "openrouter": settings.openrouter_model,
        "ollama": settings.ollama_model,
    }

    saved_keys = saved.get("api_keys") or {}
    saved_models = saved.get("models") or {}

    api_key = str(
        api_key_override if api_key_override is not None else (saved_keys.get(provider) or env_keys.get(provider) or "")
    ).strip()
    model = str(
        model_override if model_override else (saved_models.get(provider) or env_models.get(provider) or DEFAULT_MODELS[provider])
    ).strip()
    ollama_url = str(
        ollama_base_url_override
        if ollama_base_url_override
        else (saved.get("ollama_base_url") or settings.ollama_base_url or "http://127.0.0.1:11434")
    ).strip().rstrip("/")
    vision = (
        bool(vision_override)
        if vision_override is not None
        else (bool(saved["vision_enabled"]) if "vision_enabled" in saved else settings.ai_vision_enabled)
    )

    return AIConfig(
        provider=provider,
        model=model,
        api_key=api_key,
        ollama_base_url=ollama_url,
        vision_enabled=vision,
    )


def get_masked_ai_settings(settings: Settings, db: Database) -> dict[str, Any]:
    """Return AI settings for UI display with API keys masked."""
    saved = db.get_ai_settings()
    cfg = resolve_ai_config(settings, db)

    env_keys = {
        "gemini": settings.gemini_api_key,
        "anthropic": settings.anthropic_api_key,
        "openai": settings.openai_api_key,
        "openrouter": settings.openrouter_api_key,
        "ollama": "",
    }
    env_models = {
        "gemini": settings.gemini_model,
        "anthropic": settings.anthropic_model,
        "openai": settings.openai_model,
        "openrouter": settings.openrouter_model,
        "ollama": settings.ollama_model,
    }
    saved_keys = saved.get("api_keys") or {}
    saved_models = saved.get("models") or {}

    has_keys: dict[str, bool] = {}
    models: dict[str, str] = {}
    for p in SUPPORTED_AI_PROVIDERS:
        effective_key = str(saved_keys.get(p) or env_keys.get(p) or "").strip()
        has_keys[p] = bool(effective_key) if p != "ollama" else True
        models[p] = str(saved_models.get(p) or env_models.get(p) or DEFAULT_MODELS[p]).strip()

    return {
        "provider": cfg.provider,
        "model": cfg.model,
        "models": models,
        "has_keys": has_keys,
        "ollama_base_url": cfg.ollama_base_url,
        "vision_enabled": cfg.vision_enabled,
        "supported_providers": list(SUPPORTED_AI_PROVIDERS),
    }


def extract_json_from_llm_text(raw_text: str) -> dict[str, Any]:
    """Strip markdown fences and parse the outermost JSON object from LLM text."""
    text = (raw_text or "").strip()
    if not text:
        raise ValueError("LLM returned an empty response.")

    # Remove ```json ... ``` fences if present
    fence_m = re.search(r"```(?:json)?\s*([\s\S]*?)```", text, re.IGNORECASE)
    if fence_m:
        text = fence_m.group(1).strip()

    try:
        parsed = json.loads(text)
        if isinstance(parsed, dict):
            return parsed
    except json.JSONDecodeError:
        pass

    start = text.find("{")
    end = text.rfind("}")
    if start != -1 and end > start:
        candidate = text[start : end + 1]
        try:
            parsed = json.loads(candidate)
            if isinstance(parsed, dict):
                return parsed
        except json.JSONDecodeError as exc:
            raise ValueError(f"Malformed JSON from LLM: {exc}") from exc

    raise ValueError("LLM response did not contain a valid JSON object.")


class MultiProviderAIClient:
    """Uniform async JSON/vision completion client for Gemini, Anthropic, OpenAI, OpenRouter, and Ollama."""

    def __init__(self, config: AIConfig, http_client: httpx.AsyncClient | None = None):
        self.config = config
        self._http = http_client

    async def complete_json(
        self,
        *,
        system_prompt: str,
        user_prompt: str,
        image_base64_png: str | None = None,
        timeout_sec: float = 60.0,
    ) -> dict[str, Any]:
        """Execute a completion against the configured provider and return parsed JSON."""
        res = await self.complete_json_with_meta(
            system_prompt=system_prompt,
            user_prompt=user_prompt,
            image_base64_png=image_base64_png,
            timeout_sec=timeout_sec,
        )
        return res["data"]

    async def complete_json_with_meta(
        self,
        *,
        system_prompt: str,
        user_prompt: str,
        image_base64_png: str | None = None,
        timeout_sec: float = 60.0,
        minimal_thinking: bool = False,
        response_schema: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Execute a JSON completion and return `{data, usage, provider, model}`."""
        p = self.config.provider
        if p != "ollama" and not self.config.api_key:
            raise RuntimeError(
                f"No API key configured for AI provider '{p}'. Set it in .env or AI Settings."
            )

        owns_client = self._http is None
        client = self._http or httpx.AsyncClient(timeout=timeout_sec)
        usage: dict[str, int] = {
            "input_tokens": 0,
            "output_tokens": 0,
            "thinking_tokens": 0,
            "total_tokens": 0,
        }
        try:
            if p == "gemini":
                raw, usage = await self._call_gemini(
                    client,
                    system_prompt,
                    user_prompt,
                    image_base64_png,
                    minimal_thinking=minimal_thinking,
                    response_schema=response_schema,
                )
            elif p == "anthropic":
                raw, usage = await self._call_anthropic(client, system_prompt, user_prompt, image_base64_png)
            elif p in {"openai", "openrouter"}:
                raw, usage = await self._call_openai_compat(client, p, system_prompt, user_prompt, image_base64_png)
            elif p == "ollama":
                raw, usage = await self._call_ollama(client, system_prompt, user_prompt, image_base64_png)
            else:
                raise ValueError(f"Unsupported AI provider: {p}")
            return {
                "data": extract_json_from_llm_text(raw),
                "usage": usage,
                "provider": p,
                "model": self.config.model,
            }
        finally:
            if owns_client:
                await client.aclose()

    async def test_connection(self) -> dict[str, Any]:
        t0 = time.monotonic()
        try:
            res = await self.complete_json(
                system_prompt="Respond strictly with JSON.",
                user_prompt='Return exactly {"ok": true, "status": "ready"}',
                timeout_sec=20.0,
            )
            ms = int((time.monotonic() - t0) * 1000)
            return {
                "ok": bool(res.get("ok", True)),
                "provider": self.config.provider,
                "model": self.config.model,
                "latency_ms": ms,
                "message": f"Connected to {self.config.provider} ({self.config.model}) in {ms} ms.",
            }
        except Exception as exc:
            return {
                "ok": False,
                "provider": self.config.provider,
                "model": self.config.model,
                "message": f"AI connection failed: {exc}",
            }

    async def _call_gemini(
        self,
        client: httpx.AsyncClient,
        system_prompt: str,
        user_prompt: str,
        image_b64: str | None,
        *,
        minimal_thinking: bool = False,
        response_schema: dict[str, Any] | None = None,
    ) -> tuple[str, dict[str, int]]:
        model_id = self.config.model.removeprefix("models/")
        url = f"https://generativelanguage.googleapis.com/v1beta/models/{model_id}:generateContent"
        parts: list[dict[str, Any]] = [{"text": user_prompt}]
        if image_b64:
            parts.append({"inlineData": {"mimeType": "image/png", "data": image_b64}})

        gen_cfg: dict[str, Any] = {
            "temperature": 0.1,
            "responseMimeType": "application/json",
        }
        if response_schema:
            gen_cfg["responseSchema"] = response_schema
        if minimal_thinking:
            t_cfg = _gemini_thinking_config(model_id)
            if t_cfg:
                gen_cfg["thinkingConfig"] = t_cfg

        payload: dict[str, Any] = {
            "systemInstruction": {"parts": [{"text": system_prompt}]},
            "contents": [{"role": "user", "parts": parts}],
            "generationConfig": gen_cfg,
            "safetySettings": _GEMINI_SAFETY_SETTINGS,
        }
        resp = await client.post(url, params={"key": self.config.api_key}, json=payload)
        if resp.status_code == 400 and "responseschema" in (resp.text or "").lower().replace("_", "") and "responseSchema" in gen_cfg:
            gen_cfg.pop("responseSchema", None)
            resp = await client.post(url, params={"key": self.config.api_key}, json=payload)
        if resp.status_code == 400 and "thinking" in (resp.text or "").lower() and "thinkingConfig" in gen_cfg:
            gen_cfg.pop("thinkingConfig", None)
            resp = await client.post(url, params={"key": self.config.api_key}, json=payload)
        if resp.status_code == 400 and "temperature" in (resp.text or "").lower() and "temperature" in gen_cfg:
            gen_cfg.pop("temperature", None)
            resp = await client.post(url, params={"key": self.config.api_key}, json=payload)
        if resp.status_code == 429 or "RESOURCE_EXHAUSTED" in (resp.text or ""):
            raise AIRateLimitError(
                f"Gemini API HTTP {resp.status_code}: {resp.text[:400]}",
                retry_after_sec=_parse_retry_after(resp),
            )
        if resp.status_code >= 400:
            raise RuntimeError(f"Gemini API HTTP {resp.status_code}: {resp.text[:400]}")
        data = resp.json()
        candidates = data.get("candidates") or []
        if not candidates:
            pf = data.get("promptFeedback") or {}
            block_reason = str(pf.get("blockReason") or "").strip()
            if block_reason:
                raise AIContentBlockedError(
                    f"Gemini blocked prompt ({block_reason})",
                    block_reason=block_reason,
                )
            raise RuntimeError(f"Gemini returned no candidates: {data}")
        finish_reason = str(candidates[0].get("finishReason") or "").strip().upper()
        out_parts = (candidates[0].get("content") or {}).get("parts") or []
        text_out = "".join(str(pt.get("text") or "") for pt in out_parts)
        if not text_out.strip() and finish_reason in {
            "SAFETY",
            "PROHIBITED_CONTENT",
            "BLOCKLIST",
            "RECITATION",
            "SPII",
        }:
            raise AIContentBlockedError(
                f"Gemini blocked response ({finish_reason})",
                block_reason=finish_reason,
            )
        um = data.get("usageMetadata") or {}
        in_tok = int(um.get("promptTokenCount") or 0)
        out_tok = int(um.get("candidatesTokenCount") or 0)
        think_tok = int(um.get("thoughtsTokenCount") or 0)
        tot_tok = int(um.get("totalTokenCount") or (in_tok + out_tok + think_tok))
        return text_out, {
            "input_tokens": in_tok,
            "output_tokens": out_tok,
            "thinking_tokens": think_tok,
            "total_tokens": tot_tok,
        }

    async def _call_anthropic(
        self,
        client: httpx.AsyncClient,
        system_prompt: str,
        user_prompt: str,
        image_b64: str | None,
    ) -> tuple[str, dict[str, int]]:
        content: list[dict[str, Any]] = []
        if image_b64:
            content.append(
                {
                    "type": "image",
                    "source": {
                        "type": "base64",
                        "media_type": "image/png",
                        "data": image_b64,
                    },
                }
            )
        content.append({"type": "text", "text": user_prompt})
        resp = await client.post(
            "https://api.anthropic.com/v1/messages",
            headers={
                "x-api-key": self.config.api_key,
                "anthropic-version": "2023-06-01",
                "content-type": "application/json",
            },
            json={
                "model": self.config.model,
                "max_tokens": 4096,
                "temperature": 0.1,
                "system": system_prompt,
                "messages": [{"role": "user", "content": content}],
            },
        )
        if resp.status_code == 429:
            raise AIRateLimitError(
                f"Anthropic API HTTP 429: {resp.text[:400]}",
                retry_after_sec=_parse_retry_after(resp),
            )
        if resp.status_code >= 400:
            raise RuntimeError(f"Anthropic API HTTP {resp.status_code}: {resp.text[:400]}")
        data = resp.json()
        blocks = data.get("content") or []
        um = data.get("usage") or {}
        in_tok = int(um.get("input_tokens") or 0)
        out_tok = int(um.get("output_tokens") or 0)
        return "".join(str(b.get("text") or "") for b in blocks if b.get("type") == "text"), {
            "input_tokens": in_tok,
            "output_tokens": out_tok,
            "thinking_tokens": 0,
            "total_tokens": in_tok + out_tok,
        }

    async def _call_openai_compat(
        self,
        client: httpx.AsyncClient,
        provider: str,
        system_prompt: str,
        user_prompt: str,
        image_b64: str | None,
    ) -> tuple[str, dict[str, int]]:
        base = (
            "https://openrouter.ai/api/v1/chat/completions"
            if provider == "openrouter"
            else "https://api.openai.com/v1/chat/completions"
        )
        headers = {
            "Authorization": f"Bearer {self.config.api_key}",
            "Content-Type": "application/json",
        }
        if provider == "openrouter":
            headers["HTTP-Referer"] = "http://127.0.0.1:8000"
            headers["X-Title"] = "tg_archiver"

        if image_b64:
            user_content: Any = [
                {"type": "text", "text": user_prompt},
                {"type": "image_url", "image_url": {"url": f"data:image/png;base64,{image_b64}"}},
            ]
        else:
            user_content = user_prompt

        body: dict[str, Any] = {
            "model": self.config.model,
            "temperature": 0.1,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_content},
            ],
        }
        if provider == "openai":
            body["response_format"] = {"type": "json_object"}

        resp = await client.post(base, headers=headers, json=body)
        if resp.status_code == 429:
            raise AIRateLimitError(
                f"{provider} API HTTP 429: {resp.text[:400]}",
                retry_after_sec=_parse_retry_after(resp),
            )
        if resp.status_code >= 400:
            raise RuntimeError(f"{provider} API HTTP {resp.status_code}: {resp.text[:400]}")
        data = resp.json()
        choices = data.get("choices") or []
        if not choices:
            raise RuntimeError(f"{provider} returned no choices: {data}")
        um = data.get("usage") or {}
        in_tok = int(um.get("prompt_tokens") or 0)
        out_tok = int(um.get("completion_tokens") or 0)
        return str((choices[0].get("message") or {}).get("content") or ""), {
            "input_tokens": in_tok,
            "output_tokens": out_tok,
            "thinking_tokens": 0,
            "total_tokens": int(um.get("total_tokens") or (in_tok + out_tok)),
        }

    async def _call_ollama(
        self,
        client: httpx.AsyncClient,
        system_prompt: str,
        user_prompt: str,
        image_b64: str | None,
    ) -> tuple[str, dict[str, int]]:
        msg: dict[str, Any] = {"role": "user", "content": user_prompt}
        if image_b64:
            msg["images"] = [image_b64]
        resp = await client.post(
            f"{self.config.ollama_base_url}/api/chat",
            json={
                "model": self.config.model,
                "stream": False,
                "format": "json",
                "messages": [
                    {"role": "system", "content": system_prompt},
                    msg,
                ],
            },
        )
        if resp.status_code >= 400:
            raise RuntimeError(f"Ollama API HTTP {resp.status_code}: {resp.text[:400]}")
        data = resp.json()
        in_tok = int(data.get("prompt_eval_count") or 0)
        out_tok = int(data.get("eval_count") or 0)
        return str((data.get("message") or {}).get("content") or ""), {
            "input_tokens": in_tok,
            "output_tokens": out_tok,
            "thinking_tokens": 0,
            "total_tokens": in_tok + out_tok,
        }
