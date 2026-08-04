"""
Gemini adapter for code_generator.LLMClient.

Uses the current `google-genai` SDK (package: google-genai, import:
`from google import genai`) — confirmed against Google's official docs,
not the older/deprecated `google-generativeai` package.

Model: gemini-2.5-flash. Chosen over Groq for this project because our
prompts carry full DataHub schema/lineage/governance context per table,
which can run several thousand tokens — Gemini's free tier gives ~1M
tokens/minute vs Groq's 6,000-30,000 TPM, so a single context-heavy
prompt won't immediately trip a rate limit. Free tier: ~1,500 requests/day,
15 RPM, no credit card required (as of mid-2026 — verify at
https://ai.google.dev/gemini-api/docs/rate-limits if this drifts).
"""

from __future__ import annotations

import os

from google import genai
from google.genai import errors as genai_errors


class GeminiClientError(RuntimeError):
    """Raised when the Gemini API call fails or returns an unusable result."""


class GeminiClient:
    """Concrete LLMClient implementation backed by Gemini 2.5 Flash."""

    def __init__(self, api_key: str | None = None, model: str = "gemini-flash-latest"):
        key = api_key or os.environ.get("GEMINI_API_KEY")
        if not key:
            raise GeminiClientError(
                "No Gemini API key found. Set GEMINI_API_KEY in your .env, "
                "or pass api_key= explicitly."
            )
        self._client = genai.Client(api_key=key)
        self._model = model

    def generate(self, prompt: str) -> str:
        try:
            response = self._client.models.generate_content(
                model=self._model,
                contents=prompt,
            )
        except genai_errors.APIError as exc:
            raise GeminiClientError(
                f"Gemini API call failed (code={getattr(exc, 'code', '?')}): {exc}"
            ) from exc

        text = getattr(response, "text", None)
        if not text:
            raise GeminiClientError(
                f"Gemini returned an empty response. Full response: {response!r}"
            )
        return text