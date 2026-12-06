"""Config layer: which app a work engine's OpenAI routes run (``LPB_OPENAI_APP``, ``LPB_OPENAI_MODELS``),
mixed into ``EngineSettings`` (docs/RELIABILITY.md#configuration, docs/contracts/engine.md#openai-routes).
"""

from typing import Any

from pydantic import Field, field_validator, model_validator

from livepeer_builder.config.pairs import comma_pairs
from livepeer_builder.contracts import Contract
from livepeer_builder.contracts.discovery import is_text
from livepeer_builder.contracts.openai import OpenAIApps


class OpenAISettings(Contract):
    """At most one of the two; with neither the OpenAI routes do not exist."""

    # Every request runs on this app, whatever its model, such as blueclaw/chat/qwen3.8-27b.
    openai_app: str | None = Field(default=None, min_length=1, max_length=256)
    # The app each model runs on, as model=app pairs separated by commas, such as
    # Qwen4-35B-A3B=blueclaw/chat/qwen4-35b-a3b. The model is the name the runner serves. Adds GET /v1/models.
    openai_models: dict[str, str] = Field(default_factory=dict)

    @field_validator("openai_models", mode="before")
    @classmethod
    def _model_pairs(cls, value: Any) -> Any:
        example = "Qwen4-35B-A3B=blueclaw/chat/qwen4-35b-a3b"
        return comma_pairs(value, "LPB_OPENAI_MODELS", "model=app", example)

    @field_validator("openai_models")
    @classmethod
    def _model_names(cls, value: dict[str, str]) -> dict[str, str]:
        for model, app in value.items():
            if len(model) > 200 or not is_text(model) or not 0 < len(app) <= 256 or not is_text(app):
                raise ValueError(
                    "each LPB_OPENAI_MODELS model is text of at most 200 characters, and each app text of at "
                    "most 256"
                )
        return value

    @model_validator(mode="after")
    def _one_way(self) -> "OpenAISettings":
        if self.openai_app is not None and self.openai_models:
            raise ValueError(
                "set LPB_OPENAI_APP (one app for every request) or LPB_OPENAI_MODELS (the app each model "
                "runs on), not both"
            )
        return self

    def openai_apps(self) -> OpenAIApps | None:
        """Which app the OpenAI routes run, or ``None`` when the engine has none: no such routes."""
        if self.openai_app is None and not self.openai_models:
            return None
        return OpenAIApps(app=self.openai_app, models=self.openai_models)
