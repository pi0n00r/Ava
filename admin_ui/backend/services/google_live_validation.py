# AI-NOTICE:Schema-Version=0.1
# AI-NOTICE:License=AGPL-3.0-or-later
# AI-NOTICE:Project=Ava
# AI-NOTICE:Repository=https://github.com/pi0n00r/Ava

from typing import Any, Dict, List, Optional

from src.utils.provider_catalog import GOOGLE_FAST_LIVE_MODELS, provider_default, provider_models


GOOGLE_LIVE_DEFAULT_MODEL = provider_default("google_live", "llm_model")
GOOGLE_MODELS_URL = "https://generativelanguage.googleapis.com/v1beta/models"
GOOGLE_LIVE_PREFERRED_MODELS = [
    GOOGLE_LIVE_DEFAULT_MODEL,
    "gemini-2.5-flash-native-audio-latest",
    "gemini-2.5-flash-native-audio-preview-12-2025",
    "gemini-2.5-flash-native-audio-preview-09-2025",
    "gemini-3.1-flash-live-preview",
    "gemini-live-2.5-flash-native-audio",
    "gemini-live-2.5-flash-preview-native-audio-09-2025",
    "gemini-live-2.5-flash-preview",
    "gemini-4-live",
]

GOOGLE_LIVE_OPT_IN_MODELS = frozenset(GOOGLE_FAST_LIVE_MODELS) | {"gemini-3.8-live-extended-thinking"}
GOOGLE_LIVE_DEVELOPER_MODELS = frozenset(
    model["id"] for model in provider_models("google_live", "live")
    if model.get("api") in {"both", "developer"}
) | {"gemini-live-2.5-flash-preview"}  # Existing Developer API alias.

GOOGLE_LIVE_DISCOVERY_WARNING = (
    "Google API key validated, but Google's models endpoint did not advertise "
    "Live-capable models for this key. Setup will continue using the default "
    f"Gemini Live model ({GOOGLE_LIVE_DEFAULT_MODEL}). If calls fail, verify "
    "Live API access, billing/quota, and model availability in AI Studio."
)


def extract_google_live_models(models: List[Dict[str, Any]]) -> List[str]:
    """Discover supported conversational models using the Bidi transport.

    Translation, transcription and Duplex require separate workflows. Discovery
    must not turn a newly advertised model into a conversational default.
    """
    live_models: List[str] = []
    for model in models:
        methods = model.get("supportedGenerationMethods", [])
        if "bidiGenerateContent" in methods:
            model_name = model.get("name", "").removeprefix("models/")
            if model_name in GOOGLE_LIVE_DEVELOPER_MODELS and model_name not in live_models:
                live_models.append(model_name)
    return live_models


def select_google_live_model(live_models: List[str]) -> Optional[str]:
    """Pick the best available Google Live model using preferred order."""
    for preferred_model in GOOGLE_LIVE_PREFERRED_MODELS:
        if preferred_model in live_models:
            return preferred_model
    return None


def build_google_key_validation_result(models: List[Dict[str, Any]]) -> Dict[str, Any]:
    """
    Build the Admin UI key-validation response for Google Developer API keys.

    `models.list` is useful for discovery, but it is not a reliable hard gate for
    Live API access across free-tier and preview-model projects. A successful
    models response proves the key is usable; missing Live model metadata should
    warn the operator rather than blocking setup.
    """
    live_models = extract_google_live_models(models)

    if not live_models:
        return {
            "valid": True,
            "message": GOOGLE_LIVE_DISCOVERY_WARNING,
            "warning": GOOGLE_LIVE_DISCOVERY_WARNING,
            "selected_model": GOOGLE_LIVE_DEFAULT_MODEL,
            "available_models": [],
        }

    selected_model = select_google_live_model(live_models)
    if selected_model:
        return {
            "valid": True,
            "message": f"Google API key is valid. Live model '{selected_model}' is available.",
            "selected_model": selected_model,
            "available_models": live_models,
        }

    warning = (
        "Google API key is valid. The discovered Live models require explicit "
        "selection in the Google Live provider form. Setup keeps the default "
        f"model ({GOOGLE_LIVE_DEFAULT_MODEL}); verify access before calling."
    )
    return {
        "valid": True,
        "message": warning,
        "warning": warning,
        "selected_model": GOOGLE_LIVE_DEFAULT_MODEL,
        "available_models": live_models,
    }
