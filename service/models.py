"""Pydantic models for the reasoning worker.

RiskBrief is the validation boundary between the model's (messy) JSON output and the database. The
real reasoner extracts the first {...} block from the model response and validates it here; anything
that doesn't fit these types is rejected and falls back to a template brief.
"""

from typing import Literal

from pydantic import BaseModel, Field, field_validator

# The attribution verdict. A closed set so the model can't invent a label the store/serve layer
# doesn't understand — an out-of-set value fails validation and triggers the fallback path.
Label = Literal[
    "natural",  # tectonic / no human cause
    "induced-injection",  # wastewater or fluid injection (oil & gas)
    "induced-geothermal",  # geothermal operations
    "induced-mining",  # mining / extraction
    "volcanic",  # volcanic or magmatic origin
    "uncertain",  # signals conflict or are too thin to attribute
]


class RiskBrief(BaseModel):
    """The reasoning verdict for one event: attribution label, confidence, and the brief."""

    label: Label
    brief: str
    is_sequence: bool
    confidence: float = Field(ge=0.0, le=1.0)  # 0..1; the confidence branch reads this

    @field_validator("label", mode="before")
    @classmethod
    def _normalize_label(cls, v: object) -> object:
        # Coerce casing/separators before the Literal check ("Induced Injection" -> "induced-injection")
        # so trivial formatting drift doesn't force a fallback. A genuinely wrong label still fails.
        if isinstance(v, str):
            return v.strip().lower().replace(" ", "-").replace("_", "-")
        return v
