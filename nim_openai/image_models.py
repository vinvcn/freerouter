"""Explicit, verified-at-runtime capabilities for NVIDIA image Playgrounds."""

from __future__ import annotations

from dataclasses import dataclass
from urllib.parse import urlsplit


@dataclass(frozen=True)
class ImageModel:
    public_id: str
    slug: str
    label: str
    route: str
    artifact: str
    function_id: str | None
    max_prompt: int
    default_steps: int
    min_steps: int
    max_steps: int
    ratios: dict[str, tuple[int, int]]
    predefined_images: int = 0
    available: bool = True
    unavailable_reason: str | None = None

    @property
    def page_url(self) -> str:
        return f"https://build.nvidia.com/{self.route}/playground"

    @property
    def page_url_substr(self) -> str:
        return f"build.nvidia.com/{self.route}/playground"

    def matches_page_url(self, url: str) -> bool:
        """Match only the canonical composer, not the model-card route."""
        parsed = urlsplit(url)
        return (
            parsed.hostname == "build.nvidia.com"
            and parsed.path.rstrip("/") == f"/{self.route}/playground"
        )

    @property
    def buildapi_url(self) -> str:
        return (
            "https://buildapi.ngc.nvidia.com/v2/predict/models/"
            f"qc69jvmznzxy/{self.artifact}"
        )

    @property
    def owned_by(self) -> str:
        return self.route.split("/", 1)[0]

    def capabilities(self) -> dict[str, object]:
        return {
            "generate": self.available,
            "edit_predefined": self.available and self.predefined_images > 0,
            "edit_upload": False,
            "predefined_images": self.predefined_images,
            "max_prompt": self.max_prompt,
            "steps": {
                "default": self.default_steps,
                "min": self.min_steps,
                "max": self.max_steps,
            },
            "ratios": list(self.ratios),
            "sizes": [f"{width}x{height}" for width, height in self.ratios.values()],
            "available": self.available,
            "unavailable_reason": self.unavailable_reason,
            "edit_upload_reason": (
                "The hosted Preview accepts only NVIDIA's predefined reference images; "
                "arbitrary local-image upload is not exposed by its verified schema."
            ),
        }


def _ratios(*, inverted: bool = False) -> dict[str, tuple[int, int]]:
    dimensions = {
        "1:1": (1024, 1024),
        "16:9": (1344, 768),
        "9:16": (768, 1344),
        "5:4": (1152, 896),
        "4:5": (896, 1152),
        "3:2": (1216, 832),
        "2:3": (832, 1216),
    }
    if not inverted:
        return dimensions
    return {
        key: value if key == "1:1" else value[::-1] for key, value in dimensions.items()
    }


IMAGE_MODELS = (
    ImageModel(
        public_id="playground-image/black-forest-labs/flux-3-image-klein",
        slug="flux3",
        label="FLUX 3 Image Klein",
        route="black-forest-labs/flux-3-image-klein",
        artifact="flux-3-image-klein",
        function_id="c157541a-5779-400c-a785-6638465d8ebc",
        max_prompt=2000,
        default_steps=16,
        min_steps=1,
        max_steps=50,
        ratios=_ratios(),
        predefined_images=4,
    ),
    ImageModel(
        public_id="playground-image/qwen/qwen-image",
        slug="qwen-image",
        label="Qwen Image",
        route="qwen/qwen-image",
        artifact="qwen-image",
        function_id=None,
        max_prompt=10000,
        default_steps=50,
        min_steps=5,
        max_steps=100,
        ratios={},
        available=False,
        unavailable_reason=(
            "The live NVIDIA qwen-image page renders only its Model Card without "
            "an image composer or hCaptcha; its public spec has no Preview function id."
        ),
    ),
    ImageModel(
        public_id="playground-image/qwen/qwen-image-edit",
        slug="qwen-image-edit",
        label="Qwen Image Edit",
        route="qwen/qwen-image-edit",
        artifact="qwen-image-edit",
        function_id=None,
        max_prompt=10000,
        default_steps=50,
        min_steps=5,
        max_steps=100,
        ratios={},
        available=False,
        unavailable_reason=(
            "The live NVIDIA page renders only the Model Card without an image "
            "composer or hCaptcha; /playground is not a valid route and the public "
            "spec has no Preview function id."
        ),
    ),
    ImageModel(
        public_id="playground-image/black-forest-labs/flux.2-klein-4b",
        slug="flux2",
        label="FLUX.2 Klein 4B",
        route="black-forest-labs/flux_2-klein-4b",
        artifact="flux_2-klein-4b",
        function_id="f67e96d8-1c4e-422e-a913-90f00e19aa9a",
        max_prompt=10000,
        default_steps=4,
        min_steps=1,
        max_steps=4,
        ratios=_ratios(inverted=True),
        predefined_images=3,
    ),
)
IMAGE_MODEL_MAP = {model.public_id: model for model in IMAGE_MODELS}


def model_by_id(public_id: str) -> ImageModel | None:
    return IMAGE_MODEL_MAP.get(public_id)
