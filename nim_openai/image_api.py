"""Validation and binary storage for the isolated image provider."""

from __future__ import annotations

import base64
import binascii
import hashlib
import os
import struct
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, Field

from .errors import InvalidRequest, OpenAIError, UpstreamProtocolError
from .image_models import ImageModel, model_by_id


class ImageRequest(BaseModel):
    model: str
    prompt: str
    n: int = 1
    size: str = "1024x1024"
    response_format: Literal["b64_json", "url"] = "b64_json"
    steps: int | None = Field(default=None, strict=True)
    reference: int | None = Field(default=None, ge=0, strict=True)
    # JSON edits accept the same base64/data-URL form as the UI's JSON option.
    image: str | None = None


@dataclass(frozen=True)
class ImageJob:
    model: ImageModel
    prompt: str
    ratio: str
    steps: int
    reference: int | None
    response_format: str

    @property
    def width(self) -> int:
        return self.model.ratios[self.ratio][0]

    @property
    def height(self) -> int:
        return self.model.ratios[self.ratio][1]

    def upstream_payload(self) -> dict[str, Any]:
        body: dict[str, Any] = {
            "prompt": self.prompt,
            "width": self.width,
            "height": self.height,
            "steps": self.steps,
        }
        if self.reference is not None:
            body["image"] = [f"data:image/png;example_id,{self.reference}"]
        return body


def image_data_url(data: bytes, filename: str = "image") -> str:
    """Validate one bounded local raster image without decoding it."""
    if len(data) > 10 * 1024 * 1024:
        raise InvalidRequest("input image exceeds 10 MiB", code="image_too_large")
    if data.startswith(b"\x89PNG\r\n\x1a\n"):
        mime = "image/png"
    elif data.startswith(b"\xff\xd8\xff") and data.endswith(b"\xff\xd9"):
        mime = "image/jpeg"
    elif data.startswith((b"GIF87a", b"GIF89a")):
        mime = "image/gif"
    elif data.startswith(b"RIFF") and data[8:12] == b"WEBP":
        mime = "image/webp"
    else:
        raise InvalidRequest(
            f"{filename}: expected PNG, JPEG, GIF or WebP image bytes",
            code="invalid_image",
        )
    return f"data:{mime};base64,{base64.b64encode(data).decode('ascii')}"


def validate_job(body: dict[str, Any], *, editing: bool) -> ImageJob:
    try:
        req = ImageRequest.model_validate(body)
    except ValueError as exc:
        raise InvalidRequest(f"invalid image request: {exc}") from exc
    model = model_by_id(req.model)
    if model is None:
        raise InvalidRequest(
            f"unknown image model: {req.model}", code="model_not_found"
        )
    if not model.available:
        raise OpenAIError(
            model.unavailable_reason or "This model is not currently available.",
            status_code=503,
            code="model_unavailable",
        )
    prompt = req.prompt.strip()
    if not prompt:
        raise InvalidRequest("prompt must not be empty", code="invalid_prompt")
    if len(prompt) > model.max_prompt:
        raise InvalidRequest(
            f"prompt exceeds the model's {model.max_prompt}-character limit",
            code="invalid_prompt",
        )
    if req.n != 1:
        raise InvalidRequest(
            "the hosted Preview supports exactly n=1", code="unsupported_n"
        )
    ratio = next(
        (
            key
            for key, size in model.ratios.items()
            if f"{size[0]}x{size[1]}" == req.size
        ),
        None,
    )
    if ratio is None:
        supported = sorted({f"{w}x{h}" for w, h in model.ratios.values()})
        raise InvalidRequest(
            f"unsupported size {req.size!r}; supported: {', '.join(supported) or 'none verified'}",
            code="unsupported_size",
        )
    steps = req.steps if req.steps is not None else model.default_steps
    if not model.min_steps <= steps <= model.max_steps:
        raise InvalidRequest(
            f"steps must be {model.min_steps}..{model.max_steps} for {model.public_id}",
            code="unsupported_steps",
        )
    if editing and req.reference is None and req.image is None:
        raise InvalidRequest(
            "editing requires reference or image", code="image_required"
        )
    if not editing and (req.reference is not None or req.image is not None):
        raise InvalidRequest(
            "use /v1/images/edits with a reference index or input image",
            code="unexpected_image",
        )
    if req.reference is not None and req.image is not None:
        raise InvalidRequest(
            "choose reference or image, not both", code="ambiguous_image"
        )
    if req.reference is not None and req.reference >= model.predefined_images:
        raise InvalidRequest(
            f"reference must be 0..{model.predefined_images - 1}",
            code="unsupported_reference",
        )
    if req.image is not None:
        # Deliberately fail closed until arbitrary upload is verified end-to-end.
        raise InvalidRequest(
            model.capabilities()["edit_upload_reason"],
            code="capability_unsupported",
        )
    return ImageJob(
        model=model,
        prompt=prompt,
        ratio=ratio,
        steps=steps,
        reference=req.reference,
        response_format=req.response_format,
    )


def decode_artifacts(payload: dict[str, Any]) -> tuple[bytes, dict[str, Any]]:
    artifacts = payload.get("artifacts")
    if not isinstance(artifacts, list) or len(artifacts) != 1:
        raise UpstreamProtocolError("NVIDIA returned no single image artifact")
    artifact = artifacts[0]
    if not isinstance(artifact, dict) or artifact.get("finishReason") != "SUCCESS":
        reason = artifact.get("finishReason") if isinstance(artifact, dict) else None
        raise OpenAIError(
            f"NVIDIA did not produce an image: {reason or 'invalid artifact'}",
            status_code=502,
            code="image_generation_failed"
            if reason != "CONTENT_FILTERED"
            else "content_filtered",
        )
    try:
        data = base64.b64decode(str(artifact.get("base64") or ""), validate=True)
    except (ValueError, binascii.Error) as exc:
        raise UpstreamProtocolError("NVIDIA returned invalid image base64") from exc
    mime = (
        "image/jpeg"
        if data.startswith(b"\xff\xd8\xff")
        else "image/png"
        if data.startswith(b"\x89PNG\r\n\x1a\n")
        else None
    )
    if mime is None:
        raise UpstreamProtocolError("NVIDIA returned an unsupported image encoding")
    return data, {
        "finish_reason": artifact["finishReason"],
        "seed": artifact.get("seed"),
        "mime": mime,
    }


def image_dimensions(data: bytes) -> tuple[int, int]:
    """Return dimensions for JPEG/PNG and reject truncated generated output."""
    if data.startswith(b"\x89PNG\r\n\x1a\n") and len(data) >= 24:
        return struct.unpack(">II", data[16:24])
    if not data.startswith(b"\xff\xd8\xff") or not data.endswith(b"\xff\xd9"):
        raise UpstreamProtocolError("generated image is truncated or invalid")
    offset = 2
    while offset + 9 < len(data):
        if data[offset] != 0xFF:
            offset += 1
            continue
        marker = data[offset + 1]
        offset += 2
        if marker in (0xD8, 0xD9) or 0xD0 <= marker <= 0xD7:
            continue
        length = struct.unpack(">H", data[offset : offset + 2])[0]
        if length < 2 or offset + length > len(data):
            break
        if marker in (0xC0, 0xC1, 0xC2):
            height, width = struct.unpack(">HH", data[offset + 3 : offset + 7])
            return width, height
        offset += length
    raise UpstreamProtocolError("could not read generated JPEG dimensions")


class ImageStore:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.root.mkdir(parents=True, exist_ok=True)

    def save(
        self, job: ImageJob, data: bytes, metadata: dict[str, Any]
    ) -> dict[str, Any]:
        width, height = image_dimensions(data)
        extension = "png" if metadata["mime"] == "image/png" else "jpg"
        identifier = f"{time.strftime('%Y%m%d-%H%M%S')}-{uuid.uuid4().hex[:10]}"
        path = self.root / f"{identifier}.{extension}"
        temporary = path.with_suffix(f".{extension}.tmp")
        with temporary.open("xb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        try:
            os.replace(temporary, path)
        finally:
            temporary.unlink(missing_ok=True)
        return {
            "id": identifier,
            "url": f"/v1/images/files/{path.name}",
            "path": str(path),
            "bytes": len(data),
            "sha256": hashlib.sha256(data).hexdigest(),
            "width": width,
            "height": height,
            **metadata,
        }

    def resolve(self, name: str) -> Path:
        if (
            not name
            or name != Path(name).name
            or Path(name).suffix not in {".jpg", ".png"}
        ):
            raise InvalidRequest("invalid image file id", code="file_not_found")
        path = self.root / name
        if not path.is_file():
            raise InvalidRequest("image file not found", code="file_not_found")
        return path
