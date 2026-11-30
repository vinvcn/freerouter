from __future__ import annotations

import base64
import struct

import pytest

from nim_openai.errors import InvalidRequest, OpenAIError, UpstreamProtocolError
from nim_openai.image_api import (
    ImageStore,
    decode_artifacts,
    image_data_url,
    image_dimensions,
    validate_job,
)
from nim_openai.image_models import IMAGE_MODELS

FLUX3 = IMAGE_MODELS[0].public_id
FLUX2 = IMAGE_MODELS[3].public_id


def job(**changes):
    body = {"model": FLUX3, "prompt": "A ceramic fox", "size": "1024x1024"}
    body.update(changes)
    return body


def png(width=2, height=3):
    return (
        b"\x89PNG\r\n\x1a\n"
        + b"\x00" * 8
        + struct.pack(">II", width, height)
        + b"payload"
    )


def jpeg(width=2, height=3):
    return (
        b"\xff\xd8\xff\xc0"
        + struct.pack(">HBHHBB", 17, 8, height, width, 3, 0)
        + b"\x00" * 9
        + b"\xff\xd9"
    )


def test_flux3_payload_and_ratio_mapping():
    req = validate_job(job(size="1344x768", steps=16), editing=False)
    assert req.upstream_payload() == {
        "prompt": "A ceramic fox",
        "width": 1344,
        "height": 768,
        "steps": 16,
    }
    assert req.model.function_id == "c157541a-5779-400c-a785-6638465d8ebc"


def test_flux2_ratio_mapping_is_not_shared_with_flux3():
    req = validate_job(job(model=FLUX2, size="768x1344"), editing=False)
    assert (req.width, req.height, req.steps) == (768, 1344, 4)


def test_predefined_edit_payload():
    req = validate_job(job(reference=3), editing=True)
    assert req.upstream_payload()["image"] == ["data:image/png;example_id,3"]
    with pytest.raises(InvalidRequest, match="0..2"):
        validate_job(job(model=FLUX2, reference=3), editing=True)


def test_upload_fails_closed_until_hosted_capability_is_verified():
    with pytest.raises(InvalidRequest) as caught:
        validate_job(job(image="data:image/png;base64,AA=="), editing=True)
    assert caught.value.code == "capability_unsupported"


def test_qwen_does_not_fall_back_to_mismatched_flux_schema():
    with pytest.raises(OpenAIError) as caught:
        validate_job(job(model=IMAGE_MODELS[1].public_id), editing=False)
    assert caught.value.code == "model_unavailable"
    assert "only its Model Card" in str(caught.value)


@pytest.mark.parametrize(
    "body,code",
    [
        (job(prompt=" "), "invalid_prompt"),
        (job(n=2), "unsupported_n"),
        (job(size="1x1"), "unsupported_size"),
        (job(steps=51), "unsupported_steps"),
        (job(reference=0), "unexpected_image"),
        (job(model="playground-image/nope"), "model_not_found"),
    ],
)
def test_validation_errors(body, code):
    with pytest.raises(InvalidRequest) as caught:
        validate_job(body, editing=False)
    assert caught.value.code == code


def test_edit_requires_exactly_one_reference_source():
    with pytest.raises(InvalidRequest, match="requires"):
        validate_job(job(), editing=True)
    with pytest.raises(InvalidRequest, match="not both"):
        validate_job(job(reference=0, image="data:image/png;base64,AA=="), editing=True)


def test_input_format_validation():
    assert image_data_url(png()).startswith("data:image/png;base64,")
    assert image_data_url(jpeg()).startswith("data:image/jpeg;base64,")
    with pytest.raises(InvalidRequest, match="expected"):
        image_data_url(b"not an image")
    with pytest.raises(InvalidRequest, match="10 MiB"):
        image_data_url(b"x" * (10 * 1024 * 1024 + 1))


def test_decode_artifact_success_and_content_filter():
    data = png()
    decoded, metadata = decode_artifacts(
        {
            "artifacts": [
                {
                    "base64": base64.b64encode(data).decode(),
                    "finishReason": "SUCCESS",
                    "seed": 9,
                }
            ]
        }
    )
    assert decoded == data and metadata == {
        "finish_reason": "SUCCESS",
        "seed": 9,
        "mime": "image/png",
    }
    with pytest.raises(OpenAIError) as caught:
        decode_artifacts(
            {"artifacts": [{"base64": "", "finishReason": "CONTENT_FILTERED"}]}
        )
    assert caught.value.code == "content_filtered"
    with pytest.raises(UpstreamProtocolError):
        decode_artifacts({"artifacts": []})


def test_store_writes_atomically_and_serves_only_owned_files(tmp_path):
    store = ImageStore(tmp_path)
    job_req = validate_job(job(), editing=False)
    result = store.save(
        job_req,
        jpeg(),
        {"mime": "image/jpeg", "finish_reason": "SUCCESS", "seed": None},
    )
    assert (result["width"], result["height"], result["bytes"]) == (2, 3, len(jpeg()))
    assert store.resolve(result["url"].rsplit("/", 1)[1]).is_file()
    assert not list(tmp_path.glob("*.tmp"))
    with pytest.raises(InvalidRequest):
        store.resolve("../secret")
    with pytest.raises(InvalidRequest):
        store.resolve("other.jpg")


def test_image_dimensions_reject_invalid():
    assert image_dimensions(jpeg(10, 20)) == (10, 20)
    assert image_dimensions(png(10, 20)) == (10, 20)
    with pytest.raises(UpstreamProtocolError):
        image_dimensions(b"invalid")
