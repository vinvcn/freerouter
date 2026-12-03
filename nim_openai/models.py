"""Explicit public and upstream model registry for the local router."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class PlaygroundModel:
    """One public model backed by one Playground tab per node."""

    public_id: str
    instance_slug: str
    label: str
    page_url: str
    page_url_substr: str
    buildapi_url: str
    function_id: str
    upstream_model: str
    enabled: bool = True


KIMI = PlaygroundModel(
    public_id="playground/moonshotai/kimi-k3.1-pro",
    instance_slug="kimi-k3.1-pro",
    label="Kimi K3.1 Pro",
    page_url="https://build.nvidia.com/moonshotai/kimi-k3_1-pro/playground",
    page_url_substr="build.nvidia.com/moonshotai/kimi-k3_1-pro",
    buildapi_url=(
        "https://buildapi.ngc.nvidia.com/v2/predict/models/"
        "qc69jvmznzxy/kimi-k3_1-pro"
    ),
    function_id="b79234a1-64e1-479e-87e7-1c8e3af74262",
    upstream_model="moonshotai/kimi-k3.1-pro",
)

PLAYGROUND_MODELS: tuple[PlaygroundModel, ...] = (
    KIMI,
    PlaygroundModel(
        public_id="playground/z-ai/glm-5-3-flash",
        instance_slug="glm-5-3-flash",
        label="GLM 5.3 Flash Playground",
        page_url="https://build.nvidia.com/z-ai/glm-5-3-flash/playground",
        page_url_substr="build.nvidia.com/z-ai/glm-5-3-flash",
        buildapi_url=(
            "https://buildapi.ngc.nvidia.com/v2/predict/models/"
            "qc69jvmznzxy/glm-5-3-flash"
        ),
        function_id="f7e3a881-2cde-455d-bbfd-fb8eb1bd1520",
        upstream_model="z-ai/glm-5-3-flash",
        enabled=False,
    ),
    PlaygroundModel(
        public_id="playground/stepfun-ai/step-5-preview",
        instance_slug="step-5-preview",
        label="Step 5 Preview",
        page_url="https://build.nvidia.com/stepfun-ai/step-5-preview/playground",
        page_url_substr="build.nvidia.com/stepfun-ai/step-5-preview",
        buildapi_url=(
            "https://buildapi.ngc.nvidia.com/v2/predict/models/"
            "qc69jvmznzxy/step-5-preview"
        ),
        function_id="d64c848d-0a4b-400a-b780-75d603c6bc3a",
        upstream_model="stepfun-ai/step-5-preview",
        enabled=False,
    ),
    PlaygroundModel(
        public_id="playground/thinkingmachines/inkling-2-small",
        instance_slug="inkling-2-small",
        label="Inkling 2 Small",
        page_url="https://build.nvidia.com/thinkingmachines/inkling-2-small/playground",
        page_url_substr="build.nvidia.com/thinkingmachines/inkling-2-small",
        buildapi_url=(
            "https://buildapi.ngc.nvidia.com/v2/predict/models/"
            "qc69jvmznzxy/inkling-2-small"
        ),
        function_id="97c53807-9719-4603-83df-0c02300c98c5",
        upstream_model="thinkingmachines/inkling-2-small",
        enabled=False,
    ),
)


def model_for_instance(instance: str) -> PlaygroundModel | None:
    """Map both retained Kimi and new ``node__model`` directory names."""
    for model in PLAYGROUND_MODELS:
        if (
            instance.startswith(f"{model.instance_slug}-")
            or instance.endswith(f"__{model.instance_slug}")
        ):
            return model
    return None


def node_id(instance: str, model: PlaygroundModel) -> str:
    """Return the stable egress id used by the public ``@node`` suffix."""
    if "__" in instance:
        return instance.split("__", 1)[0]
    return instance.removeprefix(f"{model.instance_slug}-")


def model_by_public_id(public_id: str) -> PlaygroundModel | None:
    for model in PLAYGROUND_MODELS:
        if model.public_id == public_id:
            return model
    return None
