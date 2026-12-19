"""Inference wrapper for the experimental Colab MobileNetV3 chart model.

Place ``journal_experiment.onnx`` in ``models/`` or set
``CHART_VISION_MODEL_PATH`` to the model file. The model emits a provisional
execution-like score, not a calibrated probability of winning a trade.
"""

from __future__ import annotations

import base64
import io
import os
from pathlib import Path

MODEL_PATH = Path(os.environ.get(
    "CHART_VISION_MODEL_PATH",
    Path(__file__).resolve().parent / "models" / "journal_experiment.onnx",
))

_SESSION = None


def _get_session():
    global _SESSION
    if _SESSION is not None:
        return _SESSION
    if not MODEL_PATH.is_file():
        raise FileNotFoundError(
            f"Pretrained chart model not found at {MODEL_PATH}. "
            "Copy journal_experiment.onnx into models/ or set CHART_VISION_MODEL_PATH."
        )
    try:
        import onnxruntime as ort
    except ImportError as exc:
        raise RuntimeError("Install onnxruntime to use the pretrained chart model.") from exc
    _SESSION = ort.InferenceSession(str(MODEL_PATH), providers=["CPUExecutionProvider"])
    return _SESSION


def score_chart(image_b64: str) -> float:
    """Return the experimental model score on a 0–100 scale."""
    try:
        import numpy as np
        from PIL import Image
    except ImportError as exc:
        raise RuntimeError("Install numpy and Pillow to use the pretrained chart model.") from exc

    encoded = image_b64.split(",", 1)[-1]
    raw = base64.b64decode(encoded, validate=True)
    with Image.open(io.BytesIO(raw)) as source:
        image = source.convert("RGB").resize((224, 224), Image.Resampling.BILINEAR)
        pixels = np.asarray(image, dtype=np.float32) / 255.0
    mean = np.asarray([0.485, 0.456, 0.406], dtype=np.float32)
    std = np.asarray([0.229, 0.224, 0.225], dtype=np.float32)
    tensor = ((pixels - mean) / std).transpose(2, 0, 1)[None, ...].astype(np.float32)
    session = _get_session()
    result = session.run(["execution_score"], {"image": tensor})[0]
    value = float(np.asarray(result).reshape(-1)[0])
    if not 0.0 <= value <= 1.0:
        raise ValueError(f"Model output was outside 0–1: {value}")
    return value * 100.0
