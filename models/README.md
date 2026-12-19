# Experimental chart model

The Colab export `journal_experiment.onnx` is bundled in this folder. The
combined AI score feature loads it automatically from this path. Alternatively,
set `CHART_VISION_MODEL_PATH` to an absolute path to another ONNX file.

Install the application dependencies with `pip install -r requirements.txt`.
The server runs the ONNX model on CPU, normalizes its `execution_score` output
to 0–100, converts Gemini's 1–10 score to 0–100, and displays their arithmetic
mean in the sidebar's **AI Score Blend** panel.

This is an experimental score, not a probability or validated trading signal.
The Colab model was trained from provisional journal labels; the reported
held-out comparisons do not establish live trading accuracy. Do not use this
score alone to place trades.
