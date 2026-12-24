"""Load forecasts for the hub: TimesFM 2.5, pretrained, nothing is trained here.

POST /forecast {"horizon": 5, "series": [[...], ...]}   arrivals per minute, oldest first, up to CONTEXT values
  -> {"p90": [[...], ...]}                              the next `horizon` minutes of each series
GET /healthz                                            200 once the model is loaded

No authentication: only for the hub next to it.
"""
import json
import os
from http.server import BaseHTTPRequestHandler, HTTPServer

import numpy as np

MODEL = os.getenv("MODEL", "google/timesfm-2.5-200m-pytorch")  # name or folder
CONTEXT, HORIZON = 1536, 128
LARGEST = 32 << 20  # bytes in one request
P90 = 9  # position in TimesFM's quantile output: 0 = point, 1..9 = 0.1..0.9


def load():
    import timesfm
    # Compiling would need a C++ compiler in the image.
    model = timesfm.TimesFM_2p5_200M_torch.from_pretrained(MODEL, torch_compile=False)
    model.compile(timesfm.ForecastConfig(max_context=CONTEXT, max_horizon=HORIZON, normalize_inputs=True,
                                         use_continuous_quantile_head=True, fix_quantile_crossing=True,
                                         per_core_batch_size=1))
    return model


def parse(body):
    request = json.loads(body)
    horizon, series = request["horizon"], [np.asarray(s, dtype=np.float64) for s in request["series"]]
    if not isinstance(horizon, int) or not 1 <= horizon <= HORIZON:
        raise ValueError(f"horizon must be 1 to {HORIZON}")
    if any(s.ndim != 1 or not len(s) or not np.isfinite(s).all() for s in series):
        raise ValueError("every series must be a list of numbers")
    return horizon, [s[-CONTEXT:] for s in series]


def forecast(model, horizon, series):
    if not series:
        return []
    _, quantiles = model.forecast(horizon=horizon, inputs=series)
    p90 = np.asarray(quantiles)[:len(series), :horizon, P90]
    if not np.isfinite(p90).all():
        raise RuntimeError("the model returned no number")
    return [[max(0.0, float(v)) for v in row] for row in p90]


class Handler(BaseHTTPRequestHandler):
    model = None

    def do_GET(self):
        self.answer(200 if self.path == "/healthz" else 404, {})

    def do_POST(self):
        size = int(self.headers.get("Content-Length") or 0)
        if self.path != "/forecast" or not 0 < size <= LARGEST:
            return self.answer(404 if self.path != "/forecast" else 413, {})
        try:
            horizon, series = parse(self.rfile.read(size))
        except (ValueError, KeyError, TypeError) as e:
            return self.answer(400, {"error": str(e)})
        try:
            self.answer(200, {"p90": forecast(self.model, horizon, series)})
        except Exception as e:
            self.log_error("forecast: %s", e)
            self.answer(500, {"error": str(e)})

    def answer(self, status, body):
        raw = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def log_request(self, code="-", size="-"):
        if code != 200:
            super().log_request(code, size)


def main():
    Handler.model = load()
    port = int(os.getenv("PORT", "8080"))
    print(f"model loaded, listening on :{port}", flush=True)
    HTTPServer(("", port), Handler).serve_forever()


if __name__ == "__main__":
    main()
