import ast
import hashlib

import metric_process

METRIC_FILE = "metric.py"
MAX_METRIC_BYTES = 256 * 1024


class InvalidMetricScriptError(ValueError):
    pass


def file_digest(content: bytes) -> str:
    return f"sha256:{hashlib.sha256(content).hexdigest()}"


def check_metric_script(content: bytes) -> None:
    if len(content) > MAX_METRIC_BYTES:
        raise InvalidMetricScriptError(f"{METRIC_FILE} is larger than {MAX_METRIC_BYTES} bytes")
    try:
        source = content.decode()
        ast.parse(source, filename=METRIC_FILE)
    except (UnicodeDecodeError, SyntaxError, ValueError) as error:
        raise InvalidMetricScriptError(f"{METRIC_FILE} is not valid Python: {error}") from error
    try:
        metric_process.metric_input_format(source)
        metric_process.metric_output_format(source)
    except metric_process.MetricError as error:
        raise InvalidMetricScriptError(str(error)) from error
