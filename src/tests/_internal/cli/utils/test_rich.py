import io
import logging
from typing import Any

import pytest
from rich.console import Console

from dstack._internal.cli.utils.rich import DstackRichHandler


class TestDstackRichHandler:
    @pytest.mark.parametrize("text", ["data[key]", "[/x]"])
    def test_prints_text_in_brackets_as_it_is(self, text: str):
        assert f"Job failed: {text}" in _log("Job failed: %s", text)

    def test_renders_markup_on_request(self):
        output = _log("Applying [link=file:///a]config.yml[/link]...", extra={"markup": True})
        assert "Applying config.yml..." in output


def _log(message: str, *args: Any, **kwargs: Any) -> str:
    """Returns what the handler prints for a log call."""
    output = io.StringIO()
    handler = DstackRichHandler(console=Console(file=output, width=200))
    handler.setFormatter(logging.Formatter("%(message)s", datefmt="[%X]"))
    logger = logging.Logger("test")
    logger.addHandler(handler)
    logger.error(message, *args, **kwargs)
    return output.getvalue()
