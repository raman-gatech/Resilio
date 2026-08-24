import pytest

from resilio.dispatcher import OutboxDispatcher


def test_dispatcher_rejects_nonpositive_batch_size() -> None:
    with pytest.raises(ValueError, match="positive"):
        OutboxDispatcher(None, None, batch_size=0)  # type: ignore[arg-type]
