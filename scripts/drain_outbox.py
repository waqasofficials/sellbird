"""No-AI Sellbird outbox drainer for Antigravity-only mode.

Runs Sellbird's native Sender.run() without invoking Claude or Codex CLI.
Enforces every Sellbird guardrail: kill switch, warmup ramp, office hours,
send_to_risky, pre-send gate, compliance footer, and bounce cap.
"""

import asyncio
import logging
import sys
from datetime import datetime, timezone

from sellbird.agents.sender import Sender
from sellbird.config import load_config, load_env
from sellbird.state import StateManager

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("sellbird.drain_no_ai")


async def main() -> None:
    cfg = load_config()
    env = load_env()
    state = StateManager()
    sender = Sender(brain=None, state=state, config=cfg, env=env)
    if not sender.is_native:
        logger.error("Mail provider is not configured as a native provider (smtp/gmail/microsoft).")
        sys.exit(1)
    result = await sender.run()
    logger.info("Drain finished at %s -> %s", datetime.now(timezone.utc).isoformat(), result)


if __name__ == "__main__":
    asyncio.run(main())
