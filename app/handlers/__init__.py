from app.handlers import charge_card, crashy, send_email, slow  # noqa: F401 — side-effect registers

__all__ = ["send_email", "charge_card", "crashy", "slow"]
