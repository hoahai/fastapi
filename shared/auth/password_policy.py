from __future__ import annotations

import re


MIN_PASSWORD_LENGTH = 8
PASSWORD_RULE_MESSAGE = "Password must be at least 8 characters and include at least one letter and one number."


def validate_password_policy(password: object) -> str | None:
    """Return a user-safe validation message when a password violates policy."""
    if not isinstance(password, str) or not password:
        return "New password is required."
    if (
        len(password) < MIN_PASSWORD_LENGTH
        or not re.search(r"[A-Za-z]", password)
        or not re.search(r"\d", password)
    ):
        return PASSWORD_RULE_MESSAGE
    return None
