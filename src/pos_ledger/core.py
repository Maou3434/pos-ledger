"""Core domain logic for pos-ledger."""


def health_check(service_name: str) -> str:
    """Return a normalized readiness message for a non-empty service name."""
    cleaned = service_name.strip()
    if not cleaned:
        raise ValueError("service_name must not be blank")
    return f"{cleaned}: ok"
