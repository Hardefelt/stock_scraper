"""Shared error type: a store run produced no usable result (exit 1)."""


class ScrapeError(RuntimeError):
    """Raised by any store scraper when the run cannot produce a valid result."""
