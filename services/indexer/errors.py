"""Indexer exception types, kept free of client-library imports so failures.py and the unit
tests run without them. stores.py and indexes.py re-export these under their old names."""


class StoreError(RuntimeError):
    """A store write failed. Messages carry ids and error types, never document content.
    `statuses` holds the HTTP status of each failed item; empty means no item-level answer
    (e.g. an incomplete delete_by_query), which failures.classify treats as systemic."""

    def __init__(self, message: str, statuses: tuple = ()):
        super().__init__(message)
        self.statuses = tuple(statuses)


class IndexStateError(RuntimeError):
    """The indexes can't be trusted as they are."""
