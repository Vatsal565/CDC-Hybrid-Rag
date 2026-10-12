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


class DeliveryFailed(RuntimeError):
    """A DLT write wasn't acknowledged. Retriable errors are systemic (retry the batch, commit
    nothing); a permanent one, e.g. a record over the size limit, is fatal: retrying can't help."""

    def __init__(self, message: str, permanent: bool = False):
        super().__init__(message)
        self.permanent = permanent


class UnexplainedFailure(RuntimeError):
    """An error the classifier doesn't recognise, while its retry budget lasts. Systemic: it may
    be the indexer (a model or code fault), not the event, so retry before parking anything.
    The message names only the original exception type."""
