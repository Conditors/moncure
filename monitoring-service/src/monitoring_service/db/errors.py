from sqlalchemy.exc import DBAPIError, TimeoutError


def is_retryable_database_error(error: Exception) -> bool:
    if isinstance(error, (OSError, TimeoutError)):
        return True
    if not isinstance(error, DBAPIError):
        return False
    sqlstate = getattr(error.orig, "sqlstate", "") or ""
    return (
        error.connection_invalidated
        or sqlstate.startswith("08")
        or sqlstate in {
            "40001",  # serialization failure
            "40P01",  # deadlock
            "55P03",  # lock unavailable
            "57P01",  # administrative shutdown
            "57P02",  # crash shutdown
            "57P03",  # database cannot accept connections yet
        }
    )
