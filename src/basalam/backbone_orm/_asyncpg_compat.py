import asyncpg.pool

_PATCHED_ASYNCPG_GUARD = False


def patch_asyncpg_pool_idle_trim_guard() -> None:
    global _PATCHED_ASYNCPG_GUARD

    if _PATCHED_ASYNCPG_GUARD:
        return

    original_deactivate = asyncpg.pool.PoolConnectionHolder._deactivate_inactive_connection

    def can_trim(holder) -> bool:
        pool = getattr(holder, "_pool", None)
        if pool is None:
            return True

        if getattr(pool, "_closing", False):
            return True

        min_size = int(getattr(pool, "_minsize", 0) or 0)
        queue = getattr(pool, "_queue", None)
        getters = getattr(queue, "_getters", None) if queue is not None else None
        waiters = len(getters) if getters is not None else 0
        waiters += int(getattr(pool, "_acquiring", 0) or 0)

        idle_connections = 0
        open_connections = 0
        holders = list(getattr(pool, "_holders", []) or [])

        for pool_holder in holders:
            if getattr(pool_holder, "_con", None) is None:
                continue

            open_connections += 1
            if not getattr(pool_holder, "_in_use", None):
                idle_connections += 1

        return (
            waiters == 0
            and open_connections - 1 >= min_size
            and idle_connections >= 2
        )

    def guarded_deactivate(holder) -> None:
        if not can_trim(holder):
            return

        return original_deactivate(holder)

    asyncpg.pool.PoolConnectionHolder._deactivate_inactive_connection = guarded_deactivate
    _PATCHED_ASYNCPG_GUARD = True