from .run import Run


def flush(store):
    with store._maintenance, store._state:
        store._ensure_open()
        if not store._log.pending:
            return None
        run = Run.write(store._layout.runs, store._log.pending)
        runs = (*store._runs, run)
        store._catalog.publish((item.name for item in runs), store._log.sequence)
        store._runs = runs
        store._ingest.mark_flushed()
        return run.name
