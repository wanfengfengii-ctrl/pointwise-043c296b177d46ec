from itertools import chain


def sealed_entries(runs):
    return chain.from_iterable(run.entries for run in runs)


def latest(runs, pending):
    result = {}
    for item in chain(sealed_entries(runs), pending):
        previous = result.get(item.key)
        if previous is None or previous.sequence < item.sequence:
            result[item.key] = item
    return result


def range_at_head(runs, pending, lower, upper):
    head = latest(runs, pending)
    return tuple(head[key] for key in sorted(head)
                 if (lower is None or lower <= key) and (upper is None or key < upper))
