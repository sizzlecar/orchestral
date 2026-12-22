def run(intervals):
    last = None
    total = 0
    for lo, hi in sorted(intervals):
        if last is not None:
            lo = max(lo, last)
        if hi > lo:
            total += hi - lo
            last = hi
    return total
