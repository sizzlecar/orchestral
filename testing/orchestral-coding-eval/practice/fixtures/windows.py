def run(events, windows):
    return [sum(lo <= t < hi for t in events) for lo, hi in windows]
