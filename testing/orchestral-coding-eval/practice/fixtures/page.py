def run(rows, after, limit):
    start = after + 1
    end = start + limit
    return rows[start:end], end - 1 if end < len(rows) else None
