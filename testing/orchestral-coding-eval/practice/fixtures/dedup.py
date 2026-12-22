def run(records):
    seen = []
    result = []
    for session, request, body in records:
        key = session, request
        if key not in seen:
            seen.append(key)
            result.append((session, request, body))
    return result
