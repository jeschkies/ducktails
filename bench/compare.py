"""Compare one query's answer from both read paths, ignoring what cannot match.

What querytee does, for a machine that cannot run it — it is published for amd64
only. Less thorough and more legible: `stats` is dropped (ducktails reports
zeros), label order is normalised, and entries are compared as sets, since
nothing defines the order of streams or of lines sharing a timestamp.

It reports the two questions separately, because they have different answers:
whether the *lines* agree, and whether the two sides grouped them the same way.
Loki's stream labels include structured metadata and, for a log query, the
labels a parser stage extracted; ducktails' include neither, so the same lines
arrive in far fewer streams.

    python3 compare.py '{env="prod"} |= "error"' 1704103200 1704103800 5000 60
"""
import json, subprocess, sys, urllib.parse

QUERY, START, END, LIMIT, STEP = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4], sys.argv[5]

def ask(port):
    url = (
        f"http://localhost:{port}/loki/api/v1/query_range?"
        + urllib.parse.urlencode(
            {"query": QUERY, "start": START + "000000000", "end": END + "000000000",
             "limit": LIMIT, "step": STEP}
        )
    )
    out = subprocess.run(["curl", "-s", "-m", "300", url], capture_output=True, text=True).stdout
    try:
        return json.loads(out)
    except json.JSONDecodeError:
        return {"error": out.strip()[:120]}

def normalise(answer):
    data = answer.get("data", {})
    kind = data.get("resultType")
    series = {}
    for item in data.get("result", []):
        labels = item.get("stream") or item.get("metric") or {}
        key = tuple(sorted(labels.items()))
        values = item.get("values") or ([item["value"]] if "value" in item else [])
        series[key] = frozenset(tuple(v) for v in values)
    return kind, series

import os
a, b = ask(3101), ask(int(os.environ.get("B_PORT", "3102")))
for name, answer in (("loki", a), ("ducktails", b)):
    if "error" in answer or answer.get("status") != "success":
        print(f"  {name} failed: {answer.get('error', answer)}"[:140])
        sys.exit(0)

kind_a, series_a = normalise(a)
kind_b, series_b = normalise(b)
entries_a = sum(len(v) for v in series_a.values())
entries_b = sum(len(v) for v in series_b.values())

verdict = "IDENTICAL" if series_a == series_b else "DIFFERS"
print(f"  {verdict:<10} loki {len(series_a):>5} series / {entries_a:>6} entries"
      f"   ducktails {len(series_b):>5} / {entries_b:>6}")

# The lines themselves, ignoring how either side grouped them: that is the data
# question, where the series split is a presentation one.
flat_a = {entry for values in series_a.values() for entry in values}
flat_b = {entry for values in series_b.values() for entry in values}
if flat_a == flat_b:
    print(f"    entries: IDENTICAL ({len(flat_a)} of them), only the grouping differs")
else:
    print(f"    entries: loki {len(flat_a)}, ducktails {len(flat_b)},"
          f" shared {len(flat_a & flat_b)}")
    for name, extra in (("loki", flat_a - flat_b), ("ducktails", flat_b - flat_a)):
        if extra:
            print(f"      only {name}: {len(extra)}  e.g. {str(sorted(extra)[0])[:90]}")

if series_a != series_b:
    only_a = set(series_a) - set(series_b)
    only_b = set(series_b) - set(series_a)
    if only_a:
        print(f"    series only loki     : {len(only_a)}  e.g. {dict(list(only_a)[0])}")
    if only_b:
        print(f"    series only ducktails: {len(only_b)}  e.g. {dict(list(only_b)[0])}")
    shared = set(series_a) & set(series_b)
    mismatched = [k for k in shared if series_a[k] != series_b[k]]
    if mismatched:
        k = mismatched[0]
        print(f"    shared series disagreeing: {len(mismatched)} of {len(shared)}")
        extra_a = series_a[k] - series_b[k]
        extra_b = series_b[k] - series_a[k]
        print(f"      e.g. {dict(k)}: only loki {len(extra_a)}, only ducktails {len(extra_b)}")
        if extra_a:
            print(f"        loki     : {str(sorted(extra_a)[0])[:100]}")
        if extra_b:
            print(f"        ducktails: {str(sorted(extra_b)[0])[:100]}")
