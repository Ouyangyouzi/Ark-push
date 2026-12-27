import sys, json
try:
    o = json.load(sys.stdin)
except Exception:
    print("<parse-error>"); sys.exit()
cur = o
for part in [x for x in sys.argv[1].split(".") if x]:
    if isinstance(cur, list):
        try: cur = cur[int(part)]
        except Exception: cur = None
    elif isinstance(cur, dict):
        cur = cur.get(part)
    else:
        cur = None
    if cur is None: break
if cur is None:
    print("<undefined>")
elif isinstance(cur, bool):
    print(str(cur).lower())
elif isinstance(cur, (dict, list)):
    print(json.dumps(cur, ensure_ascii=False, separators=(",", ":")))
else:
    print(cur)
