#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
(cd go && CGO_ENABLED=0 go build -o "$work/tff" ./cmd/tff)
python3 - "$work" <<'PY'
import json
import os
import pathlib
import shlex
import sqlite3
import subprocess
import sys
import time

root = pathlib.Path(sys.argv[1]).resolve()
env = dict(os.environ, TFF_DATA_DIR=str(root / ".tff"), TFF_YAHOO_CHART_BASE_URL="http://127.0.0.1:1")
env["NO_PROXY"] = "127.0.0.1"

def invoke(args):
    output = subprocess.check_output([str(root / "tff"), *args], cwd=root, env=env, timeout=15)
    return [json.loads(line) for line in output.splitlines()]

invoke(["daemon", "--init-only"])
with sqlite3.connect(root / ".tff" / "market.db") as db:
    now = time.time_ns() // 1000000
    symbol = "AAPL-USDT-SWAP"
    db.execute("INSERT INTO active VALUES (?)", (symbol,))
    db.execute("INSERT INTO feed VALUES ('depth','ready',?)", (now,))
    levels = lambda start, step: json.dumps([[str(start + step * index), "1", "0", "1"] for index in range(20)])
    db.execute("INSERT INTO depth VALUES (?,?,?,1,?,?)", (symbol, now, now, levels(100,-1), levels(101,1)))
    stamp = now // 900000 * 900000
    for offset in range(25):
        ts = stamp - offset * 900000
        candle = dict(TS=ts, Open=100, High=101, Low=99, Close=100, Volume=5, Closed=offset > 0)
        db.execute("INSERT INTO candles VALUES (?,'15m',?,?,?)", (symbol, ts, now, json.dumps(candle)))
    db.execute("INSERT INTO live VALUES ('tickers',?,?,?,?)", (symbol, symbol, now, '{"Last":"101"}'))

commands = []
for line in pathlib.Path("README.md").read_text().replace("\\\n", " ").splitlines():
    if not line.startswith("TFF_DATA_DIR=.tff ./tff "):
        continue
    args = shlex.split(line)[2:]
    if args == ["daemon"]:
        continue
    commands.append(args)
    result = invoke(args)
    if args[:2] == ["rule", "test"]:
        assert result[0]["symbol"] == symbol and "candles" in result[0]
        assert not (root / ".tff" / "rules.json").exists()
    if args[0] == "webhook":
        assert "change-me-locally" not in str(result)
    if args[0] != "events":
        assert result and (not isinstance(result[0], dict) or result[0].get("ok", True)), args
assert {args[0] for args in commands} >= {"patrol","market","depth","intel","macro","webhook","schema","events"}
assert {args[1] for args in commands if args[0]=="rule"} >= {"test","add","list","disable","enable","del"}
schema = invoke(["rule", "--help"])[0]["commands"][0]
assert any(item["name"] == "symbol" and item.get("alias") == "s" for item in schema["flags"])
assert invoke(["rule","test","--symbol","AAPL","--expr","last > 0"])[0]["symbol"] == symbol
print(f"{len(commands)} README commands and long-form aliases passed")
PY
