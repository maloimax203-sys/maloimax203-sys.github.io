#!/usr/bin/env python3
"""Backup and self-heal for the Igroteka leaderboard in MantleDB.

Reads the public namespace, merges it with cloud/backup.json (best score wins,
accounts are never dropped), restores anything missing in MantleDB, and writes
the merged snapshot back to cloud/backup.json.

Run locally:  python .github/scripts/cloud_sync.py [--backup PATH] [--dry-run]
"""
from __future__ import annotations

import argparse
import json
import re
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

NAMESPACE = "igroteka-main-7f3c9a2e"
API_BASE = f"https://mantledb.sh/v2/{NAMESPACE}"
GAMES = ("snake", "g2048", "mem", "ttt", "flappy")
SHARDS = tuple(f"acc-{ch}" for ch in "0123456789abcdef")
PATHS = ("lb",) + SHARDS
UID_RE = re.compile(r"^[0-9a-f]{48}$")
HASH_RE = re.compile(r"^[0-9a-f]{64}$")
SALT_RE = re.compile(r"^[0-9a-f]{32}$")
USER_AGENT = "IgrotekaCloudSync/1.0 (+https://maloimax203-sys.github.io/)"


def now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def log(msg: str) -> None:
    print(msg, flush=True)


def request(method: str, url: str, payload=None):
    data = None
    headers = {"User-Agent": USER_AGENT, "Accept": "application/json"}
    if payload is not None:
        data = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        headers["Content-Type"] = "application/json; charset=utf-8"

    last_err = None
    for attempt in range(4):
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=35) as resp:
                body = resp.read().decode("utf-8", "replace")
                status = resp.status
        except urllib.error.HTTPError as e:
            status = e.code
            body = e.read().decode("utf-8", "replace")
            if status == 404:
                return 404, None
            if status == 429 or 500 <= status < 600:
                last_err = f"HTTP {status}: {body[:160]}"
                time.sleep(1.5 * (attempt + 1))
                continue
            raise RuntimeError(f"{method} {url} -> HTTP {status}: {body[:200]}") from e
        except (urllib.error.URLError, TimeoutError, OSError) as e:
            last_err = str(e)
            time.sleep(1.5 * (attempt + 1))
            continue
        if status == 404:
            return 404, None
        try:
            return status, json.loads(body)
        except ValueError as e:
            raise RuntimeError(f"{method} {url} -> invalid JSON: {body[:200]}") from e
    raise RuntimeError(f"{method} {url} failed after retries: {last_err}")


def cloud_get(path: str):
    status, data = request("GET", f"{API_BASE}/{path}?t={int(time.time() * 1000)}")
    if status == 404 or data is None:
        return None
    if not isinstance(data, dict):
        raise RuntimeError(f"Unexpected value for {path}: {type(data).__name__}")
    return data


def cloud_set(path: str, obj: dict) -> None:
    status, data = request("POST", f"{API_BASE}/{path}", obj)
    if status != 200 or not isinstance(data, dict) or data.get("success") is not True:
        raise RuntimeError(f"POST {path} failed: HTTP {status} {str(data)[:200]}")


def better(game: str, value: int, current: int) -> bool:
    if value <= 0:
        return False
    if current <= 0:
        return True
    return value < current if game == "mem" else value > current


def valid_uid(uid) -> bool:
    return isinstance(uid, str) and bool(UID_RE.match(uid))


def normalize_entry(raw):
    if not isinstance(raw, dict):
        return None
    name = raw.get("n")
    if not isinstance(name, str) or not name.strip():
        return None
    games = {}
    raw_games = raw.get("g")
    if isinstance(raw_games, dict):
        for game in GAMES:
            try:
                value = int(raw_games.get(game) or 0)
            except (TypeError, ValueError):
                value = 0
            if value > 0:
                games[game] = value
    try:
        updated = int(raw.get("u") or 0)
    except (TypeError, ValueError):
        updated = 0
    return {"n": name, "g": games, "u": updated}


def merge_entry(a, b):
    a = a or {"n": "Игрок", "g": {}, "u": 0}
    b = b or {"n": "Игрок", "g": {}, "u": 0}
    games = {}
    for game in GAMES:
        av = int((a.get("g") or {}).get(game) or 0)
        bv = int((b.get("g") or {}).get(game) or 0)
        value = av
        if better(game, bv, value):
            value = bv
        if value > 0:
            games[game] = value
    return {
        "n": b.get("n") or a.get("n") or "Игрок",
        "g": games,
        "u": max(int(a.get("u") or 0), int(b.get("u") or 0)),
    }


def parse_lb(obj) -> dict:
    out = {}
    if not isinstance(obj, dict) or not isinstance(obj.get("users"), dict):
        return out
    for uid, raw in obj["users"].items():
        if not valid_uid(uid):
            continue
        entry = normalize_entry(raw)
        if entry:
            out[uid] = entry
    return out


def normalize_account(raw):
    if not isinstance(raw, dict):
        return None
    name = raw.get("n")
    digest = raw.get("h")
    salt = raw.get("s")
    if not isinstance(name, str) or not name.strip():
        return None
    if not isinstance(digest, str) or not HASH_RE.match(digest):
        return None
    if not isinstance(salt, str) or not SALT_RE.match(salt):
        return None
    try:
        iterations = int(raw.get("it") or 120000)
    except (TypeError, ValueError):
        iterations = 120000
    try:
        created = int(raw.get("c") or 0)
    except (TypeError, ValueError):
        created = 0
    return {"v": 1, "n": name, "h": digest, "s": salt, "it": iterations, "c": created}


def parse_shard(obj) -> dict:
    out = {}
    if not isinstance(obj, dict) or not isinstance(obj.get("u"), dict):
        return out
    for uid, raw in obj["u"].items():
        if not valid_uid(uid):
            continue
        account = normalize_account(raw)
        if account:
            out[uid] = account
    return out


def load_backup(path: Path) -> dict:
    if not path.exists():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception as e:  # noqa: BLE001 - a broken backup must not stop the run
        log(f"WARNING: cannot parse {path}: {e}; ignoring old backup")
        return {}
    entries = data.get("entries") if isinstance(data, dict) else None
    return entries if isinstance(entries, dict) else {}


def dump_backup(path: Path, data: dict) -> bool:
    text = json.dumps(data, ensure_ascii=False, indent=1, sort_keys=True) + "\n"
    old = path.read_text(encoding="utf-8") if path.exists() else None
    if old == text:
        return False
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8", newline="\n")
    return True


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--backup", default=None, help="path to backup.json")
    parser.add_argument("--dry-run", action="store_true", help="do not write to MantleDB or backup file")
    args = parser.parse_args()

    default_backup = Path(__file__).resolve().parents[2] / "cloud" / "backup.json"
    backup_path = Path(args.backup).resolve() if args.backup else default_backup

    log(f"Namespace: {NAMESPACE}")
    log(f"Backup:    {backup_path}")

    cloud_raw = {}
    for path in PATHS:
        cloud_raw[path] = cloud_get(path)
    log("Cloud entries: " + ", ".join(f"{p}={'yes' if cloud_raw[p] else 'no'}" for p in PATHS))

    backup_entries = load_backup(backup_path)

    # Leaderboards: best score wins, newest name/timestamp kept.
    cloud_lb = parse_lb(cloud_raw.get("lb"))
    backup_lb = parse_lb(backup_entries.get("lb"))
    merged_lb = {}
    for uid in set(cloud_lb) | set(backup_lb):
        merged_lb[uid] = merge_entry(backup_lb.get(uid), cloud_lb.get(uid))

    # Accounts: union of all shards; valid account in cloud wins over backup.
    merged_accounts = {}
    cloud_accounts = {}
    for shard in SHARDS:
        cloud_map = parse_shard(cloud_raw.get(shard))
        backup_map = parse_shard(backup_entries.get(shard))
        merged_map = dict(backup_map)
        merged_map.update(cloud_map)
        merged_accounts[shard] = merged_map
        cloud_accounts.update(cloud_map)

    all_accounts = {}
    for shard in SHARDS:
        all_accounts.update(merged_accounts[shard])

    # Drop ghost leaderboard rows (no account exists), heal accounts missing from lb.
    dropped = sorted(set(merged_lb) - set(all_accounts))
    for uid in dropped:
        log(f"Prune ghost leaderboard entry: {uid[:12]}… ({merged_lb[uid].get('n')})")
        merged_lb.pop(uid, None)
    healed = 0
    for uid, account in sorted(all_accounts.items()):
        if uid not in merged_lb:
            merged_lb[uid] = {"n": account["n"], "g": {}, "u": account["c"]}
            healed += 1
    if healed:
        log(f"Heal leaderboard entries for {healed} account(s)")

    writes = 0
    if merged_lb:
        desired_lb = {"v": 1, "users": merged_lb}
        if parse_lb(cloud_raw.get("lb")) != merged_lb or cloud_raw.get("lb") is None:
            log(f"Restore/update lb ({len(merged_lb)} player(s))")
            if not args.dry_run:
                cloud_set("lb", desired_lb)
            writes += 1
    elif cloud_raw.get("lb") is not None:
        # MantleDB has no "delete all users" requirement; empty lb is valid and harmless.
        desired_lb = {"v": 1, "users": {}}
        if parse_lb(cloud_raw.get("lb")):
            log("Clear leaderboard (no players left)")
            if not args.dry_run:
                cloud_set("lb", desired_lb)
            writes += 1

    for shard in SHARDS:
        merged_map = merged_accounts[shard]
        if not merged_map:
            continue
        desired_shard = {"v": 1, "u": merged_map}
        if parse_shard(cloud_raw.get(shard)) != merged_map or cloud_raw.get(shard) is None:
            log(f"Restore/update {shard} ({len(merged_map)} account(s))")
            if not args.dry_run:
                cloud_set(shard, desired_shard)
            writes += 1

    entries = {}
    if merged_lb:
        entries["lb"] = {"v": 1, "users": merged_lb}
    for shard in SHARDS:
        if merged_accounts[shard]:
            entries[shard] = {"v": 1, "u": merged_accounts[shard]}
    backup_obj = {
        "version": 2,
        "service": "mantledb",
        "namespace": NAMESPACE,
        "savedAt": now_iso(),
        "entries": entries,
    }
    if args.dry_run:
        log(f"Dry run: {writes} cloud write(s) needed; {len(all_accounts)} account(s), {len(merged_lb)} leaderboard row(s)")
        return 0
    changed = dump_backup(backup_path, backup_obj)
    log(f"Done: {writes} cloud write(s), backup {'updated' if changed else 'unchanged'}, "
        f"{len(all_accounts)} account(s), {len(merged_lb)} leaderboard row(s)")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:  # noqa: BLE001
        log(f"ERROR: {exc}")
        sys.exit(1)
