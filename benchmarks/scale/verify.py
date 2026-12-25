"""Offline verifier for scale benchmark records (Python 3.10+, stdlib only)."""
import hashlib, json, math, re, statistics, subprocess, sys
from pathlib import Path

BASE = Path(__file__).resolve().parent
ROOT = BASE.parents[1]
HEX64 = re.compile(r"^[0-9a-f]{64}$")
DIGESTS = {
    "writes.json": ("writes record", "ae43a52250f1da59fdd3b0e00f4b288f1fc788865ae1f06c3698b5afa42b0631"),
    "writes-version.json": ("writes version", "ef0d5c5a5f75611e5dbfc77cbfcd42d58047acc774b3abf7256e8c7e43fb6c21"),
    "placement.json": ("placement record", "341c48c8db74afe6a68585fcf6f2b62795c78d933301a918848f43e6cadd287b"),
    "placement-version.json": ("placement version", "25f4c334608c8d437a98da972a2207a791fa3ad0b7e1f184c6a39c1e20b18592"),
}

class VerifyError(Exception): pass
def require(ok: bool, msg: str) -> None:
    if not ok: raise VerifyError(msg)
def is_nonneg(val: object) -> bool: return type(val) in (int, float) and math.isfinite(val) and val >= 0
def bad_const(_tok: str) -> None: raise ValueError

def read_sha256(path: Path, expected: str, label: str) -> bytes:
    try:
        raw = path.read_bytes()
    except OSError:
        raise VerifyError(f"cannot read {label}") from None
    require(hashlib.sha256(raw).hexdigest() == expected, f"digest mismatch for {label}")
    return raw

def load_json(raw: bytes, label: str) -> dict:
    try:
        obj = json.loads(raw.decode("utf-8"), parse_constant=bad_const)
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError):
        raise VerifyError(f"invalid JSON in {label}") from None
    require(isinstance(obj, dict), f"unexpected JSON root in {label}")
    return obj

def verify_all() -> None:
    require(sys.version_info >= (3, 10), "Python 3.10 or newer required")
    require(sys.flags.optimize == 0 and __debug__, "optimized Python mode rejected")
    require(len(sys.argv) == 1, "unexpected command-line arguments")
    docs = {k: load_json(read_sha256(BASE / k, d, lbl), lbl) for k, (lbl, d) in DIGESTS.items()}
    for vkey, sname, dkey, lbl in (("writes-version.json", "write_pressure.py", "writes.json", "writes"),
                                   ("placement-version.json", "cross_perf.py", "placement.json", "placement")):
        s_sha, c_sha = docs[vkey].get("script_sha256"), docs[vkey].get("cli_sha256")
        require(all(isinstance(h, str) and HEX64.match(h) for h in (s_sha, c_sha)), f"invalid digests for {lbl}")
        script = ROOT / "tests" / sname
        read_sha256(script, s_sha, f"{lbl} collector")
        try:
            proc = subprocess.run([sys.executable, str(script), "--verify", str(BASE / dkey)],
                                  stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=60, check=False)
        except (OSError, subprocess.SubprocessError):
            raise VerifyError(f"{lbl} collector execution failed") from None
        require(proc.returncode == 0, f"{lbl} collector verification failed")
    writes, waves = docs["writes.json"], docs["writes.json"].get("waves")
    require(type(writes.get("writers")) is int and writes["writers"] == 32, "expected 32 writers")
    require(isinstance(waves, list) and len(waves) == 5, "expected 5 waves")
    traces = rows = 0
    for wave in waves:
        txs = wave.get("transactions") if isinstance(wave, dict) else None
        require(isinstance(txs, list), "invalid wave transactions")
        traces += len(txs)
        for tx in txs:
            require(isinstance(tx, list) and len(tx) >= 3 and type(tx[2]) is int and tx[2] >= 0, "invalid trace")
            rows += tx[2]
    require(traces == 160 and rows == 12_800_000, "write totals mismatch")
    pairs = docs["placement.json"].get("pairs")
    require(isinstance(pairs, list) and len(pairs) == 6, "expected 6 placement pairs")
    rep_waits, grouped = [], {"same": ([], []), "opposite": ([], [])}
    for pair in pairs:
        require(isinstance(pair, dict) and isinstance(pair.get("snapshot"), dict), "invalid placement pair")
        wait, arms = pair["snapshot"].get("replication_wait_ms"), pair.get("arms")
        require(is_nonneg(wait) and isinstance(arms, list) and len(arms) == 2, "invalid placement pair")
        rep_waits.append(float(wait))
        seen: set[str] = set()
        for arm in arms:
            require(isinstance(arm, dict) and isinstance(arm.get("first_sql"), dict), "invalid placement arm")
            pl, bw, pg = arm.get("placement"), arm.get("branch_wall_ms"), arm["first_sql"].get("pg_execution_ms")
            require(pl in grouped and pl not in seen and is_nonneg(bw) and is_nonneg(pg), "invalid placement arm")
            seen.add(pl); grouped[pl][0].append(float(bw)); grouped[pl][1].append(float(pg))
    print("PASS: artifacts and collectors verified (CLI hashes are provenance only)")
    print(f"writes: writers={writes['writers']} waves={len(waves)} traces={traces} rows={rows}")
    print(f"placement: pairs={len(pairs)}")
    print(f"snapshot_replication_wait_ms_median={statistics.median(rep_waits):.2f}")
    for pl in ("same", "opposite"):
        b_med, p_med = statistics.median(grouped[pl][0]), statistics.median(grouped[pl][1])
        print(f"placement_{pl}: branch_wall_ms_median={b_med:.2f} first_sql_pg_execution_ms_median={p_med:.2f}")

def main() -> int:
    try:
        verify_all()
        return 0
    except VerifyError as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
    except Exception:
        print("FAIL: unexpected verification error", file=sys.stderr)
    return 1

if __name__ == "__main__": raise SystemExit(main())
