"""CI checks: validasi YAML workflow + konstanta cache-invalidation kedua bot."""
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
failed = False

try:
    import yaml

    files = sorted((ROOT / ".github" / "workflows").glob("*.yml"))
    if not files:
        print("FAIL: tidak ada file workflow ditemukan")
        failed = True
    for p in files:
        try:
            yaml.safe_load(p.read_text())
            print(f"OK {p.name}")
        except Exception as exc:
            print(f"FAIL {p.name}: {exc}")
            failed = True
except ImportError as exc:
    print(f"FAIL: pyyaml tidak terpasang ({exc})")
    failed = True

for fname in ("bot.py", "xauusd_v7.py"):
    src = (ROOT / fname).read_text()
    checks = {
        "STRATEGY_LOGIC_VERSION": "STRATEGY_LOGIC_VERSION" in src,
        "--force-revalidate": "--force-revalidate" in src,
        "--reset-strategy-cache": "--reset-strategy-cache" in src,
        "delete_state_prefix": "def delete_state_prefix" in src,
    }
    for name, ok in checks.items():
        print(f"{'OK' if ok else 'FAIL'} {fname}:{name}")
        if not ok:
            failed = True

sys.exit(1 if failed else 0)
