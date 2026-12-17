"""Install Codex Weekly Coordinator for the current Windows user."""
import argparse
from datetime import datetime
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile


SOURCE = Path(__file__).resolve().parent
FILES = ("usage_server.py", "supervisor.py", "reset_monitor.py", "reset_delivery.py", "codex_notify.py",
         "start-coordinator.ps1", "session_runtime.py", "attribution.py", "live.html")
START = "<!-- codex-weekly-coordinator:start -->"
END = "<!-- codex-weekly-coordinator:end -->"


def edit_rules(home, remove=False):
    path = home / "AGENTS.md"
    if path.is_symlink():
        raise ValueError("AGENTS.md is a symbolic link. Merge codex-rules.md manually.")
    original = path.read_bytes() if path.exists() else b""
    text = original.decode("utf-8")
    newline = "\r\n" if "\r\n" in text else "\n"
    content = (SOURCE / "codex-rules.md").read_text(encoding="utf-8").strip()
    block = (START + "\n" + content + "\n" + END).replace("\n", newline)
    if START in text or END in text:
        if text.count(START) != 1 or text.count(END) != 1 or block not in text:
            raise ValueError("Existing coordinator rules differ. Review AGENTS.md before changing them.")
        if not remove:
            return "Existing rules are up to date."
        before, after = text.split(block)
        if before.endswith(newline * 2):
            before = before[:-2 * len(newline)]
        text = before + after.removeprefix(newline)
    elif remove:
        return "No installer-managed rules found."
    elif "127.0.0.1:48761" in text:
        return "Existing manual coordinator instructions found. Left AGENTS.md unchanged."
    else:
        text += (newline * 2 if text else "") + block + newline
    home.mkdir(parents=True, exist_ok=True)
    if original:
        backup = home / ("AGENTS.md.before-weekly-" + datetime.now().strftime("%Y%m%d-%H%M%S-%f"))
        with backup.open("xb") as f:
            f.write(original)
        print("Backup:", backup)
    with tempfile.NamedTemporaryFile(dir=home, delete=False) as f:
        temp = Path(f.name)
        f.write(text.encode("utf-8"))
    try:
        if (path.read_bytes() if path.exists() else b"") != original:
            raise ValueError("AGENTS.md changed during setup. Retry after reviewing it.")
        temp.replace(path)
    finally:
        temp.unlink(missing_ok=True)
    return "Removed the managed block." if remove else "Added weekly quota instructions."


def install(folder, home, rules=True):
    # Never mix a running installation with a different version on disk.
    for name in FILES:
        src, dst = SOURCE / name, folder / name
        if not src.is_file():
            raise ValueError("Missing distribution file: " + name)
        if dst.is_symlink() or (dst.exists() and
                dst.read_bytes().replace(b"\r\n", b"\n") != src.read_bytes().replace(b"\r\n", b"\n")):
            raise ValueError(f"Existing {dst} differs. Review the installation before upgrading.")
    folder.mkdir(parents=True, exist_ok=True)
    for name in FILES:
        dst = folder / name
        if not dst.exists():
            with dst.open("xb") as f:
                f.write((SOURCE / name).read_bytes())
    if rules:
        print(edit_rules(home))
    print("Files installed in", folder)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--no-start", action="store_true", help="install without starting the service")
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--skip-rules", action="store_true", help="leave global Codex instructions alone")
    group.add_argument("--remove-rules", action="store_true", help="only remove this installer's instruction block")
    args = parser.parse_args()
    if os.name != "nt" or sys.version_info < (3, 11):
        raise SystemExit("Use Windows with Python 3.11 or later.")
    home = Path(os.environ.get("CODEX_HOME") or Path.home() / ".codex")
    if args.remove_rules:
        print(edit_rules(home, remove=True))
        return
    if not args.no_start:
        if not shutil.which("codex.exe") or not shutil.which("python.exe"):
            raise SystemExit("Put codex.exe and python.exe on PATH, then sign in to Codex and retry.")
    folder = Path(os.environ["LOCALAPPDATA"]) / "CodexWeeklyCoordinator"
    install(folder, home, rules=not args.skip_rules)
    if not args.no_start:
        shell = shutil.which("pwsh.exe") or "powershell.exe"
        subprocess.run([shell, "-NoProfile", "-NonInteractive", "-Command",
                        "$ErrorActionPreference='Stop'\n"
                        "$status = & (Join-Path $env:LOCALAPPDATA 'CodexWeeklyCoordinator/start-coordinator.ps1')\n"
                        "if ($null -eq $status.reset_cursor) {throw 'Coordinator status unavailable'}"],
                       check=True)
        print("Coordinator ready. Open http://127.0.0.1:48761/live")
    if not args.skip_rules:
        print("Start a new Codex chat to load your global instructions.")


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, subprocess.CalledProcessError) as error:
        sys.exit(f"Setup incomplete: {error}")
