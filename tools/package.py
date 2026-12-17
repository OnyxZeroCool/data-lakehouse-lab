"""Build a deterministic, source-only distribution from a reviewed manifest."""
import getpass
import hashlib
import os
from pathlib import Path, PurePosixPath
import re
import socket
import tempfile
import zipfile

ROOT = Path(__file__).resolve().parents[1]
MANIFEST = ROOT / "tools/package-files.txt"
FORBIDDEN = re.compile(
    r"/Users/|/private/(?:tmp|var)/|/Volumes/|/opt/homebrew/|\b(?:Mac|MacOS|Darwin|Rosetta)\b"
    r"|MacBook|Apple Silicon|на этой машине|__MACOSX|\.DS_Store|/home/[^/\s]+/\.ssh/|[a-z]:\\Users\\",
    re.I,
)
RESERVED = re.compile(r"^(?:con|prn|aux|nul|com[1-9]|lpt[1-9])(?:\.|$)", re.I)


def check_path(name):
    path = PurePosixPath(name)
    if (not path.parts or path.is_absolute() or str(path) != name
            or re.search(r'[<>:"\\|?*\x00-\x1f]', name)
            or any(p.casefold() in {"..", ".git", ".env", "logs", "__pycache__", ".ipynb_checkpoints"}
                   or (p.casefold().startswith(".env.") and name != ".env.example")
                   or p.endswith((" ", ".")) or RESERVED.match(p) for p in path.parts)
            or path.suffix.casefold() in {".pyc", ".jar", ".log", ".zip"}):
        raise ValueError(f"Invalid distribution path: {name}")
    return path


def check_content(name, data):
    text = name + "\n" + data.decode("utf-8")
    if "\r" in text or "\0" in text or FORBIDDEN.search(text):
        raise ValueError(f"Nonportable content: {name}")
    for marker in (str(Path.home()), socket.gethostname(), socket.gethostname().split(".")[0],
                   getpass.getuser()):
        if len(marker) >= 3 and re.search(r"(?<!\w)" + re.escape(marker) + r"(?!\w)", text, re.I):
            raise ValueError(f"Local identifier in {name}")


def build(output_dir=None):
    names = MANIFEST.read_text(encoding="utf-8").splitlines()
    if len(names) != len(set(n.casefold() for n in names)) or not {
            "README.md", ".env.example", "docker-compose.yml"}.issubset(names):
        raise ValueError("Manifest has duplicates or lacks required files")
    dest = (output_dir or ROOT / "dist") / "datastack.zip"
    dest.parent.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir=dest.parent) as tmp:
        draft = Path(tmp) / dest.name
        with zipfile.ZipFile(draft, "w") as archive:
            for name in sorted(names):
                path = ROOT / check_path(name)
                if path.resolve() != path or not path.is_file():
                    raise ValueError(f"Expected regular file: {name}")
                data = path.read_bytes().replace(b"\r\n", b"\n")
                check_content(name, data)
                info = zipfile.ZipInfo("datastack/" + name, date_time=(2026, 1, 1, 0, 0, 0))
                info.create_system = 3
                info.external_attr = (0o100755 if name.endswith(".sh") else 0o100644) << 16
                archive.writestr(info, data, compress_type=zipfile.ZIP_DEFLATED)
        with zipfile.ZipFile(draft) as archive:
            if archive.testzip() or len(archive.infolist()) != len(names):
                raise ValueError("Archive verification failed")
        digest = hashlib.sha256(draft.read_bytes()).hexdigest()
        os.replace(draft, dest)
    dest.with_suffix(".zip.sha256").write_text(f"{digest}  {dest.name}\n", encoding="ascii")
    print(f"{dest.name}: {len(names)} files, SHA-256 {digest}")


if __name__ == "__main__":
    build()
