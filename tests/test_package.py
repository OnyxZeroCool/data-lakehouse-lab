"""Run after python3 tools/package.py. No image builds required."""
import hashlib
import os
import importlib.util
from pathlib import Path
import unittest
import zipfile

ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("package", ROOT / "tools/package.py")
package = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(package)


class Distribution(unittest.TestCase):
    def test_private_or_invalid_names_rejected(self):
        for name in ("../bad", ".env", ".env.local", ".ENV", "foo/.env.example", "LOGS/recent.txt",
                     "logs/test.log", "bad:time", "CON.txt", "x/aux", "job.pyc", "ABC.JAR"):
            with self.subTest(name=name), self.assertRaises(ValueError):
                package.check_path(name)

    def test_private_content_rejected(self):
        for data in (b"/Users/guest", b"Apple Silicon", b"macOS", b"line\r\n", b"\x00"):
            with self.subTest(data=data), self.assertRaises(ValueError):
                package.check_content("example", data)

    def test_delivery(self):
        path = Path(os.environ.get("DATASTACK_TEST_ARCHIVE", ROOT / "dist/datastack.zip"))
        checksum = path.with_suffix(".zip.sha256").read_text().split()[0]
        self.assertEqual(hashlib.sha256(path.read_bytes()).hexdigest(), checksum)
        files = package.MANIFEST.read_text().splitlines()
        with zipfile.ZipFile(path) as archive:
            self.assertIsNone(archive.testzip())
            self.assertFalse(archive.comment)
            self.assertEqual(archive.namelist(), ["datastack/" + f for f in sorted(files)])
            for name in files:
                local = ROOT / package.check_path(name)
                member = archive.getinfo("datastack/" + name)
                self.assertFalse(member.extra or member.comment)
                data = archive.read(member)
                self.assertEqual(data, local.read_bytes().replace(b"\r\n", b"\n"), name)
                package.check_content(name, data)
                self.assertNotIn("minio", (name + data.decode("utf-8")).casefold(), name)


if __name__ == "__main__":
    unittest.main()
