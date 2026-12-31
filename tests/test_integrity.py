"""Black-box publication contracts. Only change files inside a fresh fixture."""
import os
from pathlib import Path
import re
import select
import subprocess
import tempfile
import time
import unittest

COPY = os.environ.get("COPY_BIN", str(Path(__file__).resolve().parents[1] / "target/release/copy-rs"))


class Integrity(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.top = Path(temp.name)
        self.src, self.dst = self.top / "src", self.top / "dst"
        self.src.mkdir()
        self.dst.mkdir()

    def transfer(self, *opts, change=None, target=None):
        env = dict(os.environ, XDG_STATE_HOME=str(self.top / "state"), NO_COLOR="1")
        with subprocess.Popen([COPY, *opts, self.src, target or self.dst],
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                              stderr=subprocess.STDOUT, env=env, cwd=self.top) as proc:
            try:
                data = b""
                until = time.monotonic() + 10
                while b"[Y/n]" not in data:
                    self.assertTrue(select.select([proc.stdout], [], [], max(0, until-time.monotonic()))[0])
                    chunk = os.read(proc.stdout.fileno(), 4096)
                    if not chunk:
                        self.assertIsNone(change, data)
                        break
                    data += chunk
                if change:
                    change()
                output = data + proc.communicate(b"y\n", timeout=10)[0]
                return proc.returncode, re.sub(rb"\x1b\[[\d;]*m", b"", output)
            finally:
                if proc.poll() is None:
                    proc.kill()

    def test_destination_wins_only_when_it_satisfies_predicates(self):
        for rule in ("dest:newer", "dest:newer+larger"):
            with self.subTest(rule=rule):
                for name, st, dt in [("old", 1600000000, 1700000000), ("new", 1700000000, 1600000000)]:
                    (self.src / name).write_bytes(b"src")
                    (self.dst / name).write_bytes(b"destination")
                    os.utime(self.src / name, (st, st))
                    os.utime(self.dst / name, (dt, dt))
                code, output = self.transfer("--contents-only", "--collision", rule)
                self.assertEqual(code, 0, output)
                self.assertEqual((self.dst / "old").read_bytes(), b"destination")
                self.assertEqual((self.dst / "new").read_bytes(), b"src")

    def test_batch_targets_rechecked_before_rename(self):
        other = self.src / "other"
        other.write_bytes(b"second")
        self.src = self.src / "first"
        self.src.write_bytes(b"first")
        late = self.dst / "first"
        status, out = self.transfer("--move", other, change=lambda: late.write_bytes(b"late"))
        self.assertNotEqual(status, 0, out)
        self.assertEqual(late.read_bytes(), b"late")
        self.assertEqual(other.read_bytes(), b"second")
        self.assertEqual(self.src.read_bytes(), b"first")

    def test_refuse_split_hardlink(self):
        a = self.src / "a"
        a.write_bytes(b"a" * 8192)
        b = self.src / "b"
        b.hardlink_to(a)
        def change():
            b.rename(self.top / "old")
            b.write_bytes(b"b" * 65536)
        code, out = self.transfer(change=change)
        self.assertNotEqual(code, 0, out)
        self.assertFalse((self.dst / "src/b").exists())

    def test_new_files_not_approved_by_move_prompt(self):
        (self.src / "before").write_bytes(b"x")
        late = self.src / "late"
        code, out = self.transfer("--move", "--contents-only",
                                  change=lambda: late.write_bytes(b"late"))
        self.assertNotEqual(code, 0, out)
        self.assertEqual(late.read_bytes(), b"late")
        self.assertFalse((self.dst / "late").exists())

    def test_lossless_raw_move(self):
        raw = os.fsdecode(b"n-\xff")
        (self.src / raw).write_bytes(b"payload")
        code, out = self.transfer("--move", "--contents-only")
        self.assertEqual(code, 0, out)
        self.assertEqual([p.name for p in self.dst.iterdir()], [raw])
        self.assertEqual((self.dst / raw).read_bytes(), b"payload")

    def test_never_turn_new_into_overwrite_at_prompt(self):
        for kind in ["single", "directory", "move-merge"]:
            with self.subTest(kind=kind):
                self.src, self.dst = self.top / f"in-{kind}", self.top / f"out-{kind}"
                self.src.mkdir()
                self.dst.mkdir()
                src, dst = self.src / kind, self.dst / kind
                src.write_bytes(b"planned")
                opts = ["--contents-only"]
                if kind == "single":
                    self.src = src
                    opts = []
                if kind == "move-merge":
                    opts.append("--move")
                code, out = self.transfer(*opts, change=lambda: dst.write_bytes(b"late"))
                self.assertNotEqual(code, 0, out)
                self.assertEqual(dst.read_bytes(), b"late")
                self.assertEqual(src.read_bytes(), b"planned")

    def test_move_does_not_overwrite_late_target(self):
        (self.src / "approved").write_bytes(b"data")
        late = self.dst / "src"
        code, out = self.transfer("--move", change=lambda: late.mkdir())
        self.assertNotEqual(code, 0, out)
        self.assertEqual((self.src / "approved").read_bytes(), b"data")
        self.assertFalse(list(late.iterdir()))

    def test_mixed_second_timestamp_is_not_identity(self):
        for mode in [[], ["--sync"]]:
            with self.subTest(mode=mode):
                for name, payload in [("same", b"good"), ("changed", b"lost")]:
                    source, target = self.src / name, self.dst / name
                    source.write_bytes(b"good")
                    target.write_bytes(payload)
                    os.utime(source, ns=(1700000000900000000,)*2)
                    os.utime(target, ns=(1700000000000000000,)*2)
                result, out = self.transfer("--contents-only", *mode)
                self.assertEqual(result, 0, out)
                self.assertIn(b"Planned transfer bytes: 4 ", out)
                self.assertEqual((self.dst / "changed").read_bytes(), b"good")
                self.assertEqual((self.dst / "same").stat().st_mtime_ns, 1700000000000000000)
                result, out = self.transfer("--contents-only", *mode)
                self.assertEqual(result, 0, out)
                self.assertIn(b"Planned transfer bytes: 0 ", out)

    def test_followed_target_cannot_truncate_source(self):
        item = self.src / "payload"
        item.write_bytes(b"preserve this content")
        alias = self.dst / item.name
        alias.symlink_to(item)
        code, out = self.transfer("--contents-only", "--collision", "source:always")
        self.assertEqual(item.read_bytes(), b"preserve this content", out)
        if alias.is_symlink():
            self.assertNotEqual(code, 0, out)

    def test_followed_symlink_is_not_a_hardlink_anchor(self):
        payload = b"two copies"
        (self.src / "a").write_bytes(payload)
        (self.src / "b").hardlink_to(self.src / "a")
        external = self.top / "external"
        external.write_bytes(b"before")
        (self.dst / "a").symlink_to(external)
        rc, out = self.transfer("--contents-only", "--collision", "source:always")
        self.assertEqual(rc, 0, out)
        self.assertIn(b"Planned transfer bytes: 20 ", out)
        self.assertTrue((self.dst / "a").is_symlink(), out)
        self.assertEqual(external.read_bytes(), payload)
        self.assertFalse((self.dst / "b").is_symlink(), out)
        self.assertEqual((self.dst / "b").read_bytes(), payload)

    def test_hardlink_bytes_and_publication(self):
        a = self.src / "a"
        a.write_bytes(b"a"*1048576)
        for name in "bcd":
            (self.src / name).hardlink_to(a)
        code, out = self.transfer()
        self.assertEqual(code, 0, out)
        self.assertIn(b"Planned transfer bytes: 1,048,576", out)
        self.assertRegex(out, rb"Transfer\s+100\.00%")
        self.assertEqual(len({p.stat().st_ino for p in (self.dst / "src").iterdir()}), 1)
        self.assertEqual((self.dst / "src/d").read_bytes(), a.read_bytes())
