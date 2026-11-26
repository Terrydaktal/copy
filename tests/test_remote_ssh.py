#!/usr/bin/env python3
"""Real localhost sshd + remote-rsync integration coverage."""

import os
import pwd
import shutil
import signal
import socket
import subprocess
import tempfile
import time
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
COPY_BIN = Path(os.environ.get("COPY_RS_COPY_BIN", ROOT / "copy")).resolve()


@unittest.skipUnless(shutil.which("sshd") and shutil.which("rsync"), "sshd/rsync unavailable")
class RemoteSshIntegrationTests(unittest.TestCase):
    def setUp(self):
        fixture = tempfile.TemporaryDirectory(prefix="copy-rs-ssh-")
        self.addCleanup(fixture.cleanup)
        root = self.root = Path(fixture.name)
        self._start_sshd(root)

    def _start_sshd(self, root):
        host_key = root / "host_key"
        client_key = root / "client_key"
        authorized_keys = root / "authorized_keys"
        for key in (host_key, client_key):
            subprocess.run(
                ["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(key)],
                check=True, timeout=10,
            )
        authorized_keys.write_bytes((root / "client_key.pub").read_bytes())
        authorized_keys.chmod(0o600)

        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            port = listener.getsockname()[1]
        config = root / "sshd_config"
        config.write_text(
            f"Port {port}\nListenAddress 127.0.0.1\nHostKey {host_key}\n"
            f"PidFile {root / 'sshd.pid'}\nAuthorizedKeysFile {authorized_keys}\n"
            "StrictModes no\nPasswordAuthentication no\nKbdInteractiveAuthentication no\n"
            "UsePAM no\nPermitRootLogin no\nLogLevel ERROR\n",
            encoding="utf-8",
        )
        sshd_path = shutil.which("sshd")
        sshd = subprocess.Popen(
            [sshd_path, "-D", "-f", str(config), "-E", str(root / "sshd.log")],
            start_new_session=True,
        )
        self.addCleanup(self._stop_sshd, sshd)
        user = pwd.getpwuid(os.getuid()).pw_name
        ssh_dir = root / ".ssh"
        ssh_dir.mkdir()
        ssh_config = ssh_dir / "config"
        ssh_config.write_text(
            "Host copy-rs-test\n  HostName 127.0.0.1\n"
            f"  Port {port}\n  User {user}\n  IdentityFile {client_key}\n"
            "  IdentitiesOnly yes\n  StrictHostKeyChecking no\n  UserKnownHostsFile /dev/null\n"
            "  BatchMode yes\n  ConnectTimeout 1\n  ConnectionAttempts 1\n",
            encoding="utf-8",
        )
        env = os.environ.copy()
        env["HOME"] = str(root)
        env["XDG_STATE_HOME"] = str(root / "state")
        env["COPY_RS_DISABLE_ETA_PRIORS"] = "1"
        env["RSYNC_RSH"] = f"ssh -F {ssh_config}"
        for key in tuple(env):
            if key.startswith("COPY_RS_TEST_"):
                del env[key]
        self.env = env
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            ready = subprocess.run(
                ["ssh", "-F", str(ssh_config), "copy-rs-test", "true"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=3,
            )
            if ready.returncode == 0:
                break
            if sshd.poll() is not None:
                self.fail((root / "sshd.log").read_text(encoding="utf-8"))
            time.sleep(0.02)
        else:
            self.fail((root / "sshd.log").read_text(encoding="utf-8"))

    @staticmethod
    def _stop_sshd(sshd):
        try:
            os.killpg(sshd.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        try:
            sshd.wait(timeout=5)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(sshd.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            sshd.wait(timeout=5)

    def _copy(self, source, destination, *options, sync=False):
        process = subprocess.Popen(
            [str(COPY_BIN), str(source), str(destination), *options],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            text=True, env=self.env, cwd=self.root, start_new_session=True,
        )
        try:
            stdout, stderr = process.communicate("DELETE\n" if sync else "y\n", timeout=30)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            stdout, stderr = process.communicate(timeout=5)
            self.fail(f"Copy exceeded 30 s deadline:\n{stdout}\n{stderr}")
        self.assertEqual(process.returncode, 0, stdout + stderr)
        return stdout + stderr

    def test_local_to_remote_and_remote_to_local_rsync(self):
        root = self.root
        source = root / "source.txt"
        remote_dir = root / "remote"
        download_dir = root / "download"
        source.write_text("through ssh and rsync", encoding="utf-8")
        remote_dir.mkdir()
        download_dir.mkdir()
        self._copy(source, f"copy-rs-test:{remote_dir}/")
        self.assertEqual((remote_dir / source.name).read_text(encoding="utf-8"), "through ssh and rsync")

        self._copy(f"copy-rs-test:{remote_dir / source.name}", download_dir)
        self.assertEqual((download_dir / source.name).read_text(encoding="utf-8"), "through ssh and rsync")

    def test_default_collision_policy_and_sync_in_both_directions(self):
        """Same-sized changes transfer by mtime, not by size-only or newest-wins."""
        base = 1_650_000_000
        for direction in ("upload", "download"):
            with self.subTest(direction=direction):
                case = self.root / direction
                source = case / "source"
                destination = case / "destination"
                source.mkdir(parents=True)
                destination.mkdir()
                source_contents = {
                    "source-older.txt": b"src-old\n",
                    "source-newer.txt": b"src-new\n",
                    "unchanged.txt": b"same!!!\n",
                }
                for name, contents in source_contents.items():
                    (source / name).write_bytes(contents)
                    (destination / name).write_bytes(contents if name == "unchanged.txt" else b"dst-old\n")
                    source_time = base + (20 if name == "source-newer.txt" else 0)
                    destination_time = base + (20 if name == "source-older.txt" else 0)
                    os.utime(source / name, (source_time, source_time))
                    os.utime(destination / name, (destination_time, destination_time))
                extra = destination / "destination-only" / "keep-unless-sync.txt"
                extra.parent.mkdir()
                extra.write_bytes(b"preserve for copy, delete for sync\n")
                unchanged = destination / "unchanged.txt"
                unchanged_before = (unchanged.stat().st_ino, unchanged.stat().st_mtime_ns)
                source_before = {
                    name: ((source / name).read_bytes(), (source / name).stat().st_mtime_ns)
                    for name in source_contents
                }
                endpoints = (
                    (source, f"copy-rs-test:{destination}/") if direction == "upload"
                    else (f"copy-rs-test:{source}/", destination)
                )

                self._copy(*endpoints, "-c")
                for name, contents in source_contents.items():
                    with self.subTest(phase="copy", file=name):
                        self.assertEqual((destination / name).read_bytes(), contents, name)
                        self.assertEqual((destination / name).stat().st_mtime_ns, source_before[name][1], name)
                self.assertEqual((unchanged.stat().st_ino, unchanged.stat().st_mtime_ns), unchanged_before)
                self.assertEqual(extra.read_bytes(), b"preserve for copy, delete for sync\n")
                self.assertEqual({
                    name: ((source / name).read_bytes(), (source / name).stat().st_mtime_ns)
                    for name in source_contents
                }, source_before)

                # Repeat is idempotent: unchanged files must not be republished.
                copied_before = {
                    name: ((destination / name).stat().st_ino, (destination / name).stat().st_mtime_ns)
                    for name in source_contents
                }
                self._copy(*endpoints, "-c")
                self.assertEqual({
                    name: ((destination / name).stat().st_ino, (destination / name).stat().st_mtime_ns)
                    for name in source_contents
                }, copied_before)

                # Exercise changed files again: sync must update both mtime directions
                # while preserving unchanged files and explicitly deleting extras.
                for name in ("source-older.txt", "source-newer.txt"):
                    (destination / name).write_bytes(b"syncbad\n")
                    destination_time = base + (20 if name == "source-older.txt" else 0)
                    os.utime(destination / name, (destination_time, destination_time))
                output = self._copy(*endpoints, "-c", "--sync", sync=True)
                self.assertIn("type DELETE to continue", output)
                self.assertFalse(extra.parent.exists(), output)
                for name, contents in source_contents.items():
                    with self.subTest(phase="sync", file=name):
                        self.assertEqual((destination / name).read_bytes(), contents, name)
                        self.assertEqual((destination / name).stat().st_mtime_ns, source_before[name][1], name)
                self.assertEqual((unchanged.stat().st_ino, unchanged.stat().st_mtime_ns), unchanged_before)
                self.assertEqual({
                    name: ((source / name).read_bytes(), (source / name).stat().st_mtime_ns)
                    for name in source_contents
                }, source_before)


if __name__ == "__main__":
    unittest.main(verbosity=2)
