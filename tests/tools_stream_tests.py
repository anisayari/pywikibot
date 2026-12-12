# -*- coding: utf-8 -*-
"""Local round trips for the stream and batching utilities."""
from __future__ import absolute_import, unicode_literals

import hashlib
import itertools
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import unittest

from pywikibot import tools


class TestArchiveStreams(unittest.TestCase):

    """Exercise reading and writing without a configured wiki or 7za."""

    def setUp(self):
        """Use a fresh directory, including a period in the parent name."""
        self.folder = tempfile.mkdtemp(prefix='pywiki.test.')
        self.addCleanup(shutil.rmtree, self.folder)

    def test_create_append_and_truncate(self):
        """Plain files honor the same modes as compressed archives."""
        filename = os.path.join(self.folder, 'plain')
        with tools.open_archive(filename, 'w') as stream:
            stream.write(b'first')
        with tools.open_archive(filename, 'ab') as stream:
            stream.write(b'second')
        with tools.open_archive(filename, 'r') as stream:
            self.assertEqual(stream.read(), b'firstsecond')
        with tools.open_archive(filename, 'wb') as stream:
            stream.write(b'new')
        with tools.open_archive(filename) as stream:
            self.assertEqual(stream.read(), b'new')

    def test_uppercase_and_content_detection(self):
        """An uppercase suffix is recognized independently of the read mode."""
        for suffix in ('.BZ2', '.GZ'):
            filename = os.path.join(self.folder, 'sample' + suffix)
            with tools.open_archive(filename, 'wb') as stream:
                stream.write(b'example')
            with open(filename, 'rb') as raw:
                self.assertNotEqual(raw.read(), b'example')
            with tools.open_archive(filename, use_extension=False) as stream:
                self.assertEqual(stream.read(), b'example')

    @unittest.skipUnless(hasattr(os, 'fspath'), 'PathLike support')
    def test_pathlike_archive(self):
        """Use a pathlib.Path as the filename for a gzip stream."""
        from pathlib import Path
        filename = Path(self.folder) / 'data.gz'
        with tools.open_archive(filename, 'wb') as stream:
            stream.write(b'example')
        with tools.open_archive(filename, 'rb') as stream:
            self.assertEqual(stream.read(), b'example')

    def test_hash_prefixes(self):
        """Hash exact byte ranges across a chunk boundary or to EOF."""
        filename = os.path.join(self.folder, 'sample')
        content = b'abcdef' * 200000
        with open(filename, 'wb') as stream:
            stream.write(content)
        for limit in (None, 0, 3, 1048577, len(content) + 10):
            digest = tools.compute_file_hash(filename, 'sha256', limit)
            self.assertEqual(digest, hashlib.sha256(content[:limit]).hexdigest())
        self.assertRaises(ValueError, tools.compute_file_hash, filename, 'nope')
        self.assertRaises(ValueError, tools.compute_file_hash, filename, 'sha1', -1)
        self.assertRaises(TypeError, tools.compute_file_hash, filename, 'sha1', 1.5)

    def test_invalid_group_size_does_not_consume_items(self):
        """Reject invalid batch sizes before consuming a potentially large stream."""
        items = iter(range(4))
        for size in (0, -3):
            self.assertRaises(ValueError, next, tools.itergroup(items, size))
        self.assertRaises(TypeError, next, tools.itergroup(items, 1.5))
        self.assertEqual(list(tools.itergroup(items, 3)), [[0, 1, 2], [3]])
        self.assertEqual(next(tools.itergroup(itertools.count(), 2)), [0, 1])


class TestSevenZipStreams(unittest.TestCase):

    """Exercise the pipe protocol with a local Python child instead of 7za."""

    def open_child(self, program):
        """Keep even a regression in the pipe reader from hanging the suite."""
        children = []
        self.timed_out = False

        def stop(child):
            if child.poll() is None:
                self.timed_out = True
                child.kill()
                child.wait()

        def launch(command, **kwargs):
            self.assertEqual(command[0], '7za')
            child = subprocess.Popen([sys.executable, '-c', program], **kwargs)
            children.append(child)
            timer = threading.Timer(5, stop, (child,))
            self.addCleanup(stop, child)
            self.addCleanup(timer.cancel)
            timer.start()
            return child

        class LocalChild(object):

            """Run only the synthetic Python program supplied by the test."""

            PIPE = subprocess.PIPE
            Popen = staticmethod(launch)

        original = tools.subprocess
        try:
            tools.subprocess = LocalChild
            stream = tools.open_archive('fixture.7z')
        finally:
            tools.subprocess = original
        self.addCleanup(stream.close)
        return stream, children[0]

    def test_large_stdout_can_be_consumed_incrementally(self):
        """A child writing more than a pipe buffer must not block opening."""
        stream, child = self.open_child(
            "import os; [os.write(1, b'line\\n' * 1024) for _ in range(512)]")
        with stream:
            self.assertEqual(next(stream), b'line\n')
            self.assertEqual(stream.read(4), b'line')
            self.assertEqual(stream.read(), b'\n' + b'line\n' * (512 * 1024 - 2))
            self.assertEqual(stream.read(), b'')
        self.assertFalse(self.timed_out)
        self.assertEqual(child.returncode, 0)
        self.assertTrue(child.stdout.closed)

    def test_failure_after_output_is_not_a_valid_end_of_file(self):
        """Some extractors fail after writing data without reporting stderr."""
        stream, child = self.open_child(
            "import os; os.write(1, b'partial'); raise SystemExit(2)")
        with stream:
            self.assertRaises(OSError, stream.read)
        self.assertEqual(child.returncode, 2)
        self.assertTrue(child.stdout.closed)

    def test_stderr_is_reported_without_waiting_on_a_full_pipe(self):
        """Both output channels may carry significantly more than a buffer."""
        with self.assertRaises(OSError) as exc:
            stream, _ = self.open_child(
                "import os; os.write(1, b'x' * 2097152); "
                "os.write(2, b'diagnostic' * 20000)")
            with stream:
                stream.read()
        self.assertFalse(self.timed_out)
        self.assertIn('Unexpected STDERR output from 7za ', str(exc.exception))
        self.assertLess(len(str(exc.exception)), 8192)

    def test_early_close_reaps_the_extractor(self):
        """A caller reading a prefix need not wait for the remaining dump."""
        stream, child = self.open_child(
            "import os, time; os.write(1, b'x' * 2097152); time.sleep(20)")
        with stream:
            self.assertEqual(stream.read(1), b'x')
        stream.close()
        self.assertFalse(self.timed_out)
        self.assertIsNotNone(child.returncode)
        self.assertTrue(child.stdout.closed)


if __name__ == '__main__':
    unittest.main()
