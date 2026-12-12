# -*- coding: utf-8 -*-
"""Local round trips for the stream and batching utilities."""
from __future__ import absolute_import, unicode_literals

import hashlib
import itertools
import os
import shutil
import tempfile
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


if __name__ == '__main__':
    unittest.main()
