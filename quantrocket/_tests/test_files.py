# Copyright 2026 QuantRocket LLC - All Rights Reserved
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# To run: python3 -m unittest discover -s quantrocket/_tests/ -p test_files.py -t . -v

import io
import os
import tempfile
import unittest
from unittest.mock import Mock, patch

from quantrocket._cli.utils.files import write_response_to_filepath_or_buffer


class WriteResponseToFilepathOrBufferTestCase(unittest.TestCase):

    def setUp(self):
        self.response = Mock()
        self.response.iter_content.return_value = [b"line 1\n", b"", b"line 2\n"]

        # run in a temp dir to detect stray files
        tmpdir = tempfile.TemporaryDirectory()
        self.addCleanup(tmpdir.cleanup)
        self.addCleanup(os.chdir, os.getcwd())
        os.chdir(tmpdir.name)

    def test_dash_writes_to_stdout(self):
        """
        Tests that a filepath of - writes to stdout and doesn't create a file.
        """
        with tempfile.TemporaryFile("w+") as stdout:
            with patch("sys.stdout", stdout):
                write_response_to_filepath_or_buffer("-", self.response)

            stdout.seek(0)
            self.assertEqual(stdout.read(), "line 1\nline 2\n")

        self.assertFalse(os.path.exists("-"))

    def test_filepath(self):
        """
        Tests writing to a file.
        """
        write_response_to_filepath_or_buffer("app.log", self.response)

        with open("app.log", "rb") as f:
            self.assertEqual(f.read(), b"line 1\nline 2\n")

    def test_buffer(self):
        """
        Tests writing to a file-like object.
        """
        f = io.StringIO()
        write_response_to_filepath_or_buffer(f, self.response)

        self.assertEqual(f.read(), "line 1\nline 2\n")
