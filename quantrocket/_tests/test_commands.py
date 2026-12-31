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

# To run: python3 -m unittest discover -s quantrocket/_tests/ -p test_commands.py -t . -v

import subprocess
import sys
import unittest

# Runs the CLI with a fake command, and prints to stderr if an error would be
# logged to flightlog
SCRIPT = """
import sys
from unittest.mock import patch
from quantrocket._cli import commands

def func(**kwargs):
    {body}

sys.argv = ["quantrocket", "flightlog", "get", "-"]
with patch.object(commands, "import_func", side_effect=[func]), \\
    patch.object(commands, "get_parser") as get_parser, \\
    patch.object(commands, "handle_error", lambda msg: print("LOGGED", file=sys.stderr)):
    get_parser.return_value.parse_args.return_value = commands.argparse.Namespace(
        command="flightlog", func="func")
    exit_code = commands.main()
sys.exit(exit_code)
"""


class ClosedPipeTestCase(unittest.TestCase):

    def run_with_closed_pipe(self, body):
        """
        Runs a command whose stdout is a pipe that's already closed, and
        returns the exit code and stderr.
        """
        process = subprocess.Popen(
            [sys.executable, "-c", SCRIPT.format(body=body)],
            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, universal_newlines=True)
        process.stdout.close()
        stderr = process.stderr.read()
        process.stderr.close()
        return process.wait(), stderr

    def test_large_output(self):
        """
        Tests output that fails while the command is writing.
        """
        exit_code, stderr = self.run_with_closed_pipe(
            "sys.stdout.write('x' * 1000000); return None, 0")
        self.assertEqual((exit_code, stderr), (141, ""))

    def test_small_output(self):
        """
        Tests output that stays in the buffer until it's flushed.
        """
        exit_code, stderr = self.run_with_closed_pipe("return 'result', 0")
        self.assertEqual((exit_code, stderr), (141, ""))

    def test_other_errors_still_logged(self):
        exit_code, stderr = self.run_with_closed_pipe("raise ValueError('oops')")
        self.assertEqual(exit_code, 1)
        self.assertIn("LOGGED", stderr)
        self.assertIn("ValueError: oops", stderr)
