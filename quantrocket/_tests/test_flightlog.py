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

# To run: python3 -m unittest discover -s quantrocket/_tests/ -p test_flightlog.py -t . -v

import io
import unittest
from unittest.mock import patch

from quantrocket.flightlog import download_logfile


class DownloadLogfileTestCase(unittest.TestCase):

    def get_params(self, **kwargs):
        """
        Calls download_logfile and returns the query params it sent.
        """
        with patch("quantrocket.flightlog.houston") as houston:
            houston.get.return_value.status_code = 200
            houston.get.return_value.iter_content.return_value = [b"line 1\n"]
            download_logfile(io.StringIO(), **kwargs)
        return houston.get.call_args.kwargs["params"]

    def test_params(self):
        self.assertEqual(self.get_params(), {})
        self.assertEqual(self.get_params(tail=5), {"tail": 5})
        self.assertEqual(
            self.get_params(match="foo", tail=5), {"match": "foo", "tail": 5})

    def test_pass_zero_tail(self):
        """
        Tests that tail=0 is sent to the service, which rejects it, rather
        than being ignored, which would download the full logs.
        """
        self.assertEqual(self.get_params(tail=0), {"tail": 0})
