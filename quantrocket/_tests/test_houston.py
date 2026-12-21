# Copyright 2026 QuantRocket LLC - All Rights Reserved
# Licensed under the Apache License, Version 2.0

import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from quantrocket.houston import Houston


@patch.dict(os.environ, {"HOUSTON_URL": "https://example.com"})
class HoustonDeviceTestCase(unittest.TestCase):

    def test_preserve_unicast_addresses(self):
        for address in ("00:11:22:33:44:55", "02:42:ac:12:00:0b", "ee:96:94:f7:17:f6"):
            with self.subTest(address=address):
                node = int(address.replace(":", ""), 16)
                with patch("uuid.getnode", return_value=node):
                    self.assertEqual(Houston().headers["X-DEV"], address)

    @patch("sys.platform", "linux")
    @patch("uuid.getnode", side_effect=[0xe57d86501d3d, 0x399cf27eae14])
    def test_random_nodes_use_same_linux_interface(self, getnode):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for interface, address in (
                    ("lo", "00:00:00:00:00:00"),
                    ("dummy0", "01:00:5e:00:00:01"),
                    ("dummy1", "bad address"),
                    ("ens4", "02:42:ac:12:00:0c"),
                    ("ens3", "02:42:ac:12:00:0b")):
                (root / interface).mkdir()
                (root / interface / "address").write_text(address + "\n")
            with patch("quantrocket.houston.Path", return_value=root):
                for _ in range(2):
                    self.assertEqual(Houston().headers["X-DEV"], "02:42:ac:12:00:0b")

    @patch("uuid.getnode", return_value=0x43e8caede6c9)
    def test_omit_random_device_when_mac_unavailable(self, getnode):
        for platform in ("linux", "darwin", "win32"):
            with self.subTest(platform=platform), patch("sys.platform", platform):
                with patch("quantrocket.houston.Path") as path:
                    path.return_value.glob.side_effect = PermissionError
                    self.assertNotIn("X-DEV", Houston().headers)
                    if platform != "linux":
                        path.assert_not_called()

    @patch.dict(os.environ, {"HOUSTON_URL": "http://houston"})
    def test_http_does_not_look_up_device(self):
        with patch("uuid.getnode") as getnode:
            self.assertNotIn("X-DEV", Houston().headers)
            getnode.assert_not_called()
