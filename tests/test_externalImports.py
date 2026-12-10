# This file is part of rubintv_production.
#
# Developed for the LSST Data Management System.
# This product includes software developed by the LSST Project
# (https://www.lsst.org).
# See the COPYRIGHT file at the top-level directory of this distribution
# for details of code ownership.
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program.  If not, see <https://www.gnu.org/licenses/>.

"""Tests pinning the names that other repos import from this package.

Almost everything in this package can be renamed freely, as nothing outside it
uses it. The names pinned here are the exception: the plotting tasks in
donut_viz and ts_wep use them to upload their plots to RubinTV, like this::

    try:
        from lsst.rubintv.production.formatters import makePlotFile
        from lsst.rubintv.production.locationConfig import (
            getAutomaticLocationConfig,
        )
        from lsst.rubintv.production.uploaders import MultiUploader
    except ImportError:
        MultiUploader = None

So if one of them is renamed or moved, nothing fails to import. Instead, each
of those tasks raises "MultiUploader is not available" when it is created. The
workers then fail the AOS payloads, and the head node, which creates every task
when it starts a new output run, won't come up. Neither mypy nor any other unit
test can see this coming, as both look only at this repo.

If one of these tests fails, put back whatever it says is missing. DO NOT
update the test to match a rename, unless donut_viz and ts_wep have already
made the same change, and the Dockerfile's pins include it.
"""

from __future__ import annotations

import importlib
import inspect
import unittest
from typing import Any

import lsst.utils.tests

# The pinned names, each with the arguments it is called with. They are
# strings, not ordinary imports, so that renaming one along with all of its
# uses doesn't quietly update the pin too.
_PINNED_CALLS: tuple[tuple[str, str, tuple[Any, ...]], ...] = (
    (
        "lsst.rubintv.production.formatters",
        "makePlotFile",
        ("locationConfig", "LSSTCam", 20260101, 1, "fp_donut_gallery", "png"),
    ),
    ("lsst.rubintv.production.locationConfig", "getAutomaticLocationConfig", ()),
    ("lsst.rubintv.production.uploaders", "MultiUploader", ()),
)


class ExternalImportsTestCase(lsst.utils.tests.TestCase):
    """donut_viz and ts_wep must find these names where they look for them,
    and be able to call them as they do.
    """

    def test_pinnedNamesExist(self) -> None:
        # Catches any of the names being renamed, or moved to another module.
        for moduleName, name, _ in _PINNED_CALLS:
            with self.subTest(module=moduleName, name=name):
                module = importlib.import_module(moduleName)
                self.assertTrue(
                    hasattr(module, name),
                    f"donut_viz and ts_wep import {name} from {moduleName}: put it back there, and"
                    " see the docstring at the top of this file",
                )

    def test_pinnedCallsStillFit(self) -> None:
        # Catches an argument being added or removed, which would raise a
        # TypeError in the plotting tasks, again only on the pods.
        for moduleName, name, args in _PINNED_CALLS:
            with self.subTest(module=moduleName, name=name):
                function = getattr(importlib.import_module(moduleName), name)
                inspect.signature(function).bind(*args)

    def test_uploadMethodExists(self) -> None:
        # The tasks upload with this method of MultiUploader, so it is as much
        # a part of what they use as the class is.
        module = importlib.import_module("lsst.rubintv.production.uploaders")
        uploader = getattr(module, "MultiUploader")
        self.assertTrue(
            hasattr(uploader, "uploadPerSeqNumPlot"),
            "donut_viz and ts_wep call MultiUploader.uploadPerSeqNumPlot(): put it back, and see the"
            " docstring at the top of this file",
        )
        inspect.signature(getattr(uploader, "uploadPerSeqNumPlot")).bind(
            "self",
            instrument="lsstcam_aos",
            plotName="fp_donut_gallery",
            dayObs=20260101,
            seqNum=1,
            filename="plot.png",
        )


class TestMemory(lsst.utils.tests.MemoryTestCase):
    pass


def setup_module(module: object) -> None:
    lsst.utils.tests.init()


if __name__ == "__main__":
    lsst.utils.tests.init()
    unittest.main()
