# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import sys
from pathlib import Path

# The scripts are run as files, not installed; make them importable for the tests.
ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
