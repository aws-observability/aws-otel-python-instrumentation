#!/bin/sh
# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
# Fake interpreter for pip-licenses --python: report only $PL_TARGET as sys.path; executes nothing from the target.
printf '%s\n' "$PL_TARGET"
