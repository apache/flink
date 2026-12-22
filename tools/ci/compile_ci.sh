#!/usr/bin/env bash
################################################################################
#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
# limitations under the License.
################################################################################

#
# This script is the CI entrypoint for compiling Flink and running QA checks that don't require tests.
#

CI_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" &>/dev/null && pwd)
source "${CI_DIR}/maven-utils.sh"
source "${CI_DIR}/../azure-pipelines/build_properties.sh"

# Skip compilation and QA checks when a PR touches only ignored paths (same IGNORE_PATHS as e2e).
if is_ignored_pattern_pullrequest ; then
	echo "PR touches only ignored paths. Skipping compile and QA checks."
	exit 0
fi

MVN=run_mvn "${CI_DIR}/compile.sh" "${@}"

exit $?
