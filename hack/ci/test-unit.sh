#!/usr/bin/env bash
# Copyright 2026 The Kubernetes Authors.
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

set -euo pipefail

if [[ -n "${PROW_JOB_ID:-}" || -n "${CI:-}" ]]; then
  git config --global --add safe.directory "$(pwd)"
fi

make test
go tool cover -func=cover.out | tail -n 1

status="$(git status --porcelain)"
if [[ -n "$status" ]]; then
  echo "Working tree has uncommitted changes after 'make test':"
  echo "$status"
  git diff
  echo "Run 'make manifests generate' and commit the result."
  exit 1
fi
