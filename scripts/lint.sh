#!/bin/sh
set -e

black --check .
isort --check-only .
pylint payments scripts
pylint --disable=missing-module-docstring,missing-function-docstring,missing-class-docstring,redefined-outer-name,unused-argument tests
