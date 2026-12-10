#!/bin/sh
set -e

black --check .
isort --check-only .
pylint payments
pylint --disable=missing-module-docstring,missing-function-docstring,missing-class-docstring,redefined-outer-name tests
