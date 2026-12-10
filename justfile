# Everything runs in the image's dev stage with podman, so a local run uses the Python
# the image ships (the host's may be newer and hide errors CI then finds).

image := "factory-gateway"

# List the recipes.
default:
    @just --list

# Build the production image.
build:
    podman build --target prod -t {{image}}:local .

# Build the dev stage: the production image plus ruff, pyright, pytest and the tests.
dev-image:
    podman build -q --target dev -t {{image}}:dev . >/dev/null

# Ruff: lint and format check.
lint: dev-image
    podman run --rm {{image}}:dev sh -c 'ruff check --no-cache . && ruff format --no-cache --check .'

# Reformat the working tree in place.
fmt: dev-image
    podman run --rm --user 0 -v "$PWD":/app:Z {{image}}:dev sh -c 'ruff check --no-cache --fix . ; ruff format --no-cache .'

# Pyright, strict.
typecheck: dev-image
    podman run --rm {{image}}:dev pyright

# Tests. Extra arguments go to pytest.
test *args: dev-image
    podman run --rm {{image}}:dev python -m pytest -p no:cacheprovider {{args}}

# The production image refuses to start without its settings, as non-root.
image-check: build
    test "$(podman run --rm {{image}}:local id -u)" = 65532
    ! podman run --rm --read-only {{image}}:local

# What CI runs.
check: lint typecheck test image-check
