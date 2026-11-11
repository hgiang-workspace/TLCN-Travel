"""Idempotent ownership setup ONLY for Dagster's persistent home volume.

Used as root once during installation/UID migration. Production input/state
volumes are read-only and never traversed. All long-running services are UID185.
"""

import os
from pathlib import Path


def main():
    root = Path("/opt/dagster/home")
    # These two paths are read-only configuration bind mounts, not volume data.
    mounts = {root / "dagster.yaml", root / "workspace.yaml"}
    for path in [root, *root.rglob("*")]:
        if path in mounts or path.is_symlink():
            continue
        os.chown(path, 185, 185)
    print("Dagster home ownership ready for non-root UID185; inputs untouched")


if __name__ == "__main__":
    main()
