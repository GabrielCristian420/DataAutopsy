"""Copy a reviewed, project-local skill from a wheel or source checkout."""

from pathlib import Path

NAME = "dbt-incremental-parity"
FILES = (
    "references/cases.md",
    "references/orders.json",
    "scripts/verify.py",
    "LICENSE",
    "SKILL.md",
)


def _contents():
    package = Path(__file__).resolve().parent
    bundled = package / "skill"
    if bundled.is_dir():
        return {name: (bundled / name).read_bytes() for name in FILES}

    # Editable installs use the repository files directly.
    source = package.parent / ".agents" / "skills" / NAME
    return {name: (source / name).read_bytes() for name in FILES}


def install(project: Path) -> Path:
    """Reserve a new skill directory exclusively. Never replace a user's skill."""
    root = project.resolve(strict=True)
    if not root.is_dir():
        raise NotADirectoryError(root)
    payload = _contents()
    directory = root
    for part in (".agents", "skills"):
        directory /= part
        if directory.is_symlink() or directory.is_junction():
            raise OSError("Linked skill directory")
        directory.mkdir(exist_ok=True)
    target = directory / NAME
    target.mkdir()
    # Write SKILL.md last so an incomplete installation is never advertised.
    created = []
    try:
        for folder in ("references", "scripts"):
            sub = target / folder
            sub.mkdir()
            created.append(sub)
        for name, body in payload.items():
            dest = target / name
            with dest.open("xb") as stream:
                created.append(dest)
                stream.write(body)
    except OSError:
        for path in reversed(created):
            if path.is_dir():
                path.rmdir()
            else:
                path.unlink(missing_ok=True)
        target.rmdir()
        raise
    return target
