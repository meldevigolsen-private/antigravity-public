---
description: Repository-wide Git workflow rules for all AI agents and contributors.
---
# Agent Guidelines

## Git Workflow

- **Always create a new branch** before making any file changes (`git checkout -b <type>/<short-description>`). Never commit directly to `main` (`main` is protected and requires pull requests).
- **Commit in logical, related groups**: Keep each commit focused on a single cohesive change or related set of changes rather than bundling unrelated edits together.
- **Write meaningful commit messages**: Use clear, descriptive commit messages that explain *what* changed and *why*.
- **Open a Pull Request**: Push your feature branch and open a PR targeting `main` when your changes are ready.
