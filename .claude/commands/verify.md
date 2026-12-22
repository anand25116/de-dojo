---
description: Full verification of de-dojo after a change
---

Verify the project after my changes:

1. `git diff` - list any leftover `LAB` edits and ask before going on if there are some.
2. `python -m unittest -v` - all tests must pass.
3. In a temporary `DOJO_HOME`, run `generate`, then `backfill 2026-01-01 2026-01-30`.
   Every day must end SUCCESS.
4. Compare `python -m dojo tables` with the reference numbers in `CLAUDE.md`. If they changed,
   say why, and list the places in `docs/LABS.md` that quote numbers needing an update.
5. Check the Python 3.9 / standard-library-only rules from `CLAUDE.md` on the changed files.
6. Summarise: what passed, what failed, what I should look at.
