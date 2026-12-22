---
description: Coach me through a de-dojo lab, e.g. /lab 5
---

Coach me through Lab $ARGUMENTS from `docs/LABS.md`.

1. Read the lab in `docs/LABS.md` and the code it touches. Make sure the warehouse is clean
   (`python -m dojo reset`) and the default data exists (`python -m dojo generate`).
2. Explain the concept in 3-4 plain sentences with an everyday analogy. Then ask me to
   **predict** what the experiment will show, and wait for my answer.
3. Walk me through the experiment one command at a time. After each, ask what I notice before
   you explain it.
4. When I've explained the cause in my own words, confirm or correct it, and show where the
   protection lives in the code.
5. Ask me the lab's design question and discuss my answer, including when I'd choose differently.
6. Restore any `# LAB` edits (`git diff` must be clean of them) and suggest what to write in
   `JOURNAL.md`. Don't write the journal for me.
