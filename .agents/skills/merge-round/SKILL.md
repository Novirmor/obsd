---
name: merge-round
description: Close a round of work: run task ci, merge the round's branches into main with the gate result, and remove the worktree and branches.
disable-model-invocation: true
---

A round is the branch (or stack of branches) and worktree a larger piece of
work ran in. The merge needs a green `task ci`.

## Steps

1. **Check the round.** In the round's worktree: `git status` is clean, and
   `git log --oneline main..<branch>` lists only the round's commits. Done
   when both hold; commit or drop anything left over first.
2. **Gate.** `task ci NAME=<round>` in the worktree (L1 + L2 + L3 + L4).
   Done when it exits 0 on the branch's final commit and
   `bench/l4/<round>/results.tsv` shows every suite `PASS`. A green run
   covers only the commit it ran on: after any later commit, docs
   included, run the gate again. On a failure, fix it on the branch and
   run the gate again; [`l4`](../l4/SKILL.md) covers reading L4 failures.
3. **Merge.** In the main checkout, on `main`: write the merge message to a
   file (`git merge` reads `-F <file>`, not stdin) and run
   `git merge --no-ff <branch> -F <file>`. The message names the round's
   branches, summarizes what each brought, and says `task ci` was green
   with the results path. Done when `git log -1` shows the merge commit.
4. **Keep the evidence.** Copy `bench/l4/<round>/` from the worktree into
   the main checkout's `bench/l4/` (gitignored): removing the worktree
   deletes it.
5. **Clean up.** `git worktree remove <dir>`, then `git branch -d` each
   merged branch. Tag an unmerged experiment worth keeping as
   `archive/<branch>` before deleting it. Done when `git worktree list`
   shows only the main checkout and `git branch` shows no branch of the
   round.
6. **Report** the merge commit, the gate result, and what was cleaned up.
   Pushing is a separate step that needs the maintainer's OK.
