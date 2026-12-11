#!/usr/bin/env bats
# Phase 2 PR hygiene (ci-cd-rules.md Phase 2, branching.md sections 2 and 4.1).

load test_helper

BODY=$'## Summary\nThing.\n\n## Verification\n- bats scripts/ci/tests: all passed\n'

setup() {
  cd "$BATS_TEST_TMPDIR" || return 1
  git init -q -b main repo && cd repo || return 1
  git config user.email ci@example.com
  git config user.name ci
  cat >plan.md <<'MD'
# Plan

## M00 — Repository & CI bootstrap
- **Status:** IN_PROGRESS
- **Sub-milestones:**
  - [ ] M00.1 — Workflow.
- **Done when:**
  - [ ] Tests pass.

## M01 — Maven and Compose skeleton
- **Status:** PENDING
MD
  git add plan.md && git commit -qm "docs: plan"
  BASE="$(git rev-parse HEAD)"
  git switch -qc feat/m00-ci-bootstrap
}

hygiene() { # TITLE REF [BODY]
  PR_TITLE="$1" HEAD_REF="$2" PR_BODY="${3-$BODY}" PR_NUMBER=7 \
    BASE_SHA="$BASE" HEAD_SHA="$(git rev-parse HEAD)" "$CI_DIR/pr-hygiene.sh"
}

tick_all() {
  sed -i.bak 's/- \[ \] /- [x] /' plan.md && rm plan.md.bak
}

mark_done() {
  tick_all
  sed -i.bak 's/- \*\*Status:\*\* IN_PROGRESS/- **Status:** DONE (PR #7) — verified: bats green/' plan.md && rm plan.md.bak
  git commit -qam "docs(m00): mark done"
}

@test "milestone PR that marks its own section DONE with its PR number passes" {
  mark_done
  run hygiene "feat(m00): bootstrap CI" feat/m00-ci-bootstrap
  [ "$status" -eq 0 ]
}

@test "DONE with an unticked checklist item fails" {
  sed -i.bak -e 's/- \[ \] M00.1/- [x] M00.1/' -e 's/- \*\*Status:\*\* IN_PROGRESS/- **Status:** DONE (PR #7)/' plan.md && rm plan.md.bak
  git commit -qam "docs(m00): done early"
  run hygiene "feat(m00): bootstrap CI" feat/m00-ci-bootstrap
  [ "$status" -eq 1 ]
  [[ "$output" == *"1 unticked checklist item(s)"* ]]
  [[ "$output" == *"Tests pass."* ]]
}

@test "DONE with the checklist removed fails" {
  sed -i.bak -e '/- \[ \]/d' -e 's/- \*\*Status:\*\* IN_PROGRESS/- **Status:** DONE (PR #7)/' plan.md && rm plan.md.bak
  git commit -qam "docs(m00): drop checklist"
  run hygiene "feat(m00): bootstrap CI" feat/m00-ci-bootstrap
  [ "$status" -eq 1 ]
  [[ "$output" == *"no ticked checklist items"* ]]
}

@test "milestone PR without a plan.md change fails" {
  echo x >file.txt && git add file.txt && git commit -qm "feat(m00): x"
  run hygiene "feat(m00): bootstrap CI" feat/m00-ci-bootstrap
  [ "$status" -eq 1 ]
  [[ "$output" == *"must update plan.md"* ]]
}

@test "milestone PR that does not set DONE with its PR number fails" {
  sed -i.bak 's/IN_PROGRESS/DONE/' plan.md && rm plan.md.bak && git commit -qam "docs(m00): done"
  run hygiene "feat(m00): bootstrap CI" feat/m00-ci-bootstrap
  [ "$status" -eq 1 ]
  [[ "$output" == *"PR #7"* ]]
}

@test "milestone PR editing another milestone's section fails" {
  mark_done
  sed -i.bak 's/PENDING/DONE/' plan.md && rm plan.md.bak && git commit -qam "docs: tamper"
  run hygiene "feat(m00): bootstrap CI" feat/m00-ci-bootstrap
  [ "$status" -eq 1 ]
  [[ "$output" == *"outside milestone M00"* ]]
}

@test "a stage heading after the milestone ends its section" {
  printf '\n## Stage 2 — Pipeline\n\nNotes.\n' >>plan.md && git commit -qam "docs: stage"
  BASE="$(git rev-parse HEAD)"
  mark_done
  sed -i.bak 's/^Notes\.$/Changed./' plan.md && rm plan.md.bak && git commit -qam "docs: tamper stage"
  run hygiene "feat(m00): bootstrap CI" feat/m00-ci-bootstrap
  [ "$status" -eq 1 ]
  [[ "$output" == *"outside milestone M00"* ]]
}

@test "M00 may create plan.md with every section; other milestones may not" {
  git switch -qc empty-base "$(git commit-tree "$(git hash-object -t tree /dev/null)" -m root)"
  BASE="$(git rev-parse HEAD)"
  git switch -qc feat/m00-ci-bootstrap-2
  git checkout -q feat/m00-ci-bootstrap -- plan.md
  sed -i.bak -e 's/- \[ \] /- [x] /' -e 's/- \*\*Status:\*\* IN_PROGRESS/- **Status:** DONE (PR #7)/' plan.md && rm plan.md.bak
  git add plan.md && git commit -qm "feat(m00): create plan"
  run hygiene "feat(m00): bootstrap CI" feat/m00-ci-bootstrap
  [ "$status" -eq 0 ]
  sed -i.bak 's/PENDING/DONE (PR #7)/' plan.md && rm plan.md.bak && git commit -qam "x"
  run hygiene "feat(m01): skeleton" feat/m01-skeleton
  [ "$status" -eq 1 ]
  [[ "$output" == *"only M00 may create it"* ]]
}

@test "milestone branch requires a feat(mNN) title" {
  mark_done
  run hygiene "feat: bootstrap CI" feat/m00-ci-bootstrap
  [ "$status" -eq 1 ]
  [[ "$output" == *"feat(m00): "* ]]
}

@test "non-conventional title fails" {
  run hygiene "Bootstrap CI" docs/update-readme
  [ "$status" -eq 1 ]
  [[ "$output" == *"not a Conventional Commit"* ]]
}

@test "branch name outside the naming policy fails" {
  run hygiene "docs: update readme" feature/readme
  [ "$status" -eq 1 ]
  [[ "$output" == *"branch name does not match"* ]]
}

@test "title type must match the branch prefix" {
  run hygiene "feat: update readme" docs/update-readme
  [ "$status" -eq 1 ]
  [[ "$output" == *"requires a 'docs'"* ]]
}

@test "missing or empty Verification section fails" {
  run hygiene "docs: update readme" docs/update-readme $'## Summary\nThing.\n\n## Verification\n\n## Notes\nx'
  [ "$status" -eq 1 ]
  [[ "$output" == *"Verification"* ]]
}

@test "non-milestone PR with valid title, branch and Verification passes" {
  run hygiene "docs: update readme" docs/update-readme
  [ "$status" -eq 0 ]
}
