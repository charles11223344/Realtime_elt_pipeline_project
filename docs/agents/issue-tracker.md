# Issue tracker: GitHub

Issues and specs for this repository live in GitHub Issues:
`charles11223344/Realtime_elt_pipeline_project`.

Use the `gh` CLI from inside this repository. Before the first write in a
session, verify the target with:

    gh repo view --json nameWithOwner

## Conventions

- Create: `gh issue create --title "..." --body "..."`
- Read: `gh issue view <number> --json number,title,body,labels,comments`
- List: `gh issue list --state open`
- Comment: `gh issue comment <number> --body "..."`
- Close: comment with the resolution, then run `gh issue close <number>`.
- Use native sub-issues and blocking dependencies when available.
- If native dependencies are unavailable, record `Blocked by: #<number>` in
  the issue body.
- File issues only in the user's repository, never in the upstream skills
  repository.

## Pull requests as a request surface

PRs as a request surface: no.

## Skill terms

- “Publish to the issue tracker” means create a GitHub issue.
- “Fetch the relevant ticket” means read the GitHub issue with `gh issue view`.
- Wayfinder maps are GitHub issues; child tickets are sub-issues or linked
  task-list entries. Claim work by assigning the issue to the driving developer.
