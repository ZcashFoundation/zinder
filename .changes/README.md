# Release note fragments

Every pull request must either add a fragment under `.changes/unreleased/` or
check the exact `No release note required` declaration in the pull request
template. Add a fragment for any change that affects operators, API consumers,
deployment behavior, compatibility, security, or supported workflows.

Keep the fragment at the PR head. A [stable hotfix PR](../docs/runbooks/releasing.md#prepare-a-stable-hotfix-in-one-pull-request)
may batch it in a separate final commit. CI checks the fragment in the
parent commit and reproduces the release notes from all pending fragments.
Select the fragment checkbox for this case.

Zinder uses Changie v1.27.0 to keep each pull request's note independent until
release preparation. Install that version, then create a fragment from the
repository root:

```console
go install github.com/miniscruff/changie@v1.27.0
changie new
```

Choose the category (`kind`), the SemVer impact (`Bump`), and the upgrade class
(`Upgrade`) independently. Write the body for a Zinder user or operator: state
the behavior that changed and omit implementation details that do not affect
them. The pull request number links the final changelog entry back to its review
context. If a restart alone is insufficient, name the affected setup and say
what to do first. Release authors use these details to [write the operator
notes](../docs/runbooks/releasing.md#write-the-operator-notes).

## Upgrade classes

Set `custom.Upgrade` on every fragment. Classify the change against the
previous release. The release headline uses the highest class present, in
the order below from lowest to highest. Read all entries for the steps that
apply to your deployment. A projection rebuild can accompany a migration.

| Class | Upgrade and rollback |
| --- | --- |
| `compatible` | Both releases use the same schema and read and write each other's rows. Roll back by redeploying the previous binary. |
| `additive-schema` | State how the additive step runs for each affected engine. Both releases can read and write the expanded schema, so the previous binary can run against it. |
| `store-migration` | Describe what happens on restart and any action required for the affected engine. If the compatibility floor excludes the previous binary, restore the pre-migration generation or backup to roll back. |
| `projection-rebuild` | The wallet projection or affected materialized views rebuild from canonical data. For rollback, use a matching projection or rebuild it with the previous release. |
| `canonical-rebuild` | Build a new canonical store and dependent projections. Keep the previous stores or a matching backup for rollback. |

For a storage change, name the affected engine or projection in `body`.
Explain the upgrade steps, any downtime, and how to roll back.
For automatic upgrades, say what the writer does on restart. For PostgreSQL
owner-only steps, distinguish the configured deployment job from the command
the schema owner runs without that job. Give timing estimates only with
measurements and distinguish time to readiness from background work. For
`projection-rebuild`, the validator requires a projection name (`wallet`,
`explorer`, or `materialized-view`) and rebuild or rollback guidance.

If the previous release cannot read the new data, neither `compatible` nor
`additive-schema` applies. The [1.x upgrade policy](../docs/adrs/0004-storage-and-deployment-topologies.md#decision)
reserves `canonical-rebuild` for major versions without a migration path.
Before `1.0.0-beta.0` (while the workspace version is `0.x` with no `v1*`
tag), in-place `v1` baseline finalizations use `canonical-rebuild` for
canonical stores, headers, and exported artifacts, or `projection-rebuild` for
wallet and materialized-view projections.

The waiver counts as `compatible`. Every storage change needs a fragment,
even when both releases can use the same store.

Run the local policy checks before opening the pull request:

```console
scripts/validate-changelog.sh fragments
scripts/test-changelog.sh
```

Release preparation consumes all pending fragments into one dated version
section. Do not edit or delete another pull request's fragment to resolve a
merge conflict; fragment filenames are isolated by category and pull request
number. Follow the [release runbook](../docs/runbooks/releasing.md) to prepare a
version.
