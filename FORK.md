# NymphAI Codex fork

This repository is a source fork of https://github.com/openai/codex. Fork behavior
is implemented and reviewed as ordinary commits in the source tree. Building the
fork does not require applying Codex source patches from the NymphAI monorepo.

The current upstream baseline is `rust-v0.177.3`
(`2fa942ab837a7506bdaba759072956717f496a9d`), the newest stable release
verified on 2026-12-12. The Rust workspace declares version `0.177.3`.

## What the fork carries

The fork is deliberately small. Each feature is one commit on the release tag,
so a rebase can drop a feature by dropping its commit.

1. **Bazel glue and these docs.** Labels, version stamping and schema rules
   that let the monorepo build the fork as an external repository.
2. **Bounded model-capacity retries.** HTTP 429 `server_is_overloaded` and
   `policy_capacity_unavailable` are capacity, not quota; a headerless
   overload backs off exponentially (capped) and does not switch transport.
3. **Native `tool_search` function alias.** Responses Lite advertises the
   native search tool as a namespaced function; the router dispatches it to the
   native handler.
4. **A loaded thread is resumable before its first turn.** `thread/resume`
   materializes the rollout of a loaded thread that has not run a turn yet.
5. **Cross-daemon resume.** `thread/export` packs a thread's whole rollout
   lineage, goal and attachments into one digest-checked archive;
   `thread/import` installs it in another daemon's `CODEX_HOME`, with the same
   thread id. `archiveSource: true` makes the export an exact move: the source
   copy is archived under its writer locks before the bytes are packed. An
   import may land on a daemon that holds an *archived* copy of the same thread
   when that copy's segments are a digest prefix of the archive (a move back);
   a live or divergent copy is refused. A checked-in archive written by the
   previous fork release (`0.172.0`) is imported in a test, so a release that
   cannot read its predecessor's archives fails before it ships.

Everything else the older fork carried (MCP OAuth daemon leasing, thread
settings read, stdio thread binding, the NYM-1200 catalog refresh,
`unloadIfLast`, the bounded drain, display caps, the cross-process ChatGPT
refresh lock and orphaned-listener recovery) was removed or replaced by
upstream configuration.

## Updating upstream

Run `tools/fork/rebase-upstream.sh <rust-vX.Y.Z>` from a clean fork feature
branch. It fetches the release, records a backup branch, and rebases the fork
commits. Resolve conflicts in source; regenerate protocol schemas from the
rebased Rust definitions (`just write-app-server-schema`, or the
`@codex_fork//bazel/schema:stable` bundle in the monorepo). Never restore older generated bundles over upstream's new schemas.

Verify the release is an ancestor with `git merge-base --is-ancestor
<tag> HEAD`. Compile and test through the monorepo's BuildBuddy RBE workflow;
Buildkite qualifies release artifacts. Publish a candidate branch; never force
push the default branch or a shared branch as part of a rebase.

Source publication, monorepo source pins, operator package publication and daemon
activation are distinct steps. The monorepo must pin the published source commit
and archive checksum; its Nix operator package must name a qualified package
built from that same commit. A local rebase does not upgrade a running daemon.
