# Triage patterns

Learned skip patterns for review findings on this repository (see the
`fleet-review` method). A finding that matches a pattern below is dismissed
with a pointer to the pattern; a finding that falls outside a pattern's
scope is triaged normally.

## Old-binary watcher across a node crash or restart (I8/I9)

**Matches:** a finding that an older `panewire` watcher, one that ignores
`job.hub_close_intent` or does not hold the v3 watcher lock, can run for a job
with an open hub-close intent after the node crashes or restarts (the kernel
lock on `.panewire-watch.lock` is released), and so re-prompt or end the job
during a close. PR #662 (hk 4632) round 7 lists 16 such outside-diff ids.

**Disposition: dismiss**, only when the finding assumes, without evidence, that
an older binary runs after the close-ops barrier on that host.

- **Precondition.** No older binary executes on a host after the close-ops
  barrier. This is the design decision recorded as the panewire-design
  verdict on consult 4632-4b1a6a8e
  (https://github.com/mgh3326/panewire/pull/662#issuecomment-6938699662).
  A crash-surviving on-disk fence cannot exclude an older binary, because
  that binary reads no such fence.
- **Reachable.** The hub issues `pane.close_op` (`hub_pool_action.go`), so an
  open intent is a normal state. The precondition above is what excludes the
  older binary, not the absence of an issuer.
- **Bounded.** If the precondition is broken anyway, settlement keeps another
  terminal record ("kept") and never writes over one.

**Triage normally when:** the host has no recorded barrier
(`jobs/.close-ops-enabled`); the finding shows that an older binary did run
after the barrier (the marker records one process scan, so it can be present
then); or it shows a violation that needs no older binary after the barrier.
