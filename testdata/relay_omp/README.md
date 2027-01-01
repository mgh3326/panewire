# omp relay screens (hk 5413)

Captured from a private herdr server (its own HOME and socket, never a fleet
session) running omp 18.14.2 with no model signed in. The setup wizard was
skipped with Escape, and the composer was then typed into and submitted. Host
and user paths are replaced with `<HOME>` and `<PATH>`.

| File | What it shows |
|---|---|
| `idle-empty-visible.txt` | `agent read --source visible`, idle, empty composer (the bottom row is a bare `╰─`) |
| `typed-unsent-visible.txt` | the marker typed with no Enter; the composer row is `╰─ <marker>` |
| `typed-unsent-unwrapped.txt` | `--source recent-unwrapped` of the same screen; the composer row is still the last row |
| `typed-unsent-ansi.txt` | `pane read --format ansi` of the same screen; the composer text draws in its own colour |
| `submitted-visible.txt` | the marker submitted: echoed above the composer, which is empty; an error row, and the status stays idle |
| `submitted-unwrapped.txt` | `--source recent-unwrapped` of the submitted screen |
| `long-typed-unsent-visible.txt` | a 568-character relay-length directive typed and unsent: the composer wraps onto continuation rows, each indented three spaces, and only the first row has the corner glyph |
| `long-typed-unsent-unwrapped.txt` | `--source recent-unwrapped` of the same screen |
| `long-submitted-visible.txt` | the same directive submitted: echoed above the composer, which is empty |
| `long-submitted-unwrapped.txt` | `--source recent-unwrapped` of the submitted screen |

The long captures typed the nonce `[r5413L1]` with an uppercase L. The relay's
nonce pattern accepts only lowercase, so `relay_omp_wrap_5413_test.go` maps it
to `[r5413l1]` before testing.

Read the composer as the last non-blank row. The relay's transcript is the rows
above it, so a typed row never reads as an echo.

## omp 19.9.1 (hk 12359)

Captured from the same kind of private herdr server running omp 19.9.1. That
version does not submit without a model (`Error: No model selected.`, and the
text stays in the composer), so a stub OpenAI-compatible endpoint on localhost
stood in for one. Next-message predictions were off, and herdr's omp
integration was installed in the private HOME. Each name below is a pair,
`19.9.1-<name>-visible.txt` and `19.9.1-<name>-unwrapped.txt`.

| Name | What it shows |
|---|---|
| `idle-empty` | idle, empty composer with the `⇧⇥ to change thinking effort` hint |
| `idle-agents-hint-one`, `idle-agents-hint-two` | idle, empty composer with the `←← to see N running agent(s)` hint |
| `working-agents-hint-one` | the agents hint while the turn still runs |
| `typed-unsent`, `long-typed-unsent`, `wrapped-typed-unsent` | text typed with no Enter |
| `typed-unsent-ghost` | typed, unsent, with the dim word completion after the cursor (`finding` drawn `findings`) |
| `after-return-1`, `after-return-long-1` | right after `agent prompt` returned: the text is still drawn in the composer |
| `after-return-3`, `after-return-long-3` | a moment later: echoed above an empty composer |
| `after-return-ghost-1`, `after-return-ghost-3` | the same two moments when the text had a word completion (`requ` drawn `request`) |
| `submitted`, `long-submitted`, `batch-submitted` | submitted to an idle pane: one message, a long one, a batch of two |
| `working-empty` | a turn running (spinner and elapsed time in the status row), composer empty |
| `working-steering-batch` | a batch of two sent into the turn: one cut line, so only the first member's nonce is on screen |
| `working-steering-first`, `working-steering-second` | the same two rows sent one by one: a line each, every nonce on screen |
| `ask-open` | an ask dialog open; the composer row is a bare `╰─` |
