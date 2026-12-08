# Mutation recovery explainer

Open `index.html` directly in a browser. It is a standalone website with inline
CSS and JavaScript; no installation, build, CDN, or server is required. Source
links require an internet connection. The article also works without JavaScript;
the threshold explorer requires JavaScript.

For a local preview from the repository root:

```sh
python3 -m http.server 8765 --bind 127.0.0.1
```

Visit <http://127.0.0.1:8765/docs/mutation-recovery/>.

This explainer describes the proposal in
[PR #240](https://github.com/convex/workpool/pull/240), pinned to implementation
commit `14a510a`. It does not imply the feature has shipped. The documentation
comparison was researched on December 8, 2026.

The explorer models one pending scheduler entry with valid work and attempt
state. Its rule is `fnType === "mutation" && pendingMinutes >= 10 + lagMinutes`.
The pool-size slider illustrates occupied capacity, not throughput. None of the
example values are production telemetry or a probability estimate.

When updating this page, verify the threshold, attempt guards, cancellation
behavior, and requeue ordering against `src/component/recovery.ts` and
`src/component/loop.ts`. Keep observed evidence distinct from recommendations.
