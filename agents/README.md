# Delegation agent definitions

The relay shells forward a curated command to the named backend. Native Claude
implementers own the worktree and change in their brief; the lead inspects and
integrates their result.

There is one native implementer per stable Claude seat on the routed
`implement` profile: Opus at low, medium, high and xhigh, and Fable at medium
and high. `implement-opus-low` is the standing Claude implementation route.
`implement-opus-medium`, `implement-opus-high` and `implement-opus-xhigh` are
the tiers a lead picks when a slice needs more: high for the lead's judgment,
xhigh for hard reasoning, medium between low and high.
`implement-fable-medium` and `implement-fable-high` run the same brief on
Fable. Each requires the same named acceptance probes and lead inspection. No
definition runs at max, which the roster prohibits.

Generate a native definition through the roster, then review and adopt its file:

```sh
agent-routing emit claude-agents --profile implement --variant opus-low \
  --output-dir ./claude-agent-bundle
```

Routing's consumer lint enrolls emitted native definitions and compares their
whole content with the roster template. Edit the routing template or route,
then regenerate; hand-edited definitions fail lint. Harness deployment owns
linking definitions and starting a session that loads them.

Chat On Steroids workers are separate browser-managed ChatGPT conversations,
not native Claude implementer definitions or `run --backend` processes. For
optional delegation through its installed CLI, read
`skills/cos-bridge/SKILL.md` and use `agent-delegate cos`.
