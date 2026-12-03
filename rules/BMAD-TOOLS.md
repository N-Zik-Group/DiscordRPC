# BMad coding environments - DiscordRPC

- Identify the active coding tool and discover skills through its actual catalog. The N-Zik workspace provides shared skills under `.agents/skills/`.
- OpenCode reads the repository's `opencode.json`, which loads `AGENTS.md` and `rules/*.md`. For Codex and Antigravity, inspect the active tool's skill discovery and permissions before relying on an integration.
- Keep model and capability preferences scoped to the active tool in `[core.models.<harness>]` and `[core.capabilities.<harness>]`. Use the models and tools that the current environment exposes.
- Inside the shared N-Zik workspace, reuse the shared setup when changing coding tools or repositories. In a standalone clone, use the active tool's available setup as described in [BMAD.md](BMAD.md).
