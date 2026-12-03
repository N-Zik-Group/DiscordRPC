# DiscordRPC

Kotlin Android library for Discord Rich Presence.

Read all files in `rules/`, [CONTRIBUTING.md](CONTRIBUTING.md), and any more specific instructions before working here. Match the user's language in conversation and use English for repository documentation and commits.

- [Code and compatibility](rules/CODE.md)
- [Build and verification](rules/BUILD.md)
- [Contribution workflow](rules/WORKFLOW.md)
- [BMad setup](rules/BMAD.md) and [coding environments](rules/BMAD-TOOLS.md)
- [Security](rules/SECURITY.md) and [recovery](rules/RECOVERY.md)

When the enclosing N-Zik Mobile checkout lists `modules/discordrpc` in its `.gitmodules`, including in a linked worktree, read `../../AGENTS.md` and all `../../rules/*.md` as the mobile integration policy. The mobile app is the source of truth for integration and acceptance. Use this module's own rules and build files for its implementation and standalone usage.

In a standalone checkout, use this repository's build, documentation and contribution process. BMad is optional there. When integrated into the N-Zik workspace, use its shared BMad configuration for work that requires its workflow.
