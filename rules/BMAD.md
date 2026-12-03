# BMad technical reference - DiscordRPC

## Workspace and installation

- Inside the shared N-Zik workspace, resolve the shared `_bmad/` and skills from the workspace. Keep Git and verification commands in the repository that owns the change. For an integrated Android library, follow the N-Zik Mobile build instructions in [BUILD.md](BUILD.md).
- Resolve `{project-root}` from the active checkout as the installed skill specifies. Check its linked-worktree fallback when working outside the main tree.
- In a standalone clone, repository rules and builds are usable by themselves. If you choose to use BMad, discover the installed `bmad` skill and follow its status and setup flow for that clone or its own enclosing workspace. BMad runtime files and skills are separate from these rule files.

## Skill activation and configuration

- For a task started in this repository, use the Mobile-style sequence locally: understand and scope the request, plan, implement, review, verify, then report and follow local approval rules. Use the available local BMad skill when requested or applicable.
- For a task already led by another repository in the shared N-Zik workspace, keep its existing BMad workflow. Read and apply this repository's local rules for any affected files and report local verification in that same workflow.

- Read the complete installed `SKILL.md` before using its documented entry point. Use `bmad` for setup and routing and `bmad-build` for implementation when appropriate. Keep the owning repository's checks and approvals in force.
- Resolve output and overrides through the current installed configuration. Put shared overrides in `_bmad/custom/config.toml` and personal overrides in `_bmad/custom/config.user.toml`. Use supported tools for configuration and recovery. See [BMAD-TOOLS.md](BMAD-TOOLS.md) and [RECOVERY.md](RECOVERY.md).

## Verification

Verify changed gateway or reconnect behavior with the existing tests. In the Mobile workspace, check compatibility for the public API consumed by the app.
