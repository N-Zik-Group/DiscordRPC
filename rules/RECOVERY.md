# Error recovery - DiscordRPC

- On verification failure, capture the failing command and relevant error, then check the owning checkout and prerequisites in [BUILD.md](BUILD.md). Use the same command after fixing the cause.
- For a BMad discovery or render failure, confirm the active checkout and the skill's expected workspace root. Diagnose through the installed `bmad` skill's status and setup flow. Preserve personal overrides and existing artifacts.
- Inspect Git state before recovery and preserve unrelated changes. Follow the owning repository's workflow for commit and rollback decisions.
