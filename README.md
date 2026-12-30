<div align="center">
  <img alt="project's banner" src="https://raw.githubusercontent.com/N-Zik-Group/N-Zik/main/assets/design/ic_banner2.png" width="1080" />

  <h1>DiscordRPC-Android</h1>
  <p>
    A standalone Discord Rich Presence (RPC) client for Android, built in Kotlin.
    Used as a Gradle module in <a href="https://github.com/N-Zik-Group/N-Zik">N-Zik</a>.
  </p>
  <p>
    <strong>Note:</strong> This project is a fork of the Discord RPC implementation
    originally created by <a href="https://github.com/MetrolistGroup/Metrolist">MetroList</a>.
  </p>
</div>

<br>

<div align="center">
  
  <p align="center">
    <a href="build.gradle.kts"><img src="https://raw.githubusercontent.com/N-Zik-Group/N-Zik/main/assets/stats/badges/discordrpc-min.svg" alt="Minimum Android version and API for this library" /></a>
    <a href="build.gradle.kts"><img src="https://raw.githubusercontent.com/N-Zik-Group/N-Zik/main/assets/stats/badges/discordrpc-compile.svg" alt="Android SDK used to compile this library" /></a>
    <a href="build.gradle.kts"><img src="https://raw.githubusercontent.com/N-Zik-Group/N-Zik/main/assets/stats/badges/discordrpc-max.svg" alt="Declared maximum Android API for this library" /></a>
    <a href="build.gradle.kts"><img src="https://raw.githubusercontent.com/N-Zik-Group/N-Zik/main/assets/stats/badges/discordrpc-stack.svg" alt="Library development stack" /></a>
  </p>

  [![License: GPL v3](https://img.shields.io/github/license/N-Zik-Group/DiscordRPC?style=flat&color=blue)](https://www.gnu.org/licenses/gpl-3.0)
  [![CodeFactor](https://img.shields.io/codefactor/grade/github/N-Zik-Group/DiscordRPC?style=flat&label=CodeFactor)](https://www.codefactor.io/repository/github/n-zik-group/discordrpc)
[![GitHub Code Quality](https://github.com/N-Zik-Group/DiscordRPC/actions/workflows/github-code-quality/codeql/badge.svg)](https://github.com/N-Zik-Group/DiscordRPC/actions/workflows/github-code-quality/codeql)
  
</div>

<div align="center">

## 📚 Wiki

[![Ask DeepWiki](https://img.shields.io/badge/Ask-DeepWiki-8d5cff?style=flat)](https://deepwiki.com/N-Zik-Group/DiscordRPC)

<br>

## 🌍 Community

Join the N-Zik Discord:

<a href="https://discord.gg/bneHC7QRje">
  <img src="https://discord.com/api/guilds/1345079801324634193/widget.png?style=banner2" alt="Discord Server">
</a>

<br>

</div>

# 🎧 Features

- Connects to Discord's Gateway via WebSockets
- Handles Rich Presence (Activity) updates
- Built with Kotlin and Ktor

# 📜 Integration

Update existing imports to use the `app.n_zik.android.discordrpc` namespace. Keep `DiscordRpc` at the root. Import connection types from `connection`, the WebSocket from `gateway`, asset helpers from `artwork`, and account and client types from `account` and `client`. Entities are grouped under `entities.activity`, `entities.protocol` and `entities.session`.

N-Zik includes this library as `:discordrpc`. When adding it to a different Android app, register the checkout in the host's `settings.gradle.kts`. Adjust the directory if your checkout lives elsewhere.

```kotlin
include(":discordrpc")
project(":discordrpc").projectDir = file("modules/discordrpc")
```

In the app's `build.gradle.kts`, add the project dependency.

```kotlin
dependencies {
    implementation(project(":discordrpc"))
}
```

The host build supplies plugin versions and the `libs` catalog. Compare its aliases with [the library catalog](gradle/libs.versions.toml) and [module build file](build.gradle.kts) before syncing. The module build file defines the Java target, compile SDK and minimum Android API.

## Verify the integration

Run the first command from the standalone library checkout or the second from the N-Zik root. On Windows, replace `./gradlew` with `gradlew.bat`.

```sh
# Standalone
./gradlew testDebugUnitTest

# N-Zik
./gradlew :discordrpc:testDebugUnitTest
```

[GatewayWebSocketMaxAttemptsTest.kt](src/test/kotlin/app/n_zik/android/discordrpc/gateway/reconnect/GatewayWebSocketMaxAttemptsTest.kt) checks that automatic retries stop at the configured limit. Run the tests with their synthetic inputs. No personal Discord token is needed.

# 🤝 Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for setup, verification and pull requests.

# 👀 Status

[![N-Zik Roadmap](https://github.com/N-Zik-Group/DiscordRPC/actions/workflows/mobile-roadmap.yml/badge.svg)](https://github.com/N-Zik-Group/DiscordRPC/actions/workflows/mobile-roadmap.yml)

[![Roadmap Reconciliation](https://github.com/N-Zik-Group/DiscordRPC/actions/workflows/roadmap-reconcile.yml/badge.svg)](https://github.com/N-Zik-Group/DiscordRPC/actions/workflows/roadmap-reconcile.yml)

[N-Zik roadmap](https://github.com/orgs/N-Zik-Group/projects/1)

[![Refresh contributor grids](https://github.com/N-Zik-Group/DiscordRPC/actions/workflows/readme-contributors.yml/badge.svg)](https://github.com/N-Zik-Group/DiscordRPC/actions/workflows/readme-contributors.yml)

[![CodeQL](https://github.com/N-Zik-Group/DiscordRPC/actions/workflows/codeql.yml/badge.svg)](https://github.com/N-Zik-Group/DiscordRPC/actions/workflows/codeql.yml)  
[![Code Coverage Agent](https://github.com/N-Zik-Group/DiscordRPC/actions/workflows/code-coverage-agent/code-coverage-agent/badge.svg)](https://github.com/N-Zik-Group/DiscordRPC/actions/workflows/code-coverage-agent/code-coverage-agent)  
[![Automatic Dependency Submission](https://github.com/N-Zik-Group/DiscordRPC/actions/workflows/dependency-graph/auto-submission/badge.svg)](https://github.com/N-Zik-Group/DiscordRPC/actions/workflows/dependency-graph/auto-submission)  

# 👥 Contributors

<!-- project-contributors:start -->
<p align="center">
<a href="https://github.com/NEVARLeVrai"><img src="https://avatars.githubusercontent.com/u/63956787?v=4" width="54" height="54" alt="NEVARLeVrai" title="NEVARLeVrai" /></a>
</p>
<!-- project-contributors:end -->

# 🎖️ Credits

See the [N-Zik credits](https://github.com/N-Zik-Group/N-Zik/blob/main/ComposeN-Zik/src/androidMain/res/raw/credits.md#android-extension-modules).

Made with ❤️ by the N-Zik Group community · Project license: GPLv3 - see [LICENSE](LICENSE)
