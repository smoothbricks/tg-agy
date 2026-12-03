# Contributor guide

This repository owns the Antigravity ACP adapter. tg-cli owns Telegram credentials, delivery, admission, retries, questions and consent. Keep all Telegram operations on the core extension protocol; do not add a direct sender, token store or provider outbox.

The canonical protocol is pinned in schemas/. Generate its TypeScript bindings with npm run sync-protocol; never maintain a second handwritten wire contract. Preserve the exact generation, request and event identity across lifecycle handling. Submitted responses do not prove native consumption.

Use Node 22 or newer for build and runtime, and Bun 1.4.4 for tests. npm ci installs the locked development dependencies. npm run build and npm run typecheck are the build gates. Run full suites only in hosted CI; local checks must be bounded to the affected test or interface. Keep native authentication and existing user sessions untouched during tests.

Changes go through an isolated branch, read-only review and actual CI. Test the produced archive using npm run pack:check before release. Publish only the adapter, generated distribution, plugin, pinned schema, documentation and license. Never include local configuration, credentials, chat content or unrelated repository history.

User-facing guides must link to a real published archive and describe remaining native compatibility limits accurately. Do not claim registry availability, native answer consumption or a live authenticated smoke without the corresponding evidence.
