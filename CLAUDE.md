# Arcstream CDP

Real-time Customer Data Platform reference architecture. Leptos (Rust) dashboard with SSR + WASM hydration.

## Design System
Always read DESIGN.md before making any visual or UI decisions.
All font choices, colors, spacing, and aesthetic direction are defined there.
Do not deviate without explicit user approval.
In QA mode, flag any code that doesn't match DESIGN.md.

## Stack
Kascada topics, Koral SQL jobs (`deploy/koral`), FlareDB, a Rust GraphQL query API and the dashboard. See AGENTS.md.
