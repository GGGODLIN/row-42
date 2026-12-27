# Fly.io Hack-mas 2026 — Contest Rules & Guardrails

- **Event**: Fly.io Hack-mas 2026 (`https://fly.io/hackmas/`)
- **Track**: Track A (personal agent on Fly.io Sprite + Sprites Connector)
- **Window**: 2026-12-26 00:00 UTC+8 – 2027-01-02 15:59 UTC+8 (2027-01-01 23:59 PST)
- **Judging & Results**: Daily announcements 2027-01-04 to 2027-01-07 via email

## Scoring & Prize Structure
- **Grand Prize**: $2,500 cash
- **Second Place**: $1,500 cash
- **Ugliest Sweater Award**: $1,000 cash (most gloriously tacky agent: interface, design, or concept)
- **Partner Prizes** (eligible when agent meaningfully uses that partner's connector):
  - **Box**: $1,500 cash
  - **Pinecone**: Apple AirPods Pro 3
  - **WorkOS**: M5Stack StopWatch
  - **Deepgram**: Deepgram Startup Program admission
- **Entry cap**: 1 entry per developer. Must be built during Hack-mas (2026-12-26 to 2027-01-01 PST).

## Hard Rules & Deliverables
1. Runs on a **Fly.io Sprite** (Sprites 2) with a **public demo URL** (`fly sprites config update ... --url-auth public`).
2. Uses **at least one Sprites Connector** (`http://sprite.internal/v1/gateway/<provider>/<connection_id>/<path>`); **ZERO raw API keys or OAuth tokens stored inside the Sprite or repo**.
3. **Public GitHub repo** (`GGGODLIN/<slug>`) with clear README and OSI license; zero `.scratch/` files, zero secrets, zero local paths.
4. **Public social post** on X, Bluesky, LinkedIn, or Reddit with a short demo tagging `@flydotio`.
5. **Google Form submission** (`https://docs.google.com/forms/d/e/1FAIpQLSfyfa0GMCBakU0rt54H54aFKYaVroS7R0yL96fNtbItREuRxg/viewform`) before 2027-01-02 15:59 UTC+8.
6. **Budget Guard**: Stay strictly inside Fly.io Free plan cardless $1 welcome credit (or user-approved limit); max 3 Sprites total on Free plan; keep auto-sleep enabled (default 30s idle). Never upgrade to paid Developer plan without explicit user approval.
7. **AI policy**: Any AI tools allowed.
8. **Acceptance**: Must pass `pre-submit-hygiene.py`, outsider three questions (`eval-judge`), and independent `task-verifier` before any public publish/submission.
