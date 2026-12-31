# Chat Guard — local demo

An anonymized adaptation of an event chat moderation prototype. Python standard-library HTTP server, SQLite, role-based review, bounded optional local-model classification, and synthetic chat. No real event messages, participant records, or SDK are distributed. No automated punishment. Live meeting mode is disabled in this public edition.

## Run

Python 3.11+; no packages required for rule-based demonstration.

```sh
python server.py --no-browser
```
Open http://127.0.0.1:8765 and use the generated key in data/demo-admin-key.txt. Click 시연 채팅 생성. Local Ollama integration is optional and not required for tests.

## Tests

```sh
python -m unittest -v test_guard test_ai test_scheduler
```

This is a portfolio demonstration, not production moderation or an endorsement of keyword-only decisions. Original organization, live credentials, and historical results are excluded.
