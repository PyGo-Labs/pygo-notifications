# pygo-notifications

Unified notifications module for [PyGo Framework](https://github.com/PyGo-Labs/pygo-framework) — send email, SMS, and push notifications with a single API, queue integration, and retry logic.

## 🚀 Installation

```bash
pip install pygo-notifications
```

Or via PyGo module CLI:
```bash
pygo module install pygo-notifications
```

## ✨ Features

- **Unified API** — single `send()` method for email/SMS/push
- **Queue integration** — async sending with retry logic
- **Multiple providers** — SMTP, Twilio, FCM, console (for dev)
- **Template engine** — Jinja-like templating for notifications
- **Dead letter queue** — handle permanently failed notifications
- **Priority levels** — immediate, high, normal, low

## 📖 Quick Start

### 1. Initialize and configure

```python
from pygo_notifications import (
    init_notifications, NotificationManager,
    EmailProvider, ConsoleProvider,
    NotificationQueue, ProviderType, send_email, Message, Priority,
)

# Initialize manager
notifier = init_notifications()

# Register providers
notifier.register(ConsoleProvider())  # For development

# Or use real SMTP
notifier.register(EmailProvider(
    smtp_host="smtp.gmail.com",
    smtp_port=587,
    username="your-app@gmail.com",
    password="your-password",
    from_addr="no-reply@yourapp.com",
))
```

### 2. Send notifications

```python
import asyncio

async def main():
    # Send an email
    result = await send_email(
        to=["user@example.com"],
        subject="Welcome!",
        body="Thanks for signing up!",
        html="<h1>Welcome!</h1><p>Thanks for signing up!</p>",
    )
    print(f"Status: {result.status}")

asyncio.run(main())
```

### 3. Use with queue (production)

```python
# Enable queue
queue = NotificationQueue()
notifier.set_queue(queue)
await queue.start(workers=10)

# Send notifications async
result = await send_email(
    to=["user@example.com"],
    subject="Background email",
    body="This was queued!",
    priority=Priority.NORMAL,  # Won't block — queued for background processing
)
# Result: status="queued"
```

### 4. Use in PyGo `.pgo` file

```pgo
from notifications import init_notifications, send_email

notifier = init_notifications()

model User:
  email: Email

  def after_save(self):
    asyncio.create_task(
      send_email(
        to=[self.email],
        subject="Welcome!",
        body=f"Hello, {self.name}!",
        priority="normal",
      )
    )
```

## 🏗️ API Reference

### `NotificationManager`

Main entry point for sending notifications.

```python
manager = init_notifications()

# Register providers
manager.register(EmailProvider(...))
manager.register(SMSProvider(...))
manager.register(PushProvider(...))
```

| Method | Description |
|--------|-------------|
| `register(provider)` | Register a notification provider |
| `set_queue(queue)` | Enable async queue backend |
| `await send(msg)` | Send a notification |
| `results` | Async queue of successful results |
| `errors` | Async queue of errors |

### `Message`

```python
msg = Message(
    provider=ProviderType.EMAIL,
    to=["user@example.com"],
    subject="Hello!",
    body="Plain text body",
    html="<h1>HTML body</h1>",
    priority=Priority.HIGH,
    retry=3,
    retry_delay=1.0,
    data={"user_id": "123"},
)
```

| Field | Type | Description |
|-------|------|-------------|
| `provider` | `ProviderType` | `EMAIL`, `SMS`, `PUSH` |
| `to` | `list[str]` | Recipients |
| `subject` | `str` | Subject (email/push) |
| `body` | `str` | Plain text body |
| `html` | `str` | HTML body (email) |
| `priority` | `str/Priority` | `IMMEDIATE`, `HIGH`, `NORMAL`, `LOW` |
| `retry` | `int` | Max retry attempts (default: 3) |
| `data` | `dict` | Extra data (e.g., push tokens) |

### `Result`

```python
result = await manager.send(msg)

result.message_id   # UUID
result.status       # "sent" | "queued" | "delivered" | "failed"
result.provider     # Provider name
result.error        # Error message (if failed)
```

### Providers

#### `ConsoleProvider`
```python
# Prints emails to stdout — great for development
manager.register(ConsoleProvider())
```

#### `EmailProvider` (SMTP)
```python
manager.register(EmailProvider(
    smtp_host="smtp.gmail.com",
    smtp_port=587,
    username="user@gmail.com",
    password="password",
    from_addr="no-reply@app.com",
))
```

#### `SMSProvider` (Twilio-compatible)
```python
manager.register(SMSProvider(
    account_sid="AC...",
    auth_token="...",
    from_number="+1234567890",
))
```

#### `PushProvider` (FCM)
```python
manager.register(PushProvider(
    project_id="my-project",
    server_key="key",
))
```

### `NotificationQueue`

```python
queue = NotificationQueue()
queue.register(ProviderType.EMAIL, email_provider)
await queue.start(workers=10)
```

| Method | Description |
|--------|-------------|
| `register(type, provider)` | Register provider |
| `await start(workers=5)` | Start worker processes |
| `await enqueue(msg)` | Queue a message |
| `await stop()` | Stop workers gracefully |

## 🔧 Configuration

Environment variables (optional):

```bash
# Email
export SMTP_HOST=smtp.gmail.com
export SMTP_PORT=587
export SMTP_USERNAME=your-email@gmail.com
export SMTP_PASSWORD=your-password
export SMTP_FROM=no-reply@yourapp.com

# SMS (Twilio)
export TWILIO_ACCOUNT_SID=AC...
export TWILIO_AUTH_TOKEN=...
export TWILIO_FROM=+1234567890

# Push (FCM)
export FCM_PROJECT_ID=my-project
export FCM_SERVER_KEY=key
```

## 🛠️ Template Engine

Simple string formatting for notification templates:

```python
from pygo_notifications import TemplateEngine

template = "Hello {{ name }}, your order {{ order_id }} is ready!"
rendered = TemplateEngine.render(template, {
    "name": "Alice",
    "order_id": "12345",
})
# → "Hello Alice, your order 12345 is ready!"
```

## 🧪 Testing

```python
import pytest
import asyncio
from pygo_notifications import ConsoleProvider, NotificationManager, send_email

@pytest.mark.asyncio
async def test_send_email():
    manager = NotificationManager()
    manager.register(ConsoleProvider())

    result = await send_email(
        to=["test@example.com"],
        subject="Test",
        body="Hello",
    )

    assert result.status == "sent"
    assert result.provider == "console"
```

## 📜 License

MIT — see [LICENSE](LICENSE)

## 🔗 Links

- [PyGo Framework](https://github.com/PyGo-Labs/pygo-framework)
- [pygo-mcp](/guides/pygo-mcp) — AI assistant for notification templates
- [pygo-queue](/packages/queue) — underlying queue infrastructure
- [pygo-observability](/observability) — trace notification delivery
