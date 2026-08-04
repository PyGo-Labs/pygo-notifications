"""PyGo notifications — unified notifications (email, SMS, push) with queue.

Zero heavy dependencies — works with Python stdlib or optional async providers.
"""

import asyncio
import json
import os
import smtplib
import uuid
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from typing import Optional, Literal
from dataclasses import dataclass, field
from enum import Enum


class ProviderType(str, Enum):
    EMAIL = "email"
    SMS = "sms"
    PUSH = "push"


class Priority(str, Enum):
    IMMEDIATE = "immediate"
    HIGH = "high"
    NORMAL = "normal"
    LOW = "low"


@dataclass
class Message:
    """Notification message."""
    provider: ProviderType
    to: list[str]
    body: str
    subject: Optional[str] = None
    html: Optional[str] = None
    template: Optional[str] = None
    data: dict = field(default_factory=dict)
    priority: str = Priority.NORMAL.value
    retry: int = 3
    retry_delay: float = 1.0

    def to_dict(self) -> dict:
        return {
            "provider": self.provider.value,
            "to": self.to,
            "subject": self.subject,
            "body": self.body,
            "html": self.html,
            "template": self.template,
            "data": self.data,
            "priority": self.priority,
            "retry": self.retry,
        }


@dataclass
class Result:
    """Delivery result."""
    message_id: str
    status: str  # "sent", "queued", "delivered", "failed"
    provider: str
    error: Optional[str] = None

    def to_dict(self) -> dict:
        return {
            "message_id": self.message_id,
            "status": self.status,
            "provider": self.provider,
            "error": self.error,
        }


class Provider:
    """Base provider interface."""

    type: ProviderType = ProviderType.EMAIL

    def send(self, msg: Message) -> Result:
        raise NotImplementedError


class EmailProvider(Provider):
    """SMTP email provider."""
    type = ProviderType.EMAIL

    def __init__(self, smtp_host: str, smtp_port: int = 587,
                 username: str = "", password: str = "", from_addr: str = ""):
        self.smtp_host = smtp_host
        self.smtp_port = smtp_port
        self.username = username
        self.password = password
        self.from_addr = from_addr

    def send(self, msg: Message) -> Result:
        try:
            msg_id = str(uuid.uuid4())

            for to_addr in msg.to:
                email_msg = MIMEMultipart("alternative")
                email_msg["From"] = self.from_addr
                email_msg["To"] = to_addr
                email_msg["Subject"] = msg.subject or ""

                if msg.html:
                    email_msg.attach(MIMEText(msg.html, "html"))
                else:
                    email_msg.attach(MIMEText(msg.body, "plain"))

                with smtplib.SMTP(self.smtp_host, self.smtp_port) as server:
                    server.starttls()
                    if self.username:
                        server.login(self.username, self.password)
                    server.send_message(email_msg)

            return Result(
                message_id=msg_id,
                status="sent",
                provider="smtp",
            )
        except Exception as e:
            return Result(
                message_id=str(uuid.uuid4()),
                status="failed",
                provider="smtp",
                error=str(e),
            )


class ConsoleProvider(Provider):
    """Console provider for development/testing."""
    type = ProviderType.EMAIL

    def send(self, msg: Message) -> Result:
        print(f"\n[EMAIL] To: {msg.to}")
        print(f"[EMAIL] Subject: {msg.subject}")
        print(f"[EMAIL] Body: {msg.body}")
        if msg.html:
            print(f"[EMAIL] HTML: {msg.html[:200]}...")
        print()

        return Result(
            message_id=str(uuid.uuid4()),
            status="sent",
            provider="console",
        )


class NotificationQueue:
    """Async notification queue with retry logic."""

    def __init__(self, providers: dict = None):
        self.providers = providers or {}
        self._queue: asyncio.Queue = asyncio.Queue(maxsize=1000)
        self._workers: list = []
        self._results: asyncio.Queue = asyncio.Queue()
        self._errors: asyncio.Queue = asyncio.Queue()
        self._running = False

    def register(self, provider_type: ProviderType, provider: Provider) -> None:
        """Register a provider for a notification type."""
        self.providers[provider_type.value] = provider

    async def enqueue(self, msg: Message) -> None:
        """Queue a notification message."""
        if msg.priority == Priority.IMMEDIATE.value:
            # Send immediately
            await self._send(msg)
        else:
            await self._queue.put(msg)

    async def start(self, workers: int = 5) -> None:
        """Start worker processes."""
        self._running = True
        for _ in range(workers):
            worker = asyncio.create_task(self._worker())
            self._workers.append(worker)

    async def _worker(self) -> None:
        """Worker process that sends queued messages."""
        while self._running:
            try:
                msg = await asyncio.wait_for(self._queue.get(), timeout=1.0)
                await self._send_with_retry(msg)
                self._queue.task_done()
            except asyncio.TimeoutError:
                continue
            except Exception as e:
                await self._errors.put(e)

    async def _send_with_retry(self, msg: Message) -> Result:
        """Send with retry logic."""
        last_error = None

        for attempt in range(msg.retry):
            provider = self.providers.get(msg.provider.value)
            if not provider:
                await self._errors.put(f"No provider for type: {msg.provider.value}")
                return Result(
                    message_id=str(uuid.uuid4()),
                    status="failed",
                    provider=msg.provider.value,
                    error="No provider configured",
                )

            # Run sync provider in executor
            loop = asyncio.get_event_loop()
            result = await loop.run_in_executor(None, provider.send, msg)

            if result.status == "sent":
                await self._results.put(result)
                return result

            last_error = result.error

            if attempt < msg.retry - 1:
                await asyncio.sleep(msg.retry_delay)

        await self._errors.put(last_error or "Unknown error")
        return Result(
            message_id=str(uuid.uuid4()),
            status="failed",
            provider=msg.provider.value,
            error=last_error or "Unknown error after retries",
        )

    async def _send(self, msg: Message) -> Result:
        """Send immediately without queueing."""
        provider = self.providers.get(msg.provider.value)
        if not provider:
            raise ValueError(f"No provider for type: {msg.provider.value}")

        loop = asyncio.get_event_loop()
        return await loop.run_in_executor(None, provider.send, msg)

    async def stop(self) -> None:
        """Stop worker processes."""
        self._running = False
        for worker in self._workers:
            worker.cancel()
        await asyncio.gather(*self._workers, return_exceptions=True)

    @property
    async def results(self) -> asyncio.Queue:
        """Results queue."""
        return self._results

    @property
    async def errors(self) -> asyncio.Queue:
        """Errors queue."""
        return self._errors


class TemplateEngine:
    """Simple template engine for notification templates."""

    @staticmethod
    def render(template: str, data: dict) -> str:
        """Render a template string with data (Python str.format compatible)."""
        try:
            return template.format(**data)
        except KeyError as e:
            return template.replace("{", "{{").replace("}", "}}").format(**data)


class NotificationManager:
    """Main notification service for PyGo Framework."""

    def __init__(self):
        self.providers: dict[str, Provider] = {}
        self._queue: Optional[NotificationQueue] = None
        self._default_provider: dict[str, Provider] = {}

    def register(self, provider: Provider) -> None:
        """Register a notification provider."""
        ptype = provider.type.value
        self.providers[ptype] = provider
        self._default_provider[ptype] = provider

    def set_queue(self, queue: NotificationQueue) -> None:
        """Set the queue backend."""
        self._queue = queue
        for ptype, provider in self.providers.items():
            queue.register(ProviderType(ptype), provider)

    async def send(self, msg: Message) -> Result:
        """Send a notification."""
        msg.created_at = asyncio.get_event_loop().time()

        if self._queue is not None and msg.priority != Priority.IMMEDIATE.value:
            await self._queue.enqueue(msg)
            return Result(
                message_id=str(uuid.uuid4()),
                status="queued",
                provider=msg.provider.value,
            )

        provider = self._default_provider.get(msg.provider.value)
        if not provider:
            raise ValueError(f"No provider for type: {msg.provider.value}")

        loop = asyncio.get_event_loop()
        return await loop.run_in_executor(None, provider.send, msg)

    @property
    def results(self) -> asyncio.Queue:
        if self._queue:
            return self._queue._results
        raise RuntimeError("No queue configured")

    @property
    def errors(self) -> asyncio.Queue:
        if self._queue:
            return self._queue._errors
        raise RuntimeError("No queue configured")


# Global instance
_default_manager: Optional[NotificationManager] = None


def init_notifications() -> NotificationManager:
    """Initialize the global notification manager."""
    global _default_manager
    _default_manager = NotificationManager()
    return _default_manager


def get_notifications() -> NotificationManager:
    """Get the global notification manager."""
    global _default_manager
    if _default_manager is None:
        _default_manager = NotificationManager()
    return _default_manager


# Convenience functions
async def send_email(
    to: list[str],
    subject: Optional[str] = None,
    body: Optional[str] = None,
    html: Optional[str] = None,
    template: Optional[str] = None,
    priority: str = Priority.NORMAL.value,
) -> Result:
    """Send an email notification."""
    msg = Message(
        provider=ProviderType.EMAIL,
        to=to,
        subject=subject,
        body=body or "",
        html=html,
        template=template,
        priority=priority,
    )
    return await get_notifications().send(msg)


async def send_sms(
    to: list[str],
    body: str,
    priority: str = Priority.NORMAL.value,
) -> Result:
    """Send an SMS notification."""
    msg = Message(
        provider=ProviderType.SMS,
        to=to,
        body=body,
        priority=priority,
    )
    return await get_notifications().send(msg)


async def send_push(
    to: list[str],
    title: str,
    body: str,
    data: Optional[dict] = None,
    priority: str = Priority.NORMAL.value,
) -> Result:
    """Send a push notification."""
    msg = Message(
        provider=ProviderType.PUSH,
        to=to,
        subject=title,
        body=body,
        data=data or {},
        priority=priority,
    )
    return await get_notifications().send(msg)
