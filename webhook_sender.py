import asyncio
import requests
from datetime import datetime

class WebhookSender:
    def __init__(self, webhook_url):
        self.webhook_url = webhook_url
        self.transcripts_buffer = []
        self.is_running = False
        self.session_uuid = None

    def set_uuid(self, uuid):
        self.session_uuid = uuid

    def add_transcript(self, transcript):
        """Add a transcript to the buffer"""
        if transcript.strip():
            self.transcripts_buffer.append({
                "timestamp": datetime.now().isoformat(),
                "transcript": transcript.strip()
            })

    async def send_webhook(self):
        """Send webhook with collected transcripts"""
        if not self.transcripts_buffer:
            return

        payload = {
            "timestamp": datetime.now().isoformat(),
            "transcripts": self.transcripts_buffer.copy(),
            "total_transcripts": len(self.transcripts_buffer),
            "uuid": self.session_uuid
        }

        try:
            response = requests.post(
                self.webhook_url,
                headers={"Content-Type": "application/json"},
                json=payload,
                timeout=10
            )
            print(f"🟢 Webhook sent successfully: {response.status_code}")
            self.transcripts_buffer.clear()
        except Exception as e:
            print(f"🔴 Failed to send webhook: {e}")

    async def start_periodic_sending(self):
        """Start sending webhooks every minute"""
        self.is_running = True
        while self.is_running:
            await asyncio.sleep(60)
            await self.send_webhook()

    def stop(self):
        """Stop the periodic sending"""
        self.is_running = False
