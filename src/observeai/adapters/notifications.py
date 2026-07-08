import logging
import aiohttp

logger = logging.getLogger(__name__)

class SlackNotificationAdapter:
    def __init__(self, webhook_url: str = None):
        self.webhook_url = webhook_url
        
    async def send_alert(self, markdown_content: str):
        if not self.webhook_url:
            logger.warning("No Slack webhook configured. Printing to console instead.")
            print("\n" + "="*40)
            print(markdown_content)
            print("="*40 + "\n")
            return
            
        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(
                    self.webhook_url, json={"text": markdown_content}
                ) as resp:
                    if resp.status != 200:
                        body = await resp.text()
                        logger.error(
                            "Slack webhook returned HTTP %s: %s", resp.status, body
                        )
                    else:
                        logger.info("Alert dispatched to Slack.")
        except Exception as e:
            logger.error("Failed to send Slack alert: %s", e, exc_info=True)
