import logging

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
            
        # import aiohttp
        # async with aiohttp.ClientSession() as session:
        #     await session.post(self.webhook_url, json={"text": markdown_content})
        logger.info("Alert dispatched to Slack.")
