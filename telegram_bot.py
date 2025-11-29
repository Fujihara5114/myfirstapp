import telebot
import io

# Configuration (Replace with your actual Token and Group ID)
# Using the token/ID from your uploaded files as defaults
TOKEN = '8083782356:AAFjLq1ZLI2S51eYLHZibDoVylVpZ-K7B5I' 
GROUP_ID = '-4835091184'

class TelegramNotifier:
    def __init__(self, token=TOKEN, group_id=GROUP_ID):
        self.bot = telebot.TeleBot(token, parse_mode="Markdown")
        self.group_id = group_id

    def send_message(self, text):
        """Sends a text message to the Telegram group."""
        try:
            if text:
                self.bot.send_message(self.group_id, text)
                print(f"[Telegram] Message sent: {text[:20]}...")
        except Exception as e:
            print(f"[Telegram] Failed to send message: {e}")

    def send_chart(self, image_buf, caption=""):
        """Sends an image (chart) to the Telegram group."""
        try:
            if image_buf:
                image_buf.seek(0)
                self.bot.send_photo(self.group_id, photo=image_buf, caption=caption)
                print(f"[Telegram] Chart sent: {caption}")
        except Exception as e:
            print(f"[Telegram] Failed to send chart: {e}")

# Global instance for easy import
notifier = TelegramNotifier()