import base64
import hashlib
import hmac


def sign_reading_token(user_token: str, feed_id: str, offset: int) -> str:
    message = f'reading:{feed_id}:{offset}'.encode('utf-8')
    digest = hmac.new(user_token.encode('utf-8'), message, hashlib.sha256).digest()
    return base64.urlsafe_b64encode(digest).decode('ascii').rstrip('=')
