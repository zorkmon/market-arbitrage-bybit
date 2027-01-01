"""Dashboard password verification; production credentials are stored as hashes."""
import hashlib
import secrets

def verify_password(value, encoded):
    try:
        scheme, rounds, salt, expected = encoded.split(':')
        if scheme != 'pbkdf2_sha256' or int(rounds) != 600000:
            return False
        actual=hashlib.pbkdf2_hmac('sha256',value.encode(),salt.encode(),int(rounds)).hex()
        return secrets.compare_digest(actual,expected)
    except (ValueError,TypeError,AttributeError):
        return False
