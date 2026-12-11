"""Short-lived web approval for one active incoming SIP call."""

import hmac
import re
import secrets

from redis.exceptions import RedisError

from gdo.base.Application import Application
from gdo.base.Cache import Cache


class CallSme:
    TTL = 120
    RESULT_TTL = 15
    MAX_ATTEMPTS = 5

    ISSUE = """
        if redis.call('exists', KEYS[1]) ~= 0 then return 0 end
        redis.call('hset', KEYS[1], 'call', ARGV[1], 'digest', ARGV[2], 'attempts', 0)
        redis.call('expire', KEYS[1], ARGV[3])
        return 1
    """
    REDEEM = """
        local expected = redis.call('hget', KEYS[1], 'digest')
        if not expected then return 0 end
        if expected ~= ARGV[1] then
            if redis.call('hincrby', KEYS[1], 'attempts', 1) >= tonumber(ARGV[3]) then
                redis.call('del', KEYS[1])
            end
            return 0
        end
        redis.call('hdel', KEYS[1], 'digest', 'attempts')
        redis.call('hset', KEYS[1], 'account', ARGV[2])
        redis.call('expire', KEYS[1], ARGV[4])
        return 1
    """
    TAKE = """
        if redis.call('hget', KEYS[1], 'call') ~= ARGV[1] then return false end
        local account = redis.call('hget', KEYS[1], 'account')
        if account then redis.call('del', KEYS[1]) end
        return account
    """
    REVOKE = """
        if redis.call('hget', KEYS[1], 'call') == ARGV[1] then
            return redis.call('del', KEYS[1])
        end
        return 0
    """

    @staticmethod
    def key(channel_id):
        channel_id = str(channel_id)
        if not re.fullmatch(r'[1-9][0-9]{0,19}', channel_id):
            raise ValueError('Invalid SIP channel ID')
        return f'gdo:{Application.config("core.env", "default")}:sip:sme:{channel_id}'

    @staticmethod
    def digest(key, code):
        secret = Application.config('core.secret')
        if not isinstance(secret, str) or not secret:
            raise RedisError('SIP approval secret is unavailable')
        return hmac.digest(secret.encode(), f'sip.sme\0{key}\0{code}'.encode(), 'sha256').hex()

    @staticmethod
    def redis():
        if Cache.RCACHE is None:
            raise RedisError('SIP approval storage is unavailable')
        return Cache.RCACHE

    @classmethod
    def issue(cls, channel_id, call_id):
        key = cls.key(channel_id)
        if not re.fullmatch(r'[0-9a-f]{32}', call_id):
            raise ValueError('Invalid SIP call ID')
        code = f'{secrets.randbelow(1_000_000):06d}'
        if not cls.redis().eval(cls.ISSUE, 1, key, call_id, cls.digest(key, code), cls.TTL):
            raise RedisError('SIP approval already exists')
        return code

    @classmethod
    def redeem(cls, channel_id, code, account_id):
        if not isinstance(code, str) or not re.fullmatch(r'[0-9]{6}', code):
            return False
        account_id = str(account_id)
        if not re.fullmatch(r'[1-9][0-9]{0,19}', account_id):
            return False
        key = cls.key(channel_id)
        return bool(cls.redis().eval(cls.REDEEM, 1, key, cls.digest(key, code), account_id,
                                     cls.MAX_ATTEMPTS, cls.RESULT_TTL))

    @classmethod
    def take(cls, channel_id, call_id):
        account = cls.redis().eval(cls.TAKE, 1, cls.key(channel_id), call_id)
        return int(account) if account else None

    @classmethod
    def revoke(cls, channel_id, call_id):
        cls.redis().eval(cls.REVOKE, 1, cls.key(channel_id), call_id)
