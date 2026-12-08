"""Redis Pod identities shared by the OB generator and benchmark runners."""

REDIS_PRIMARY = 'redis-cart'
REDIS_REPLICA = 'redis-cart-replica'


def is_redis_pod(name):
    return name in (REDIS_PRIMARY, REDIS_REPLICA)
