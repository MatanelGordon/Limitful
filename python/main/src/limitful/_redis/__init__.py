"""The parts behind `limitful.redis`.

Nothing is imported here: `limitful.testing` uses the fake adapter without
redis-py installed, and only `_redispy` may import redis-py.
"""
