"""Redis connection + queue setup for the RQ prototype."""
from redis import Redis
from rq import Queue

redis_conn = Redis(host="localhost", port=6379, db=2)
queue = Queue("financial_analysis", connection=redis_conn)
