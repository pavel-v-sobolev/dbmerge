"""One-off full rebuild: python examples/rebuild_mart.py.

Configure the connection first. Sources must already exist. If the lease is busy
or the rebuild is interrupted, rerun this script. It does not queue a request.
"""

from sqlalchemy import create_engine

from dbmerge import MergeTracker
from product_daily_sales import ProductDailySales


if __name__ == '__main__':
    engine = create_engine('postgresql://postgres:postgres@localhost:5432/dbmerge')
    try:
        with MergeTracker(engine) as tracker:
            mart = ProductDailySales(engine, tracker=tracker)
            if not mart.run_once(rebuild=True):
                print('No rebuild pass ran; no request was queued.')
    finally:
        engine.dispose()