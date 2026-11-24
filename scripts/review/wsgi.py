"""Production WSGI entry: configure HTTPS server/gateway; do not log queries."""
import os
from scripts.review.web import create_app

application = create_app(os.environ['RENTIFY_REVIEW_DATABASE'],
                         secret=os.environ['RENTIFY_REVIEW_SECRET'],
                         origin=os.environ['RENTIFY_REVIEW_ORIGIN'])
