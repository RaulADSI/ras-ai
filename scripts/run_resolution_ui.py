"""Run the AMEX Resolution Review UI against an explicitly supplied fixture."""
import argparse
import sqlite3
from pathlib import Path
from wsgiref.simple_server import make_server

from scripts.review.resolution_ui import create_app


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--database', type=Path, required=True)
    parser.add_argument('--fingerprint', required=True)
    parser.add_argument('--source', type=Path, required=True)
    parser.add_argument('--forensic', type=Path, required=True)
    parser.add_argument('--port', type=int, default=8765)
    args = parser.parse_args()
    for path in (args.database, args.source, args.forensic):
        if not path.is_file():
            parser.error(f'Missing fixture: {path}')
    conn = sqlite3.connect(args.database)
    app = create_app(conn, args.fingerprint, args.source, args.forensic)
    with make_server('127.0.0.1', args.port, app) as server:
        print(f'AMEX Resolution Review UI: http://127.0.0.1:{args.port}/')
        server.serve_forever()


if __name__ == '__main__':
    main()
