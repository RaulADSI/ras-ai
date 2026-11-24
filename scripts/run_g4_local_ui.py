"""Run the loopback-only Accounting Rentify G4 resolution interface."""
import argparse
import sys
from pathlib import Path
from wsgiref.simple_server import make_server

# Support direct execution from the repository as well as ``python -m``.
PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from scripts.persistence.ledger import connect
from scripts.review.g4_local_ui import create_app

p=argparse.ArgumentParser(); p.add_argument('--database',type=Path,required=True); p.add_argument('--freeze',type=Path,required=True); p.add_argument('--operator',required=True); p.add_argument('--port',type=int,default=8766)
a=p.parse_args()
conn=connect(a.database)
with make_server('127.0.0.1',a.port,create_app(conn,a.freeze,a.operator)) as server:
 print(f'G4 Accounting Resolution: http://127.0.0.1:{a.port}/'); server.serve_forever()
