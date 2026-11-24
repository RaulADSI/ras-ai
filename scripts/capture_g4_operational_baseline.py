import argparse,json
from pathlib import Path
from scripts.review.g4_operational_baseline import capture
p=argparse.ArgumentParser();p.add_argument('--database',type=Path,required=True);p.add_argument('--output',type=Path,required=True);p.add_argument('--csv-root',type=Path,required=True);a=p.parse_args();print(json.dumps(capture(a.database,a.output,a.csv_root),ensure_ascii=False))
