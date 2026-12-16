"""Manual entry point: same approved pipeline as run_pipeline.py."""
import argparse
import sys
from run_pipeline import PipelineOrchestrator

if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Conciliación AMEX contra AppFolio (no importa en AppFolio).')
    parser.add_argument('--statement', help='CSV del statement AMEX a procesar')
    parser.add_argument('--ledger', help='CSV del Vendor Ledger de AppFolio')
    parser.add_argument('--bulk-final', action='store_true', help='Cierre del lote: genera el único CSV de bulk del statement con las partidas aprobadas')
    args = parser.parse_args()
    sys.exit(0 if PipelineOrchestrator().run(args.statement, args.ledger, args.bulk_final) else 1)
