"""CLI de credenciales Gmail de Rentify: autoriza el token de sólo envío de accounting@rentify.live.

  python -m scripts.review gmail-authorize --credentials <client_secret.json> --token <token nuevo>
"""
import argparse

from scripts.review.gmail import authorize


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--database', help='Ignorado; se acepta por compatibilidad con comandos anteriores')
    actions = parser.add_subparsers(dest='action', required=True)
    auth = actions.add_parser('gmail-authorize')
    auth.add_argument('--credentials', required=True)
    auth.add_argument('--token', required=True)
    args = parser.parse_args()
    authorize(args.credentials, args.token)
    print('Gmail send authorization saved')


if __name__ == '__main__':
    main()
