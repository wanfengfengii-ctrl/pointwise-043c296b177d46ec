import subprocess
import sys


def main():
    commands = (('verify.py',), ('splice_incident.py', '--case', 'all'))
    results = [subprocess.run([sys.executable, '-B', *command], check=False).returncode
               for command in commands]
    return next((status for status in results if status), 0)


if __name__ == '__main__':
    sys.exit(main())
