import subprocess
import sys


def main():
    checks = (
        ('-m', 'unittest', '-v', 'test_store'),
        ('incident.py', '--case', 'all'),
        ('withdrawal_incident.py', '--case', 'serial'),
        ('withdrawal_incident.py', '--case', 'all'),
    )
    outcomes = [subprocess.run([sys.executable, '-B', *args], check=False).returncode for args in checks]
    return next((status for status in outcomes if status), 0)


if __name__ == '__main__':
    sys.exit(main())
