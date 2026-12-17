""" Kill a node and its client `delay` seconds after the client starts sending.

Standalone (stdlib only, python3.8+): it runs on the machine hosting the victim, both
locally and on AWS. The clock is the one of `t_s` in the log parser: the client's
"Start sending transactions" log line (clients all start within milliseconds of each other).
Killing is permanent (no recovery). The kill time is appended to `--out`.
"""
import argparse
import os
import re
import signal
import subprocess
import time
from datetime import datetime


def client_start(log_file):
    while True:
        try:
            with open(log_file) as f:
                m = re.search(r'\[(\S+Z) .*Start sending', f.read())
            if m:
                return datetime.fromisoformat(m.group(1).replace('Z', '+00:00')).timestamp()
        except OSError:
            pass
        time.sleep(0.2)


def kill_session(name):
    out = subprocess.run(
        ['tmux', 'list-panes', '-t', name, '-F', '#{pane_pid}'],
        capture_output=True, text=True
    ).stdout.split()
    for pid in out:
        try:
            os.killpg(int(pid), signal.SIGKILL)  # The pane shell leads its own process group.
        except ProcessLookupError:
            pass
        subprocess.run(['kill', '-9', pid], stderr=subprocess.DEVNULL)
    subprocess.run(['tmux', 'kill-session', '-t', name])


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--delay', type=float, required=True)
    parser.add_argument('--client-log', required=True)
    parser.add_argument('--sessions', nargs='+', required=True)
    parser.add_argument('--out', required=True)
    args = parser.parse_args()

    start = client_start(args.client_log)
    time.sleep(max(0.0, start + args.delay - time.time()))
    for session in args.sessions:
        kill_session(session)
    killed = time.time()
    with open(args.out, 'w') as f:
        iso = datetime.fromtimestamp(killed).astimezone().isoformat()
        f.write(f'{killed:.3f} start={start:.3f} delay={args.delay} killed={args.sessions} {iso}\n')
    print(f'Killed {args.sessions} at {iso} ({killed - start:.1f} s after client start)')
