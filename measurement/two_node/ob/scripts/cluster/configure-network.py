#!/usr/bin/env python3
"""Check the PF0 peer route and optionally install an explicit /32 next hop."""
import argparse
import ipaddress
import json
import os
from pathlib import Path
import shlex
import socket
import subprocess
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / 'dpumesh'))
from network import load_network, inspect_link, inspect_route, peer, route_args


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', type=Path, default=HERE / 'network.yaml')
    parser.add_argument('--apply', action='store_true', help='Install a /32 when the peer node IP needs a next hop')
    args = parser.parse_args()
    cfg = load_network(args.config)
    node = socket.gethostname().split('.')[0]
    if node not in cfg['workers']:
        parser.error('Run locally on jet1 or jet2; not on rapids4')
    def run(_node, cmd):
        return subprocess.check_output(shlex.split(cmd), text=True, timeout=15)
    info = inspect_link(cfg, node, run)
    added = False
    route = route_args(cfg, node)
    if args.apply and route:
        if os.geteuid() != 0:
            parser.error('--apply requires root')
        # Validate PF0 peer reachability before any route mutation.
        gateway = str(ipaddress.IPv4Interface(peer(cfg, node)['data_address']).ip)
        run(node, shlex.join(['ping', '-n', '-c', '2', '-W', '2', '-I', cfg['interface'], gateway]))
        existing = json.loads(run(node, shlex.join(['ip', '-j', 'route', 'show', 'exact', route[0]])))
        if existing:
            inspect_route(cfg, node, run)  # never overwrite a conflicting administrator route
        else:
            subprocess.run(['ip', 'route', 'add', *route], check=True)
            added = True
    try:
        info['route'] = inspect_route(cfg, node, run)
        run(node, shlex.join(['ping', '-n', '-c', '2', '-W', '2', '-I', cfg['workers'][node]['node_ip'], peer(cfg, node)['node_ip']]))
    except Exception:
        if added:
            subprocess.run(['ip', 'route', 'del', *route], check=True)
        raise
    print(json.dumps(info, indent=2))
    if route:
        print('Route is runtime state: reapply after reboot/network restart.')


if __name__ == '__main__':
    main()
