import datetime
import os
import yaml
import argparse

import matplotlib.pyplot as plt
import requests

from common import Config, generate_token, interpolate, parse_vm_metrics, parse_vm_groups


VMSTAT_GROUPS_TO_PLOT = ['cpu', 'mem', 'io', 'procs']


def main(max_hole_size: int = -1) -> None:

    if max_hole_size < -1:
        raise ValueError(f'Invalid max_hole_size = {max_hole_size}. Should be >=-1.')

    with open(os.path.join(os.path.dirname(__file__), 'config.yaml')) as f:
        config: Config = yaml.safe_load(f)
        jobid = config['jobid']
        cluster = config['cluster']
        token = generate_token(config)
        auth_header = {'Authorization': f'Bearer {token}'}

        # pipe all vmstat metrics from hpcdata/victoriametrics/metrics.go into a dict
        all_vmstat_metrics = parse_vm_metrics(
            'vmstat',
            os.path.join(os.path.dirname(__file__), '..', 'victoriametrics', 'metrics.go')
        )

        all_vmstat_groups = parse_vm_groups(
            'vmstat',
            os.path.join(os.path.dirname(__file__), '..', 'victoriametrics', 'metrics.go')
        )

        # keep only the groups to plot, mapping each metric to its unit suffix
        groups = {}
        for group in VMSTAT_GROUPS_TO_PLOT:
            if group not in all_vmstat_groups:
                raise SystemExit(f'Unknown vmstat group {group}.')
            groups[group] = {metric: all_vmstat_metrics[metric] for metric in all_vmstat_groups[group]}

        responses = {}
        for group in groups.keys():
            print('='*30)
            print(f'Fetching: {group} ...')
            r = requests.get(f"{config['base_url']}/metrics/{cluster}/{jobid}/node/vmstat/{group}", headers=auth_header)
            r.raise_for_status()
            responses[group] = r.json()

        time = [datetime.datetime.fromtimestamp(x) for x in responses[VMSTAT_GROUPS_TO_PLOT[0]]['time']]
        nodes = responses[VMSTAT_GROUPS_TO_PLOT[0]]['nodes']

        markers = ['>', '^', 'v', 's']
        for nodeid, nodeData in nodes.items():

            fig, axes = plt.subplots(2, 2)
            fig.set_figwidth(19)
            fig.set_figheight(10)
            axes = axes.flatten()

            for ax, group in zip(axes, groups.keys()):

                if nodeid not in responses[group]['nodes']:
                    print(f'No {group} data for {nodeid}. Skipping subplot.')
                    continue

                cpt = 0
                for metric, unit in groups[group].items():
                    if max_hole_size == -1:
                        data = responses[group]['nodes'][nodeid][metric]
                    else:
                        data = interpolate(
                            y=responses[group]['nodes'][nodeid][metric],
                            x=time,
                            max_hole_size=max_hole_size)
                    ax.plot(time, data,
                            marker=markers[cpt % len(markers)],
                            fillstyle='none',
                            markersize=8,
                            label=f'{metric}')
                    cpt += 1

                ax.set_title(f'{group}')
                ax.set_xlabel('Time')
                ax.set_ylabel(f'{group}' + unit)
                ax.grid(True)
                ax.legend()

            fig.suptitle(f'VictoriaMetrics vmstat {nodeid}')
            fig.tight_layout()
            plt.show()

            print(f'plot generated for {nodeid}.')
            # only plot the first node, to simplify
            break


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Plot vmstat metrics from VictoriaMetrics.')
    parser.add_argument(
        '--max_hole_size',
        type=int,
        default=-1,
        help='Optional maximum hole size to interpolate. If omitted, holes are not interpolated. If 0, all holes are interpolated.'
    )
    args = parser.parse_args()
    if args.max_hole_size < -1:
        parser.error('--max_hole_size must be >= -1')
    main(args.max_hole_size)
