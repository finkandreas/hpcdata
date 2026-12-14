import datetime
import os
import yaml
import argparse

import matplotlib.pyplot as plt
from itertools import cycle
import requests

from common import Config, generate_token

def extract_series(nodeData: dict) -> tuple[list[tuple[int, list[float]]], str | None]:
    """Extract (series, unit) from a node entry, handling both response shapes.

    Single-rail kinds return the flat shape: {'power': [...], 'unit': 'W'}
    (or 'energy'/'unit'). Multi-rail kinds return the indexed shape:
    {'unit': 'W', 'series': [{'index': 0, 'data': [...]}, ...]}.
    """
    if 'series' in nodeData:
        return ([(s['index'], s['data']) for s in nodeData['series']],
                nodeData.get('unit'))
    for key in ('power', 'energy'):
        if key in nodeData:
            return ([(0, nodeData[key])], nodeData.get('unit'))
    return ([], None)

def main(metrics_to_plot: list[str] | None = None) -> None:

    with open(os.path.join(os.path.dirname(__file__), 'config.yaml')) as f:
        config: Config = yaml.safe_load(f)
        jobid = config['jobid']
        cluster = config['cluster']
        token = generate_token(config)
        auth_header = {'Authorization': f'Bearer {token}'}

        all_sensor_metrics = {'power/node': 'W',
                              'energy/node': 'J',
                              'power/gpu': 'W',
                              'power/gpu_module': 'W',
                              'power/cpu': 'W',
                              'power/cpu_subsystem': 'W',
                              'energy/cpu_subsystem': 'J',
                              'power/aux': 'W',
                              'power/node_output': 'W'}

        # filter to requested metrics, if any were provided
        if metrics_to_plot:
            missing = [m for m in metrics_to_plot if m not in all_sensor_metrics]
            if missing:
                available = '\n  '.join(sorted(all_sensor_metrics.keys()))
                raise SystemExit(
                    f"Unknown metric(s): {', '.join(missing)}\n"
                    f"Available metrics:\n  {available}"
                )
            metrics = {metric: all_sensor_metrics[metric] for metric in metrics_to_plot}
        else:
            metrics = all_sensor_metrics

        for metric in metrics.keys():

            print('='*30)
            print(f'Fetching: {metric} ...')
            
            r = requests.get(f'{config['base_url']}/metrics/{cluster}/{jobid}/{metric}', headers=auth_header)
            r.raise_for_status()

            response = r.json()
            
            time = [datetime.datetime.fromtimestamp(x) for x in response['time']]
            nodes = response['nodes']

            fig, ax = plt.subplots()
            fig.set_figwidth(19)
            fig.set_figheight(10)

            markers = ['.', '>', '^', 'v', 's']
            colors = cycle(plt.rcParams['axes.prop_cycle'].by_key()['color'])

            for nodeid, nodeData in nodes.items():
                color = next(colors)
                series, unit = extract_series(nodeData)
                for i, (index, data) in enumerate(series):
                    if len(series)>1:
                        label = f'{nodeid} - {index}'
                    else:
                        label = f'{nodeid}'
                    ax.plot(time, data,
                            marker=markers[i % len(markers)],
                            color=color,
                            label=label)

            ax.set_title(f'VictoriaMetrics sensor {metric}')
            ax.set_xlabel('Time')
            ax.set_ylabel(f'{metric} ({metrics[metric]})')
            ax.grid(True)
            fig.legend()
            fig.tight_layout()
            plt.show()
            
            print(f'plot generated for {metric}.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Plot sensor metrics from VictoriaMetrics.')
    parser.add_argument(
        '--metrics',
        nargs='*',
        help='Optional space-separated list of sensor metrics to plot. If omitted, all metrics are plotted.'
    )
    args = parser.parse_args()
    main(args.metrics)