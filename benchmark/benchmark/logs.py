import json
from datetime import datetime
from glob import glob
from multiprocessing import Pool
from os import makedirs
from os.path import exists, join, splitext
from re import findall, search
from statistics import mean

from benchmark.utils import Print


class ParseError(Exception):
    pass


class LogParser:
    def __init__(self, clients, nodes, faults, protocol, ddos):
        inputs = [clients, nodes]
        assert all(isinstance(x, list) for x in inputs)
        assert all(isinstance(x, str) for y in inputs for x in y)
        assert all(x for x in inputs)

        self.protocol = protocol
        self.ddos = ddos
        self.faults = faults
        self.committee_size = len(nodes) + faults

        # Parse the clients logs.
        try:
            with Pool() as p:
                results = p.map(self._parse_clients, clients)
        except (ValueError, IndexError) as e:
            raise ParseError(f'Failed to parse client logs: {e}')
        self.size, self.rate, self.start, misses, self.sent_samples \
            = zip(*results)
        self.misses = sum(misses)

        # Parse the nodes logs.
        try:
            with Pool() as p:
                results = p.map(self._parse_nodes, nodes)
        except (ValueError, IndexError) as e:
            raise ParseError(f'Failed to parse node logs: {e}')
        proposals, commits, sizes, self.received_samples, timeouts, self.configs \
            = zip(*results)
        self.proposals = self._merge_results([x.items() for x in proposals])
        self.commits = self._merge_results([x.items() for x in commits])
        self.sizes = {
            k: v for x in sizes for k, v in x.items() if k in self.commits
        }
        self.timeouts = max(timeouts)
        self.crash_epoch = None  # Set by `process` if a crash log exists.

        # Check whether clients missed their target rate.
        if self.misses != 0:
            Print.warn(
                f'Clients missed their target rate {self.misses:,} time(s)'
            )

        # Check whether the nodes timed out.
        # Note that nodes are expected to time out once at the beginning.
        if self.timeouts > 1:
            Print.warn(f'Nodes timed out {self.timeouts:,} time(s)')

    def _merge_results(self, input):
        # Keep the earliest timestamp.
        merged = {}
        for x in input:
            for k, v in x:
                if not k in merged or merged[k] > v:
                    merged[k] = v
        return merged

    def _parse_clients(self, log):
        if search(r'Error', log) is not None:
            raise ParseError('Client(s) panicked')

        size = int(search(r'Transactions size: (\d+)', log).group(1))
        rate = int(search(r'Transactions rate: (\d+)', log).group(1))

        tmp = search(r'\[(.*Z) .* Start ', log).group(1)
        start = self._to_posix(tmp)

        misses = len(findall(r'rate too high', log))

        tmp = findall(r'\[(.*Z) .* sample transaction (\d+)', log)
        samples = {int(s): self._to_posix(t) for t, s in tmp}

        return size, rate, start, misses, samples

    def _parse_nodes(self, log):
        if search(r'panic', log) is not None:
            raise ParseError('Client(s) panicked')

        tmp = findall(r'\[(.*Z) .* Created B\d+\(([^ ]+)\)', log)
        tmp = [(d, self._to_posix(t)) for t, d in tmp]
        proposals = self._merge_results([tmp])

        tmp = findall(r'\[(.*Z) .* Committed B\d+\(([^ ]+)\)', log)
        tmp = [(d, self._to_posix(t)) for t, d in tmp]
        commits = self._merge_results([tmp])

        tmp = findall(r'Payload ([^ ]+) contains (\d+) B', log)
        sizes = {d: int(s) for d, s in tmp}

        tmp = findall(r'Payload ([^ ]+) contains sample tx (\d+)', log)
        samples = {int(s): d for d, s in tmp}

        tmp = findall(r'.* WARN .* Timeout', log)
        timeouts = len(tmp)

        configs = {
            'consensus': {
                'timeout_delay': int(
                    search(r'Consensus timeout delay .* (\d+)', log).group(1)
                ),
                'sync_retry_delay': int(
                    search(
                        r'Consensus synchronizer retry delay .* (\d+)', log
                    ).group(1)
                ),
                'max_payload_size': int(
                    search(r'Consensus max payload size .* (\d+)', log).group(1)
                ),
                'min_block_delay': int(
                    search(r'Consensus min block delay .* (\d+)', log).group(1)
                ),
            },
            'mempool': {
                'queue_capacity': int(
                    search(r'Mempool queue capacity set to (\d+)', log).group(1)
                ),
                # 'sync_retry_delay': int(
                #     search(
                #         r'Mempool synchronizer retry delay .* (\d+)', log
                #     ).group(1)
                # ),
                'max_payload_size': int(
                    search(r'Mempool max payload size .* (\d+)', log).group(1)
                ),
                'min_block_delay': int(
                    search(r'Mempool min block delay .* (\d+)', log).group(1)
                ),
            }
        }

        return proposals, commits, sizes, samples, timeouts, configs

    def _to_posix(self, string):
        x = datetime.fromisoformat(string.replace('Z', '+00:00'))
        return datetime.timestamp(x)

    def _consensus_throughput(self):
        if not self.commits:
            return 0, 0, 0
        start, end = min(self.proposals.values()), max(self.commits.values())
        duration = end - start
        bytes = sum(self.sizes.values())
        bps = bytes / duration
        tps = bps / self.size[0]
        return tps, bps, duration

    def _consensus_latency(self):
        latency = [c - self.proposals[d] for d, c in self.commits.items()]
        return mean(latency) if latency else 0

    def _end_to_end_throughput(self):
        if not self.commits:
            return 0, 0, 0
        start, end = min(self.start), max(self.commits.values())
        duration = end - start
        bytes = sum(self.sizes.values())
        bps = bytes / duration
        tps = bps / self.size[0]
        return tps, bps, duration

    def _end_to_end_latency(self):
        latency = []
        for sent, received in zip(self.sent_samples, self.received_samples):
            for tx_id, batch_id in received.items():
                if batch_id in self.commits:
                    assert tx_id in sent  # We receive txs that we sent.
                    start = sent[tx_id]
                    end = self.commits[batch_id]
                    latency += [end-start]   
        return mean(latency) if latency else 0

    def result(self):
        consensus_latency = self._consensus_latency() * 1000
        consensus_tps, consensus_bps, _ = self._consensus_throughput()
        end_to_end_tps, end_to_end_bps, duration = self._end_to_end_throughput()
        end_to_end_latency = self._end_to_end_latency() * 1000

        consensus_timeout_delay = self.configs[0]['consensus']['timeout_delay']
        consensus_sync_retry_delay = self.configs[0]['consensus']['sync_retry_delay']
        consensus_max_payload_size = self.configs[0]['consensus']['max_payload_size']
        consensus_min_block_delay = self.configs[0]['consensus']['min_block_delay']
        mempool_queue_capacity = self.configs[0]['mempool']['queue_capacity']
        # mempool_sync_retry_delay = self.configs[0]['mempool']['sync_retry_delay']
        mempool_max_payload_size = self.configs[0]['mempool']['max_payload_size']
        mempool_min_block_delay = self.configs[0]['mempool']['min_block_delay']

        return (
            '\n'
            '-----------------------------------------\n'
            ' SUMMARY:\n'
            '-----------------------------------------\n'
            ' + CONFIG:\n'
            f' Protocol: {self.protocol} \n'
            f' DDOS attack: {self.ddos} \n'
            f' Committee size: {self.committee_size} nodes\n'
            f' Input rate: {sum(self.rate):,} tx/s\n'
            f' Transaction size: {self.size[0]:,} B\n'
            f' Faults: {self.faults} nodes\n'
            f' Execution time: {round(duration):,} s\n'
            '\n'
            f' Consensus timeout delay: {consensus_timeout_delay:,} ms\n'
            f' Consensus sync retry delay: {consensus_sync_retry_delay:,} ms\n'
            f' Consensus max payloads size: {consensus_max_payload_size:,} B\n'
            f' Consensus min block delay: {consensus_min_block_delay:,} ms\n'
            f' Mempool queue capacity: {mempool_queue_capacity:,} B\n'
            # f' Mempool sync retry delay: {mempool_sync_retry_delay:,} ms\n'
            f' Mempool max payloads size: {mempool_max_payload_size:,} B\n'
            f' Mempool min block delay: {mempool_min_block_delay:,} ms\n'
            '\n'
            ' + RESULTS:\n'
            f' Consensus TPS: {round(consensus_tps):,} tx/s\n'
            f' Consensus BPS: {round(consensus_bps):,} B/s\n'
            f' Consensus latency: {round(consensus_latency):,} ms\n'
            '\n'
            f' End-to-end TPS: {round(end_to_end_tps):,} tx/s\n'
            f' End-to-end BPS: {round(end_to_end_bps):,} B/s\n'
            f' End-to-end latency: {round(end_to_end_latency):,} ms\n'
            '-----------------------------------------\n'
        )

    WINDOW_STEP_S = 2.0
    PLATEAU_STEP_S = 15.0
    PLATEAU_WINDOW_S = 60.0
    PLATEAU_WARMUP_S = 30.0

    @staticmethod
    def _percentile(sorted_values, q):
        # Linear interpolation between closest ranks (q in [0, 100]).
        if not sorted_values:
            return None
        pos = (len(sorted_values) - 1) * q / 100
        low = int(pos)
        high = min(low + 1, len(sorted_values) - 1)
        return sorted_values[low] + (sorted_values[high] - sorted_values[low]) * (pos - low)

    def _sample_rows(self):
        # One row per sample tx: (sample_id, sent, committed), in posix seconds.
        # Same pairing as `_end_to_end_latency` (client i is paired with node i).
        rows = []
        for i, (sent, received) in enumerate(zip(self.sent_samples, self.received_samples)):
            for tx_id, batch_id in received.items():
                if batch_id in self.commits:
                    rows.append((f'c{i}-{tx_id}', sent[tx_id], self.commits[batch_id]))
        rows.sort(key=lambda x: x[2])
        return rows

    def _window_stats(self, rows, begin, end, t0):
        # Stats over what is committed in (begin, end] (relative to t0); callers pick
        # the open/closed side through `begin`/`end` offsets. Throughput counts the
        # payload bytes of all batches committed in the window divided by the tx size
        # (exactly like the global throughput), not scaled sample counts.
        total = sum(
            self.sizes[d] for d, c in self.commits.items()
            if d in self.sizes and begin < c - t0 <= end
        )
        tps = total / self.size[0] / (end - begin)
        latencies = sorted(
            (c - s) * 1000 for _, s, c in rows if begin < c - t0 <= end
        )
        return tps, latencies

    def timeseries(self):
        # Rows (t_s, tps, p50_ms, p90_ms, committed_samples) at a 2 s step, window [t, t+2).
        if not self.commits:
            return []
        t0 = min(self.start)
        rows = self._sample_rows()
        last = max(self.commits.values()) - t0
        step = self.WINDOW_STEP_S
        out = []
        t = 0.0
        while t <= last:
            commits = [d for d, c in self.commits.items() if t <= c - t0 < t + step]
            total = sum(self.sizes[d] for d in commits if d in self.sizes)
            latencies = sorted(
                (c - s) * 1000 for _, s, c in rows if t <= c - t0 < t + step
            )
            out.append((
                t, total / self.size[0] / step,
                self._percentile(latencies, 50), self._percentile(latencies, 90),
                len(latencies),
            ))
            t += step
        return out

    def plateau(self):
        # 60 s windows (t-60, t] sampled at every multiple of 15 s after the warm-up;
        # drop windows with tps > 1.1 x offered load, then keep tps >= 0.9 x max tps; mean tps, MIN p50 and MIN p90.
        if not self.commits:
            return None
        t0 = min(self.start)
        rows = self._sample_rows()
        last = max(self.commits.values()) - t0
        samples = []
        t = self.PLATEAU_STEP_S
        while t <= last + self.PLATEAU_STEP_S:
            if t >= self.PLATEAU_WARMUP_S:
                begin = max(0.0, t - self.PLATEAU_WINDOW_S)
                tps, latencies = self._window_stats(rows, begin, t, t0)
                if latencies:
                    samples.append((
                        t, tps, self._percentile(latencies, 50),
                        self._percentile(latencies, 90),
                    ))
            t += self.PLATEAU_STEP_S
        if not samples:
            return None
        offered = sum(self.rate) if self.rate else None
        offered = offered if offered and offered > 0 else None
        # Drop catch-up bursts (tps > 1.1 x offered load) before taking the max.
        pool = samples if offered is None else [x for x in samples if x[1] <= 1.1 * offered]
        if not pool:
            return None
        best = max(x[1] for x in pool)
        kept = [x for x in pool if x[1] >= 0.9 * best]
        result = {
            'offered_tps': offered,
            'burst_cap': 1.1,
            'tps': mean(x[1] for x in kept),
            'e2e_p50_ms': min(x[2] for x in kept),
            'e2e_p90_ms': min(x[3] for x in kept),
            'window_s': self.PLATEAU_WINDOW_S,
            'step_s': self.PLATEAU_STEP_S,
            'warmup_s': self.PLATEAU_WARMUP_S,
            'kept_sample_times_s': [x[0] for x in kept],
            'all_samples': [
                {'t_s': x[0], 'tps': x[1], 'p50_ms': x[2], 'p90_ms': x[3]} for x in samples
            ],
        }
        if self.crash_epoch is not None:
            result['crash_t_s'] = self.crash_epoch - t0
        return result

    def write_extra_outputs(self, directory):
        makedirs(directory, exist_ok=True)
        t0 = min(self.start)
        with open(join(directory, 'timeseries.csv'), 'w') as f:
            f.write('t_s,tps,p50_ms,p90_ms,committed_samples\n')
            for t, tps, p50, p90, count in self.timeseries():
                cells = [f'{t:.1f}', f'{tps:.1f}']
                cells += ['' if v is None else f'{v:.1f}' for v in (p50, p90)]
                f.write(','.join(cells + [str(count)]) + '\n')
        with open(join(directory, 'commits.csv'), 'w') as f:
            f.write('sample_id,sent_s,committed_s,latency_ms\n')
            for sample_id, sent, committed in self._sample_rows():
                f.write(
                    f'{sample_id},{sent - t0:.6f},{committed - t0:.6f},'
                    f'{(committed - sent) * 1000:.3f}\n'
                )
        with open(join(directory, 'plateau.json'), 'w') as f:
            json.dump(self.plateau(), f, indent=2)

    def print(self, filename):
        assert isinstance(filename, str)
        with open(filename, 'a') as f:
            f.write(self.result())
        # Extra outputs go in a folder named after the result file, e.g.
        # results/bench-4-1000-512-0/{timeseries.csv,plateau.json,commits.csv}.
        self.write_extra_outputs(splitext(filename)[0])

    @classmethod
    def process(cls, directory, faults=0, protocol=0, ddos=False):
        assert isinstance(directory, str)

        clients = []
        for filename in sorted(glob(join(directory, 'client-*.log'))):
            with open(filename, 'r') as f:
                clients += [f.read()]
        nodes = []
        for filename in sorted(glob(join(directory, 'node-*.log'))):
            with open(filename, 'r') as f:
                nodes += [f.read()]

        parser = cls(clients, nodes, faults=faults, protocol=protocol, ddos=ddos)
        crash_file = join(directory, 'crash.log')
        if exists(crash_file):
            with open(crash_file, 'r') as f:
                parser.crash_epoch = float(f.read().split()[0])
        return parser
