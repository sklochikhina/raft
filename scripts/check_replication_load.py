"""Run real three-node load/restart checks using only the Python standard library."""

import argparse
import datetime
import hashlib
import json
from pathlib import Path
import re
import socket
import statistics
import subprocess
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request


ROOT = Path(__file__).resolve().parents[1]
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('--count', type=int, default=1000)
parser.add_argument('--java', default='java', help='Java executable (25 or newer)')
parser.add_argument('--base-port', type=int, default=8080, help='Nodes use this port + 1, + 2, + 3')
parser.add_argument('--jar', type=Path, default=ROOT / 'build/libs/RAFT-0.0.1-SNAPSHOT.jar')
parser.add_argument('--output', type=Path, default=ROOT / 'build/reports/replication-load-check')
args = parser.parse_args()
if args.count < 1:
    parser.error('--count must be positive')
OUT = args.output.resolve()
HTTP = urllib.request.build_opener(urllib.request.ProxyHandler({}))
PROCESSES = {}
INSTANCES = []
GENERATIONS = {1: 0, 2: 0, 3: 0}
LATEST = {}
LAST_LOG_INDEX = 0
REPORT = {'started_at': datetime.datetime.now(datetime.timezone.utc).isoformat(),
          'commands_per_scenario': args.count, 'steps': [], 'success': False}


def record(name, **values):
    event = {'name': name, **values}
    REPORT['steps'].append(event)
    print(json.dumps(event, ensure_ascii=False), flush=True)


def request(node_id, path='/raft/status', body=None, *, expected_node=None):
    data = None if body is None else json.dumps(body).encode('utf-8')
    req = urllib.request.Request(f'http://localhost:{args.base_port + node_id}{path}', data=data,
                                 headers={'Content-Type': 'application/json'} if data is not None else {})
    try:
        with HTTP.open(req, timeout=10) as response:
            if expected_node is not None:
                expected_port = args.base_port + expected_node
                assert urllib.parse.urlparse(response.url).port == expected_port, (req.full_url, response.url)
            return response.status, json.load(response)
    except urllib.error.HTTPError as error:
        body = error.read()
        return error.code, json.loads(body) if body else None


def summary(state):
    entries = state['entries']
    digest = hashlib.sha256(json.dumps(entries, sort_keys=True).encode()).hexdigest()
    return {'role': state['status'], 'term': state['currentTerm'], 'entries': len(entries),
            'commitIndex': state['commitIndex'], 'lastApplied': state['lastApplied'], 'log_sha256': digest}


def states():
    global LATEST
    result = {}
    for node_id in (1, 2, 3):
        code, body = request(node_id)
        assert code == 200, (node_id, code, body)
        result[node_id] = body
    LATEST = {node_id: summary(state) for node_id, state in result.items()}
    return result


def wait_for(description, operation, timeout=30):
    deadline = time.monotonic() + timeout
    error = None
    while time.monotonic() < deadline:
        try:
            result = operation()
            if result:
                return result
        except (OSError, ValueError) as failure:
            error = str(failure)
        for node_id, process in PROCESSES.items():
            assert process.poll() is None, f'Node {node_id} exited with code {process.returncode}'
        time.sleep(0.05)
    raise TimeoutError(f'{description}; latest={LATEST}; network_error={error}')


def stable_leader():
    previous = None
    consecutive = 0

    def check():
        nonlocal previous, consecutive
        current = states()
        leaders = [node_id for node_id, state in current.items() if state['status'] == 'LEADER']
        terms = {state['currentTerm'] for state in current.values()}
        if len(leaders) != 1 or len(terms) != 1:
            consecutive = 0
            return False
        signature = (leaders[0], next(iter(terms)))
        consecutive = consecutive + 1 if signature == previous else 1
        previous = signature
        return (leaders[0], current) if consecutive >= 3 else False

    return wait_for('stable leader', check)


def expected_log(commands):
    return [{'type': 'noop'}] + [{'type': 'put', **pair} for pair in commands]


def all_applied(commands, leader=None, term=None):
    entries = expected_log(commands)

    def check():
        current = states()
        if leader is not None:
            assert current[leader]['status'] == 'LEADER' and current[leader]['currentTerm'] == term, current[leader]
        for state in current.values():
            if state['commitIndex'] != len(entries) or state['lastApplied'] != len(entries):
                return False
            if [entry['command'] for entry in state['entries']] != entries:
                return False
            assert [entry['index'] for entry in state['entries']] == list(range(1, len(entries) + 1)), \
                'Log entry indexes must be consecutive and start at 1'
        first_log = next(iter(current.values()))['entries']
        return current if all(state['entries'] == first_log for state in current.values()) else False

    return wait_for('identical replicated and applied logs', check)


def add(leader, commands, *, single=False):
    global LAST_LOG_INDEX
    if single:
        command, = commands
        code, body = request(leader, '/query', command)
        assert code == 200 and body == {'leader_log_index': LAST_LOG_INDEX + 1}, (code, body)
    else:
        code, body = request(leader, '/add_entries', {'entries': commands})
        assert code == 200 and body['committed'] is True and body['applied'] is True, (code, body)
        assert body['results'] == [
            {'index': LAST_LOG_INDEX + offset + 1, 'result': command}
            for offset, command in enumerate(commands)
        ], body
    LAST_LOG_INDEX += len(commands)
    return code


def verify_reads(node_ids, commands, leader):
    latest = {pair['key']: pair for pair in commands}
    for node_id in node_ids:
        for key, expected in latest.items():
            path = '/query?' + urllib.parse.urlencode({'key': key})
            code, body = request(node_id, path, expected_node=leader)
            assert code == 200 and body == expected, (node_id, key, code, body, expected)
    record('kv_reads_verified', nodes=list(node_ids), leader=leader, keys_per_node=len(latest))


def start(node_id):
    GENERATIONS[node_id] += 1
    path = OUT / f'node-{node_id}-run-{GENERATIONS[node_id]}.log'
    output = path.open('w')
    peers = [argument for peer in (1, 2, 3) for argument in (
        f'--cluster.nodes[{peer - 1}].id={peer}',
        f'--cluster.nodes[{peer - 1}].port={args.base_port + peer}',
        f'--cluster.nodes[{peer - 1}].host=localhost',
    )]
    process = subprocess.Popen([
        args.java, '-Xms32m', '-Xmx192m', '-jar', str(args.jar.resolve()),
        '--logging.level.ru.nsu.klochikhina.raft.service.ApplyService=DEBUG',
        f'--node.id={node_id}', f'--server.port={args.base_port + node_id}', *peers,
    ], cwd=ROOT, stdin=subprocess.DEVNULL, stdout=output, stderr=subprocess.STDOUT)
    PROCESSES[node_id] = process
    INSTANCES.append({'node': node_id, 'generation': GENERATIONS[node_id], 'path': path,
                      'process': process, 'output': output, 'expected_commit_index': 0})


def stop(node_id):
    process = PROCESSES.pop(node_id)
    process.terminate()
    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=5)


def main():
    global LAST_LOG_INDEX
    assert args.jar.is_file(), 'Build the JAR first: bash gradlew bootJar'
    OUT.mkdir(parents=True, exist_ok=True)
    for node_id in (1, 2, 3):
        try:
            with socket.create_connection(('localhost', args.base_port + node_id), timeout=0.2):
                raise AssertionError(f'Port {args.base_port + node_id} is in use; existing processes will not be stopped')
        except ConnectionRefusedError:
            pass
    for node_id in (1, 2, 3):
        start(node_id)
    wait_for('all HTTP endpoints', states)
    leader, initial = stable_leader()
    term = initial[leader]['currentTerm']
    elected = all_applied([], leader, term)
    assert elected[leader]['entries'][0]['term'] == term
    LAST_LOG_INDEX = elected[leader]['commitIndex']
    record('cluster_ready', leader=leader, term=term, committed_noop_index=LAST_LOG_INDEX)

    commands = [{'key': f'batch:{index:04d}', 'value': {'sequence': index, 'flags': [True, None]}}
                for index in range(1, args.count + 1)]
    began = time.perf_counter()
    code = add(leader, commands)
    response_seconds = time.perf_counter() - began
    batch_states = all_applied(commands, leader, term)
    batch_seconds = time.perf_counter() - began
    for instance in INSTANCES:
        instance['expected_commit_index'] = LAST_LOG_INDEX
    record('batch', commands=args.count, http_status=code, response_seconds=round(response_seconds, 4),
           all_applied_seconds=round(batch_seconds, 4), nodes={i: summary(s) for i, s in batch_states.items()})

    restarted = next(node_id for node_id in (1, 2, 3) if node_id != leader)
    stop(restarted)
    began = time.perf_counter()
    start(restarted)
    INSTANCES[-1]['expected_commit_index'] = LAST_LOG_INDEX
    wait_for('restarted follower HTTP endpoint', lambda: request(restarted))
    ready_at = time.perf_counter()
    initial_restarted = request(restarted)[1]
    recovered = all_applied(commands, leader, term)
    elapsed = time.perf_counter()
    leader_log = next(instance['path'] for instance in INSTANCES if instance['node'] == leader)
    wait_for('leader confirms full recovery', lambda:
             f'Follower {restarted} recovery completed: matchIndex={LAST_LOG_INDEX}, term={term}'
             in leader_log.read_text())
    record('empty_follower_recovered', node=restarted, leader=leader, term=term,
           first_observation=summary(initial_restarted), after_http_ready_seconds=round(elapsed - ready_at, 4),
           including_startup_seconds=round(elapsed - began, 4),
           nodes={i: summary(s) for i, s in recovered.items()})
    verify_reads([restarted], commands, leader)

    latencies = []
    codes = {}
    began = time.perf_counter()
    for index in range(1, args.count + 1):
        command = {'key': f'single:{index:04d}', 'value': index}
        request_began = time.perf_counter()
        code = add(leader, [command], single=True)
        latencies.append(time.perf_counter() - request_began)
        codes[code] = codes.get(code, 0) + 1
        commands.append(command)
        if index % 250 == 0:
            print(json.dumps({'single_requests_sent': index, 'seconds': round(time.perf_counter() - began, 3)}), flush=True)
    response_seconds = time.perf_counter() - began
    final = all_applied(commands, leader, term)
    committed_seconds = time.perf_counter() - began
    sorted_latencies = sorted(latencies)
    record('individual_requests', commands=args.count, http_status_counts=codes,
           responses_seconds=round(response_seconds, 4), all_applied_seconds=round(committed_seconds, 4),
           applied_requests_per_second=round(args.count / response_seconds, 2),
           latency_ms={'median': round(statistics.median(latencies) * 1000, 3),
                       'p95': round(sorted_latencies[int(0.95 * (len(latencies) - 1))] * 1000, 3),
                       'max': round(max(latencies) * 1000, 3)},
           nodes={i: summary(s) for i, s in final.items()})
    verify_reads(final.keys(), commands, leader)
    for instance in INSTANCES:
        if instance['process'].poll() is None:
            instance['expected_commit_index'] = LAST_LOG_INDEX
    for node_id, state in final.items():
        (OUT / f'node-{node_id}-final-status.json').write_text(json.dumps(state, ensure_ascii=False, indent=2) + '\n')
    (OUT / 'expected-commands.json').write_text(json.dumps(commands, ensure_ascii=False, indent=2) + '\n')

    # Leave several heartbeats to verify they do not duplicate commit events.
    time.sleep(0.25)
    all_applied(commands, leader, term)

    # The same HTTP request must return a timeout, rather than success for a local append,
    # when both followers are unavailable and no majority can acknowledge the new command.
    for node_id in list(PROCESSES):
        if node_id != leader:
            stop(node_id)
    began = time.perf_counter()
    pending = {'key': 'without-quorum', 'value': None}
    code, body = request(leader, '/add_entries', {'entries': [pending]})
    elapsed = time.perf_counter() - began
    assert code == 504 and body['committed'] is False and body['applied'] is False, (code, body)
    assert body['results'] == [], body
    state = request(leader)[1]
    assert state['commitIndex'] == LAST_LOG_INDEX, state
    assert state['lastApplied'] == LAST_LOG_INDEX, state
    assert [entry['command'] for entry in state['entries']] == expected_log([*commands, pending]), state
    read_status, _ = request(leader, '/query?key=without-quorum')
    assert read_status == 404, read_status
    record('missing_majority_returns_timeout', http_status=code, response=body,
           read_status=read_status, response_seconds=round(elapsed, 4), node=summary(state))

    for node_id in list(PROCESSES):
        stop(node_id)
    log_checks = []
    pattern = r'Committed log through index=(\d+), term=(\d+)'
    for instance in INSTANCES:
        text = instance['path'].read_text()
        events = re.findall(pattern, text, re.MULTILINE)
        expected_index = instance['expected_commit_index']
        commit_indices = [int(index) for index, _ in events]
        assert commit_indices and commit_indices[-1] == expected_index, instance['path']
        assert commit_indices[0] > 0 and commit_indices == sorted(set(commit_indices)), instance['path']
        applications = re.findall(r'Applied entry to state machine: index=(\d+), term=\d+, '
                                  r'command=Put\[key=([^,]+), value=(.*)\]$', text, re.MULTILINE)
        noop_indices = re.findall(r'Applied entry to state machine: index=(\d+), term=\d+, command=NoOp\[\]$',
                                  text, re.MULTILINE)
        assert noop_indices == ['1'], instance['path']
        assert [int(index) for index, _, _ in applications] == list(range(2, expected_index + 1)), instance['path']
        applied = [{'key': key, 'value': json.loads(value)} for _, key, value in applications]
        assert applied == commands[:expected_index - 1], instance['path']
        assert 'ERROR' not in text, instance['path']
        log_checks.append({'node': instance['node'], 'generation': instance['generation'],
                           'commit_events': len(events), 'applied_events': len(noop_indices) + len(applications),
                           'last_commit_index': commit_indices[-1],
                           'indices_increasing_and_unique': True})
    record('commit_and_application_logs_verified', processes=log_checks)
    REPORT['success'] = True


try:
    main()
except (Exception, KeyboardInterrupt) as error:
    REPORT['error'] = str(error)
    REPORT['traceback'] = traceback.format_exc()
    REPORT['latest_observation'] = LATEST
    print(REPORT['traceback'], flush=True)
finally:
    for node_id in list(PROCESSES):
        stop(node_id)
    for instance in INSTANCES:
        instance['output'].close()
    OUT.mkdir(parents=True, exist_ok=True)
    REPORT['finished_at'] = datetime.datetime.now(datetime.timezone.utc).isoformat()
    REPORT['owned_processes_stopped'] = all(instance['process'].poll() is not None for instance in INSTANCES)
    (OUT / 'report.json').write_text(json.dumps(REPORT, ensure_ascii=False, indent=2) + '\n')
    print(json.dumps({'success': REPORT['success'], 'report': str(OUT / 'report.json'),
                      'owned_processes_stopped': REPORT['owned_processes_stopped']}, ensure_ascii=False), flush=True)

raise SystemExit(0 if REPORT['success'] else 1)
