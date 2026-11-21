"""ETF 实盘的本机组合控制。"""

import argparse
import asyncio
import json
import time
from uuid import uuid4

from utils.runtime_lock import RuntimeLock
from utils.state import read_state, write_state


ACTIONS = ('status', 'pause', 'resume')
POLL_SECONDS = .5
TIMEOUT_SECONDS = 5


async def serve(state_path, generation, apply, log):
    request_path = state_path.with_suffix('.control-request.json')
    reply_path = state_path.with_suffix('.control-reply.json')
    last_id = None
    last_error = None
    while True:
        try:
            request = await asyncio.to_thread(read_state, request_path)
        except Exception as exc:
            error = str(exc)
            if error != last_error:
                log.error(f'ETF pair control read failed: {error}')
            last_error = error
        else:
            last_error = None
            if isinstance(request, dict) and request.get('generation') == generation:
                request_id = request.get('id')
                deadline = request.get('deadline_ns')
                if (isinstance(request_id, str) and request_id != last_id and type(deadline) is int
                        and 0 < deadline - time.monotonic_ns() <= TIMEOUT_SECONDS * 1_000_000_000):
                    last_id = request_id
                    action, pair = request.get('action'), request.get('pair')
                    if action not in ACTIONS or (pair is not None and not isinstance(pair, str)):
                        reply = {'result': 'rejected', 'reason': 'invalid_request'}
                    else:
                        try:
                            reply = apply(action, pair)
                        except Exception as exc:
                            log.exception('ETF pair control command failed', exc)
                            reply = {'result': 'unavailable', 'reason': 'command_error'}
                    try:
                        await asyncio.to_thread(write_state, reply_path, {'id': request_id, **reply})
                    except Exception as exc:
                        log.error(f'ETF pair control reply failed: {exc}')
        await asyncio.sleep(POLL_SECONDS)


def call(state_path, action, pair):
    lock = RuntimeLock(state_path.with_suffix('.control.lock'))
    try:
        state = read_state(state_path)
        generation = state.get('control_generation') if isinstance(state, dict) and not state.get('stopped') else None
        if not generation:
            return {'result': 'unavailable', 'reason': 'running_strategy_control_not_found'}
        request_id = uuid4().hex
        deadline = time.monotonic_ns() + TIMEOUT_SECONDS * 1_000_000_000
        write_state(state_path.with_suffix('.control-request.json'),
                    {'id': request_id, 'generation': generation, 'deadline_ns': deadline, 'action': action, 'pair': pair})
        reply_path = state_path.with_suffix('.control-reply.json')
        while True:
            reply = read_state(reply_path)
            if isinstance(reply, dict) and reply.get('id') == request_id:
                reply.pop('id')
                return reply
            remaining = (deadline - time.monotonic_ns()) / 1e9
            if remaining <= 0:
                return {'result': 'unavailable', 'reason': 'acknowledgment_timeout'}
            time.sleep(min(.05, remaining))
    finally:
        lock.close()


def main():
    from utils.config import load_settings
    from utils.constants import PROJECT_ROOT

    parser = argparse.ArgumentParser(description='Control a pair in the running ETF strategy')
    parser.add_argument('action', choices=ACTIONS)
    parser.add_argument('pair', nargs='?')
    args = parser.parse_args()
    if args.action != 'status' and not args.pair:
        parser.error('pair is required for pause and resume')
    try:
        config = load_settings('etf_arb')['strategy']['etf_arb']['config']
        response = call(PROJECT_ROOT / config['state_path'], args.action, args.pair)
    except (OSError, KeyError, TypeError, ValueError, RuntimeError) as exc:
        response = {'result': 'unavailable', 'reason': str(exc)}
    print(json.dumps(response))
    return {'unavailable': 2, 'rejected': 1}.get(response['result'], 0)


if __name__ == '__main__':
    raise SystemExit(main())
