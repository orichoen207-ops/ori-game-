import asyncio
import json
import random
import string
from typing import Dict, List

from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Request
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates

app = FastAPI(title="Eretz City Online")
app.mount('/static', StaticFiles(directory='static'), name='static')
templates = Jinja2Templates(directory='templates')

LETTERS = list('אבגדהוזחטיכלמנסעפצקרשת')
CATEGORIES = ["ארץ", "עיר", "חי", "צומח", "מקצוע", "אישיות", "מאכל"]
ROUND_SECONDS = 60

rooms: Dict[str, dict] = {}
rooms_lock = asyncio.Lock()


def normalize(text: str) -> str:
    return (text or '').strip()


def valid_answer(answer: str, letter: str) -> bool:
    answer = normalize(answer)
    return len(answer) > 0 and answer[0] == letter


def create_room_code() -> str:
    while True:
        code = ''.join(random.choice(string.ascii_uppercase + string.digits) for _ in range(5))
        if code not in rooms:
            return code


def make_public_state(room: dict) -> dict:
    players = []
    for pid, player in room['players'].items():
        players.append({
            'player_id': pid,
            'name': player['name'],
            'score': player['score'],
            'is_host': pid == room['host_id'],
            'submitted': pid in room['submissions'] if room['phase'] == 'playing' else False,
        })
    players.sort(key=lambda x: (-x['score'], x['name']))
    return {
        'room_code': room['code'],
        'phase': room['phase'],
        'round_number': room['round_number'],
        'max_rounds': room['max_rounds'],
        'letter': room.get('letter'),
        'categories': CATEGORIES,
        'players': players,
        'results': room.get('last_results'),
        'seconds_left': room.get('seconds_left', 0),
    }


async def broadcast_room(room: dict):
    state = make_public_state(room)
    message = json.dumps({'type': 'state', 'state': state}, ensure_ascii=False)
    dead = []
    for pid, ws in room['connections'].items():
        try:
            await ws.send_text(message)
        except Exception:
            dead.append(pid)
    for pid in dead:
        room['connections'].pop(pid, None)


async def round_timer(room_code: str, round_id: int):
    for remaining in range(ROUND_SECONDS, -1, -1):
        async with rooms_lock:
            room = rooms.get(room_code)
            if not room or room['phase'] != 'playing' or room['active_round_id'] != round_id:
                return
            room['seconds_left'] = remaining
            await broadcast_room(room)
        if remaining > 0:
            await asyncio.sleep(1)
    await end_round(room_code, round_id)


async def start_round(room_code: str):
    async with rooms_lock:
        room = rooms.get(room_code)
        if not room:
            return
        if room['round_number'] >= room['max_rounds']:
            room['phase'] = 'finished'
            await broadcast_room(room)
            return
        room['round_number'] += 1
        room['letter'] = random.choice(LETTERS)
        room['submissions'] = {}
        room['phase'] = 'playing'
        room['last_results'] = None
        room['active_round_id'] += 1
        room['seconds_left'] = ROUND_SECONDS
        current_round_id = room['active_round_id']
        await broadcast_room(room)
    asyncio.create_task(round_timer(room_code, current_round_id))


async def end_round(room_code: str, round_id: int):
    async with rooms_lock:
        room = rooms.get(room_code)
        if not room or room['phase'] != 'playing' or room['active_round_id'] != round_id:
            return

        letter = room['letter']
        results = {'categories': {}, 'round_scores': {}, 'submitted_answers': {}}
        for pid, player in room['players'].items():
            results['round_scores'][pid] = 0
            results['submitted_answers'][pid] = room['submissions'].get(pid, {})

        for category in CATEGORIES:
            answers_by_player = {}
            for pid in room['players']:
                answers_by_player[pid] = normalize(room['submissions'].get(pid, {}).get(category, ''))

            valid_counts: Dict[str, int] = {}
            for pid, ans in answers_by_player.items():
                if valid_answer(ans, letter):
                    key = ans.casefold()
                    valid_counts[key] = valid_counts.get(key, 0) + 1

            results['categories'][category] = []
            for pid, ans in answers_by_player.items():
                points = 0
                if valid_answer(ans, letter):
                    key = ans.casefold()
                    points = 2 if valid_counts.get(key, 0) == 1 else 1
                room['players'][pid]['score'] += points
                results['round_scores'][pid] += points
                results['categories'][category].append({
                    'player_id': pid,
                    'name': room['players'][pid]['name'],
                    'answer': ans,
                    'points': points,
                })

        room['last_results'] = results
        room['phase'] = 'results'
        room['seconds_left'] = 0
        await broadcast_room(room)

        if room['round_number'] >= room['max_rounds']:
            room['phase'] = 'finished'
            await broadcast_room(room)


@app.get('/', response_class=HTMLResponse)
async def home(request: Request):
    return templates.TemplateResponse('index.html', {'request': request})


@app.websocket('/ws')
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    player_id = None
    room_code = None
    try:
        while True:
            raw = await websocket.receive_text()
            data = json.loads(raw)
            action = data.get('action')

            if action == 'create_room':
                async with rooms_lock:
                    room_code = create_room_code()
                    player_id = ''.join(random.choice(string.ascii_lowercase + string.digits) for _ in range(10))
                    name = normalize(data.get('name')) or 'שחקן'
                    max_rounds = int(data.get('max_rounds', 3))
                    max_rounds = max(1, min(max_rounds, 10))
                    room = {
                        'code': room_code,
                        'players': {player_id: {'name': name, 'score': 0}},
                        'connections': {player_id: websocket},
                        'host_id': player_id,
                        'phase': 'lobby',
                        'round_number': 0,
                        'max_rounds': max_rounds,
                        'letter': None,
                        'submissions': {},
                        'last_results': None,
                        'active_round_id': 0,
                        'seconds_left': 0,
                    }
                    rooms[room_code] = room
                    await websocket.send_text(json.dumps({'type': 'joined', 'player_id': player_id, 'room_code': room_code}, ensure_ascii=False))
                    await broadcast_room(room)

            elif action == 'join_room':
                async with rooms_lock:
                    room_code = (data.get('room_code') or '').strip().upper()
                    room = rooms.get(room_code)
                    if not room:
                        await websocket.send_text(json.dumps({'type': 'error', 'message': 'החדר לא נמצא'}, ensure_ascii=False))
                        continue
                    player_id = ''.join(random.choice(string.ascii_lowercase + string.digits) for _ in range(10))
                    name = normalize(data.get('name')) or 'שחקן'
                    room['players'][player_id] = {'name': name, 'score': 0}
                    room['connections'][player_id] = websocket
                    await websocket.send_text(json.dumps({'type': 'joined', 'player_id': player_id, 'room_code': room_code}, ensure_ascii=False))
                    await broadcast_room(room)

            elif action == 'start_game':
                async with rooms_lock:
                    room = rooms.get(data.get('room_code'))
                    if not room or player_id != room['host_id']:
                        continue
                await start_round(data.get('room_code'))

            elif action == 'submit_answers':
                async with rooms_lock:
                    room = rooms.get(data.get('room_code'))
                    if not room or room['phase'] != 'playing' or player_id not in room['players']:
                        continue
                    answers = data.get('answers', {})
                    clean_answers = {category: normalize(answers.get(category, '')) for category in CATEGORIES}
                    room['submissions'][player_id] = clean_answers
                    await broadcast_room(room)

                    if len(room['submissions']) == len(room['players']):
                        rid = room['active_round_id']
                    else:
                        rid = None
                if rid is not None:
                    await end_round(data.get('room_code'), rid)

            elif action == 'next_round':
                async with rooms_lock:
                    room = rooms.get(data.get('room_code'))
                    if not room or player_id != room['host_id']:
                        continue
                await start_round(data.get('room_code'))

    except WebSocketDisconnect:
        pass
    finally:
        async with rooms_lock:
            if room_code and room_code in rooms and player_id:
                room = rooms[room_code]
                room['connections'].pop(player_id, None)
                # keep player in scoreboard; just mark offline by missing connection
                if room['host_id'] == player_id and room['players']:
                    for pid in room['players']:
                        if pid != player_id:
                            room['host_id'] = pid
                            break
                await broadcast_room(room)
