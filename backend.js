// ChessX.com 1v1 Backend (Single-File, Zero Dependencies, Node.js 18+)
// Handles HTTP /health, CORS, and RFC 6455 WebSocket room relay for 1v1 matches.

const http = require('http');
const crypto = require('crypto');

const PORT = process.env.PORT || 8080;
const WS_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const rooms = new Map();

function createRoom(code) {
  return {
    code,
    players: new Map(), // socket -> { id, username, color }
    turn: 'w',
    boardSize: 8,
    moves: [],
    createdAt: Date.now()
  };
}

function encodeFrame(opcode, payloadBuf) {
  const payload = payloadBuf || Buffer.alloc(0);
  const len = payload.length;
  let header;

  if (len < 126) {
    header = Buffer.alloc(2);
    header[0] = 0x80 | opcode;
    header[1] = len;
  } else if (len < 65536) {
    header = Buffer.alloc(4);
    header[0] = 0x80 | opcode;
    header[1] = 126;
    header.writeUInt16BE(len, 2);
  } else {
    header = Buffer.alloc(10);
    header[0] = 0x80 | opcode;
    header[1] = 127;
    header.writeBigUInt64BE(BigInt(len), 2);
  }
  return Buffer.concat([header, payload]);
}

function safeSendJson(socket, obj) {
  if (!socket || socket.destroyed || !socket.writable) return;
  try {
    const buf = Buffer.from(JSON.stringify(obj), 'utf8');
    socket.write(encodeFrame(0x1, buf));
  } catch (_) {}
}

function getRoster(room) {
  return Array.from(room.players.values()).map((p) => ({
    id: p.id,
    username: p.username,
    color: p.color
  }));
}

function broadcastRoom(room, payload, excludeSocket = null) {
  for (const client of room.players.keys()) {
    if (client !== excludeSocket) {
      safeSendJson(client, payload);
    }
  }
}

function parseFrames(buffer) {
  const frames = [];
  let offset = 0;

  while (offset + 2 <= buffer.length) {
    const b0 = buffer[offset];
    const b1 = buffer[offset + 1];
    const fin = (b0 & 0x80) !== 0;
    const opcode = b0 & 0x0f;
    const masked = (b1 & 0x80) !== 0;
    let payloadLen = b1 & 0x7f;
    let headerLen = 2;

    if (payloadLen === 126) {
      if (offset + 4 > buffer.length) break;
      payloadLen = buffer.readUInt16BE(offset + 2);
      headerLen = 4;
    } else if (payloadLen === 127) {
      if (offset + 10 > buffer.length) break;
      payloadLen = Number(buffer.readBigUInt64BE(offset + 2));
      headerLen = 10;
    }

    const maskLen = masked ? 4 : 0;
    const totalLen = headerLen + maskLen + payloadLen;
    if (offset + totalLen > buffer.length) break;

    let data = buffer.subarray(offset + headerLen + maskLen, offset + totalLen);
    if (masked) {
      const mask = buffer.subarray(offset + headerLen, offset + headerLen + 4);
      const unmasked = Buffer.alloc(payloadLen);
      for (let i = 0; i < payloadLen; i++) {
        unmasked[i] = data[i] ^ mask[i % 4];
      }
      data = unmasked;
    }

    frames.push({ fin, opcode, data });
    offset += totalLen;
  }

  return { frames, remaining: buffer.subarray(offset) };
}

const server = http.createServer((req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  if (req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ ok: true, rooms: rooms.size, uptime: Math.floor(process.uptime()) }));
    return;
  }
  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end('ChessX.com 1v1 Single-File Backend Running');
});

server.on('upgrade', (req, socket) => {
  const key = req.headers['sec-websocket-key'];
  if (!key) {
    socket.destroy();
    return;
  }

  const accept = crypto
    .createHash('sha1')
    .update(key + WS_GUID)
    .digest('base64');

  socket.write(
    [
      'HTTP/1.1 101 Switching Protocols',
      'Upgrade: websocket',
      'Connection: Upgrade',
      `Sec-WebSocket-Accept: ${accept}`,
      '\r\n'
    ].join('\r\n')
  );

  const url = new URL(req.url || '/', `http://${req.headers.host || 'localhost'}`);
  const roomCode = (url.searchParams.get('room') || 'default-room').trim().slice(0, 24) || 'default-room';
  const username = (url.searchParams.get('username') || 'Player').trim().slice(0, 24) || 'Player';
  const requestedColor = url.searchParams.get('color') === 'b' ? 'b' : 'w';
  const boardSize = [8, 10, 12].includes(Number(url.searchParams.get('size')))
    ? Number(url.searchParams.get('size'))
    : 8;

  let room = rooms.get(roomCode);
  if (!room) {
    room = createRoom(roomCode);
    room.boardSize = boardSize;
    rooms.set(roomCode, room);
  }

  const takenColors = new Set(Array.from(room.players.values()).map((p) => p.color));
  let assignedColor = requestedColor;
  if (takenColors.has(assignedColor)) {
    assignedColor = takenColors.has('w') ? (takenColors.has('b') ? 'spectator' : 'b') : 'w';
  }

  const player = {
    id: `${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 7)}`,
    username,
    color: assignedColor
  };
  room.players.set(socket, player);

  safeSendJson(socket, {
    type: 'room_joined',
    room: roomCode,
    player,
    boardSize: room.boardSize,
    turn: room.turn,
    moves: room.moves,
    players: getRoster(room)
  });

  broadcastRoom(
    room,
    {
      type: 'player_joined',
      room: roomCode,
      player,
      players: getRoster(room)
    },
    socket
  );

  let rxBuffer = Buffer.alloc(0);

  const cleanup = () => {
    if (!room.players.has(socket)) return;
    room.players.delete(socket);
    broadcastRoom(room, {
      type: 'player_left',
      room: roomCode,
      player,
      players: getRoster(room)
    });
    if (room.players.size === 0) {
      rooms.delete(roomCode);
    }
  };

  socket.on('data', (chunk) => {
    rxBuffer = Buffer.concat([rxBuffer, chunk]);
    const { frames, remaining } = parseFrames(rxBuffer);
    rxBuffer = remaining;

    for (const frame of frames) {
      if (frame.opcode === 0x8) {
        socket.write(encodeFrame(0x8, Buffer.alloc(0)));
        socket.end();
        cleanup();
        return;
      }
      if (frame.opcode === 0x9) {
        socket.write(encodeFrame(0xA, frame.data));
        continue;
      }
      if (frame.opcode !== 0x1 && frame.opcode !== 0x2) continue;

      let data;
      try {
        data = JSON.parse(frame.data.toString('utf8'));
      } catch (_) {
        safeSendJson(socket, { type: 'error', message: 'Invalid JSON payload' });
        continue;
      }

      if (!data || typeof data.type !== 'string') continue;

      if (data.type === 'move8' || data.type === 'move10') {
        if (player.color !== 'w' && player.color !== 'b') {
          safeSendJson(socket, { type: 'error', message: 'Spectators cannot make moves' });
          continue;
        }
        if (room.turn !== player.color) {
          safeSendJson(socket, { type: 'error', message: 'Not your turn' });
          continue;
        }

        room.turn = room.turn === 'w' ? 'b' : 'w';
        room.moves.push({
          type: data.type,
          move: data.move,
          promoType: data.promoType || null,
          zenithForm: data.zenithForm || null,
          by: player.username,
          at: Date.now()
        });

        broadcastRoom(
          room,
          {
            ...data,
            room: roomCode,
            sender: player.username,
            turn: room.turn
          },
          socket
        );
      } else if (data.type === 'resign' || data.type === 'rematch_request' || data.type === 'rematch_accept') {
        if (data.type === 'rematch_accept') {
          room.turn = 'w';
          room.moves = [];
        }
        broadcastRoom(
          room,
          {
            type: data.type,
            room: roomCode,
            sender: player.username,
            turn: room.turn
          },
          socket
        );
      }
    }
  });

  socket.on('close', cleanup);
  socket.on('error', cleanup);
});

server.listen(PORT, () => {
  console.log(`ChessX.com single-file 1v1 backend listening on port ${PORT}`);
});