const HEARTBEAT_MS = 2_000;
const DEADLINE_MS = 30_000;
const MAX_IN_FLIGHT_BYTES = 1024 * 1024;

export function openTabTransport({ role, session, onStart, onRecords, onStatus }) {
  const channel = new BroadcastChannel(`quackwire/v1/${session}`);
  const id = crypto.randomUUID();
  let peer = null;
  let started = false;
  let closed = false;
  let touched = Date.now();
  let sent = 0;
  let received = 0;
  const inFlight = new Map();
  let inFlightBytes = 0;

  function post(type, body = {}) {
    channel.postMessage({ ...body, type, from: id, to: peer, role });
  }

  function close(status = 'closed', detail = '') {
    if (closed) return;
    if (peer) post('close');
    closed = true;
    clearInterval(timer);
    channel.close();
    onStatus(status, detail);
  }

  function expired() {
    if (Date.now() - touched < DEADLINE_MS) return false;
    close('timeout');
    return true;
  }

  function start() {
    started = true;
    onStart();
  }

  channel.onmessage = ({ data: msg }) => {
    if (!msg || msg.role !== (role === 'client' ? 'server' : 'client') || expired()) return;
    try {
      if (!peer) {
        if (role === 'server' && msg.type === 'hello' && msg.to === null) {
          peer = msg.from;
          touched = Date.now();
          post('accept');
        } else if (role === 'client' && msg.type === 'accept' && msg.to === id) {
          peer = msg.from;
          touched = Date.now();
          post('start');
          start();
        }
        return;
      }

      if (msg.from !== peer || msg.to !== id) return;
      touched = Date.now();
      switch (msg.type) {
        case 'start':
          if (role === 'server' && !started) start();
          break;
        case 'wire':
          if (!started || msg.seq !== received || !Array.isArray(msg.records)
              || msg.records.some(record => !(record instanceof Uint8Array))) {
            throw new Error('Invalid QMux transport sequence');
          }
          received += 1;
          onRecords(msg.records);
          if (!closed) post('ack', { seq: msg.seq });
          break;
        case 'ack': {
          const bytes = inFlight.get(msg.seq);
          if (bytes !== undefined) {
            inFlightBytes -= bytes;
            inFlight.delete(msg.seq);
          }
          break;
        }
        case 'close':
          peer = null;
          close('peerClosed');
          break;
        case 'heartbeat':
          break;
        default:
          throw new Error('Unknown QMux transport message');
      }
    } catch (error) {
      close('error', error.message);
    }
  };
  channel.onmessageerror = () => close('error', 'BroadcastChannel message could not be decoded');

  const timer = setInterval(() => {
    if (expired()) return;
    if (peer) post('heartbeat');
    else if (role === 'client') post('hello');
  }, HEARTBEAT_MS);
  if (role === 'client') post('hello');

  return {
    send(records) {
      if (closed || expired() || !started || records.length === 0) return;
      const bytes = records.reduce((sum, record) => sum + record.byteLength, 0);
      if (inFlightBytes + bytes > MAX_IN_FLIGHT_BYTES) {
        close('error', 'Peer did not acknowledge QMux records within the 1 MiB send window');
        return;
      }
      inFlight.set(sent, bytes);
      inFlightBytes += bytes;
      post('wire', { records, seq: sent++ });
    },
    close,
  };
}
