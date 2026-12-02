// Yakro City Life - couche réseau (client). Fournit au jeu l'objet "room" via window.claude.use("room").
(function () {
  var R = null;
  function makeRoom() {
    var H = { peers: [], chat: [] }, P = new Map(), id = null, ws = null, mine = {}, tries = 0, pend = false, rdy;
    var ready = new Promise(function (r) { rdy = r; });
    function list() {
      var a = [];
      if (id) a.push({ peer: id, isMe: true, kind: 'viewer', presence: mine });
      P.forEach(function (pr, k) { a.push({ peer: k, isMe: false, kind: 'viewer', presence: pr }); });
      return a;
    }
    function fire() {
      if (pend) return; pend = true;
      setTimeout(function () { pend = false; var c = { peers: list() }; H.peers.forEach(function (f) { try { f(c); } catch (e) { } }); }, 50);
    }
    function send(o) { if (ws && ws.readyState === 1) { ws.send(JSON.stringify(o)); return true; } return false; }
    function open() {
      ws = new WebSocket((location.protocol === 'https:' ? 'wss://' : 'ws://') + location.host + '/ws');
      ws.onopen = function () { tries = 0; if (Object.keys(mine).length) send({ t: 'pres', d: mine }); };
      ws.onmessage = function (e) {
        var m; try { m = JSON.parse(e.data); } catch (x) { return; }
        if (m.t === 'welcome') { id = m.id; P.clear(); for (var k in m.peers) if (k !== id) P.set(k, m.peers[k]); rdy(api); fire(); }
        else if (m.t === 'state') { for (var q in m.u) if (q !== id) P.set(q, m.u[q]); (m.l || []).forEach(function (z) { P.delete(z); }); fire(); }
        else if (m.t === 'chat') { var c = { peer: m.peer, isMe: m.peer === id, data: m.d }; H.chat.forEach(function (f) { try { f(c); } catch (x) { } }); }
      };
      ws.onclose = function () { id = null; P.clear(); fire(); setTimeout(open, Math.min(10000, 500 * Math.pow(2, tries++))); };
      ws.onerror = function () { };
    }
    var api = {
      onPeers: function (f) { H.peers.push(f); fire(); },
      on: function (t, f) { (H[t] = H[t] || []).push(f); },
      presence: function (o) { mine = o; send({ t: 'pres', d: o }); return Promise.resolve(); },
      emit: function (t, d) { if (t === 'chat') send({ t: 'chat', d: d }); return Promise.resolve(); },
      peers: list
    };
    open();
    return ready;
  }
  window.claude = { use: function (n) { if (n !== 'room') return Promise.resolve(null); return R || (R = makeRoom()); } };
})();
