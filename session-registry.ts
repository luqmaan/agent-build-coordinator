'use strict';

class SessionRegistry {
  constructor() {
    this.sessions = new Map();
    this.socketCounter = 0;
  }

  add(socket) {
    const socketId = ++this.socketCounter;
    this.sessions.set(socketId, {
      socket,
      session: null,
      pid: null,
      observer: false,
      connectedAt: Date.now(),
      lastActivity: Date.now(),
      editingFiles: new Set(),
    });
    return socketId;
  }

  get(socketId) {
    return this.sessions.get(socketId) || null;
  }

  remove(socketId) {
    const session = this.sessions.get(socketId) || null;
    this.sessions.delete(socketId);
    return session;
  }

  clear() {
    this.sessions.clear();
  }

  register(socketId, msg = {}) {
    const sess = this.get(socketId);
    if (!sess) return null;
    sess.session = msg.session || `anon-${socketId}`;
    sess.pid = msg.pid || null;
    sess.observer = !!msg.observer;
    sess.lastActivity = Date.now();
    return sess;
  }

  touch(socketId) {
    const sess = this.get(socketId);
    if (sess) sess.lastActivity = Date.now();
  }

  addFileEdit(socketId, file) {
    const sess = this.get(socketId);
    if (!sess || !file) return;
    sess.editingFiles.add(file);
    if (sess.editingFiles.size > 30) {
      const arr = [...sess.editingFiles];
      sess.editingFiles = new Set(arr.slice(-30));
    }
  }

  activeCount() {
    let count = 0;
    for (const [, sess] of this.sessions) {
      if (sess.session && !sess.observer) count++;
    }
    return count;
  }

  list() {
    const list = [];
    for (const [, sess] of this.sessions) {
      if (sess.session && !sess.observer) {
        list.push({
          session: sess.session,
          pid: sess.pid,
          connectedAt: sess.connectedAt,
          editingFiles: [...sess.editingFiles],
          lastActivity: sess.lastActivity,
        });
      }
    }
    return list;
  }

  entries() {
    return this.sessions.entries();
  }

  conflictsForFile(socketId, file) {
    const warnings = [];
    for (const [otherId, otherSess] of this.sessions) {
      if (otherId === socketId || !otherSess.session || otherSess.observer) continue;
      if (otherSess.editingFiles.has(file)) {
        warnings.push({ socketId: otherId, session: otherSess.session });
      }
    }
    return warnings;
  }

  conflictsForPush(socketId, files = []) {
    const fileSet = new Set(files);
    const warnings = [];
    for (const [otherId, otherSess] of this.sessions) {
      if (otherId === socketId || !otherSess.session || otherSess.observer) continue;
      const overlap = [...otherSess.editingFiles].filter((file) => fileSet.has(file));
      if (overlap.length > 0) {
        warnings.push({
          socketId: otherId,
          session: otherSess.session,
          files: overlap,
        });
      }
    }
    return warnings;
  }
}

module.exports = { SessionRegistry };
