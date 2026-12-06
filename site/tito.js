// Together In Together Out (TITO) - the queue behind the demo website.
//
// A JavaScript port of tito/tito.py that runs in the browser. Like the ports
// in examples/, it leaves out thread safety and blocking release. Unlike
// them, it raises the Python package's error messages and prints its repr()
// output, so the playground can show what each call returns in Python.
// tests/test_site.py runs it against the real package to keep the two in step.

'use strict';

(function () {
  /** Raised when an operation would violate the TITO invariants. */
  class TitoError extends Error {
    constructor(message) {
      super(message);
      this.name = 'TitoError';
    }
  }

  /**
   * Python's repr() of a group id, member, list, bool, None, number, Group
   * or TitoQueue.
   *
   * A string is shown in single quotes, as Python shows it as long as it
   * holds no quote, backslash or unprintable character. The playground only
   * accepts names made of letters, digits, '.', '_' and '-', so that holds.
   */
  function pyRepr(value) {
    if (value === null || value === undefined) {
      return 'None';
    }
    if (typeof value === 'boolean') {
      return value ? 'True' : 'False';
    }
    if (typeof value === 'string') {
      return `'${value}'`;
    }
    if (Array.isArray(value)) {
      return `[${value.map(pyRepr).join(', ')}]`;
    }
    return String(value);
  }

  /**
   * A set of members that entered the queue together.
   *
   * A group is only ever released as a whole: it departs when, and only
   * when, all of its members are marked ready.
   */
  class Group {
    constructor(groupId, members, sequence = 0) {
      // A bare string iterates character by character, which is never what a
      // caller means by "the members of this group", so say so plainly.
      if (typeof members === 'string') {
        throw new TitoError(
          `group ${pyRepr(groupId)} was given ${pyRepr(members)} as its members; ` +
            `pass a collection such as [${pyRepr(members)}] instead`
        );
      }
      const memberList = Array.from(members);
      if (memberList.length === 0) {
        throw new TitoError(`group ${pyRepr(groupId)} must contain at least one member`);
      }
      // One Map answers membership and carries each member's ready flag.
      const ready = new Map(memberList.map((member) => [member, false]));
      if (ready.size !== memberList.length) {
        const seen = new Set();
        const duplicates = [];
        for (const member of memberList) {
          if (seen.has(member) && !duplicates.includes(member)) {
            duplicates.push(member);
          }
          seen.add(member);
        }
        throw new TitoError(
          `group ${pyRepr(groupId)} contains duplicate members: ${pyRepr(duplicates)}`
        );
      }
      this.groupId = groupId;
      this._members = memberList;
      this._ready = ready;
      this._readyCount = 0;
      this._sequence = sequence;
    }

    /** Arrival order of this group, assigned at admission. */
    get sequence() {
      return this._sequence;
    }

    /** The members of this group, in the order they were admitted. */
    get members() {
      return this._members.slice();
    }

    /** Members already marked ready, in admission order. */
    get readyMembers() {
      return this._members.filter((member) => this._ready.get(member));
    }

    /** Members not yet marked ready, in admission order. */
    get waitingMembers() {
      return this._members.filter((member) => !this._ready.get(member));
    }

    /** How many members have been marked ready. */
    get readyCount() {
      return this._readyCount;
    }

    /** True once every member of the group is ready to depart. */
    get isReady() {
      return this._readyCount === this._members.length;
    }

    /** Number of members, like len(group). */
    get size() {
      return this._members.length;
    }

    /** Whether `member` belongs to this group, like `member in group`. */
    contains(member) {
      return this._ready.has(member);
    }

    /** Mark `member` ready. Returns true if the whole group is ready. */
    markReady(member) {
      if (!this._memberIsReady(member)) {
        this._ready.set(member, true);
        this._readyCount += 1;
      }
      return this.isReady;
    }

    /** Mark `member` as not ready after all, so the group cannot depart. */
    markWaiting(member) {
      if (this._memberIsReady(member)) {
        this._ready.set(member, false);
        this._readyCount -= 1;
      }
    }

    /** Whether `member` is marked ready; refuses anyone not in the group. */
    _memberIsReady(member) {
      if (!this._ready.has(member)) {
        throw new TitoError(
          `${pyRepr(member)} is not a member of group ${pyRepr(this.groupId)}; ` +
            `its members are ${pyRepr(this._members)}`
        );
      }
      return this._ready.get(member);
    }

    /** Python's repr() of the group. */
    toString() {
      const waiting = this.waitingMembers;
      const waitingNote = waiting.length ? `, waiting on ${pyRepr(waiting)}` : '';
      return (
        `Group(group_id=${pyRepr(this.groupId)}, members=${pyRepr(this._members)}, ` +
        `ready=${this._readyCount}/${this._members.length}${waitingNote})`
      );
    }
  }

  /** A queue that admits and releases members group-by-group. */
  class TitoQueue {
    constructor(strictOrder = true) {
      this._strictOrder = Boolean(strictOrder);
      this._groups = new Map(); // group id -> Group, in arrival order
      this._memberIndex = new Map(); // member -> id of the group holding it
      this._sequence = 0;
    }

    /** The ordering policy. Read-only: it is fixed when the queue is made. */
    get strictOrder() {
      return this._strictOrder;
    }

    /** Admit `members` as a single group. All of them enter together. */
    admit(groupId, members) {
      const group = new Group(groupId, members, 0);
      if (this._groups.has(groupId)) {
        throw new TitoError(
          `group ${pyRepr(groupId)} is already in the queue; use a distinct group id`
        );
      }
      const alreadyQueued = group._members.filter((member) => this._memberIndex.has(member));
      if (alreadyQueued.length) {
        const heldBy = alreadyQueued.map(
          (member) => `${pyRepr(member)}: ${pyRepr(this._memberIndex.get(member))}`
        );
        throw new TitoError(
          `members already in the queue: ${pyRepr(alreadyQueued)} ` +
            `(held by {${heldBy.join(', ')}})`
        );
      }
      group._sequence = this._sequence;
      this._sequence += 1;
      this._groups.set(groupId, group);
      for (const member of group._members) {
        this._memberIndex.set(member, groupId);
      }
      return group;
    }

    /** Mark a queued `member` ready. Returns true if its group is ready. */
    markReady(member) {
      return this._holderOf(member).markReady(member);
    }

    /** Mark a queued `member` as not ready after all; its group keeps its place. */
    markWaiting(member) {
      this._holderOf(member).markWaiting(member);
    }

    /** Mark every member of `groupId` ready. */
    markGroupReady(groupId) {
      const group = this._waiting(groupId);
      for (const member of group._members) {
        group.markReady(member);
      }
      return true;
    }

    /** The group a queued `member` belongs to, or null if not queued. */
    groupOf(member) {
      if (!this._memberIndex.has(member)) {
        return null;
      }
      return this._groups.get(this._memberIndex.get(member));
    }

    /** The waiting group admitted as `groupId`, or null if not queued. */
    get(groupId) {
      return this._groups.has(groupId) ? this._groups.get(groupId) : null;
    }

    /** Withdraw a waiting group, ready or not, and return it. */
    cancel(groupId) {
      const group = this._waiting(groupId);
      this._remove(group);
      return group;
    }

    /** Withdraw every waiting group, in arrival order, and return them. */
    clear() {
      const cleared = Array.from(this._groups.values());
      this._groups.clear();
      this._memberIndex.clear();
      return cleared;
    }

    /**
     * The next group that would be released, without releasing it.
     *
     * Strict order only ever looks at the oldest group. Relaxed order takes
     * the oldest group that is ready: the same group the Python package finds
     * through its ready index, which a demo-sized queue has no need for.
     */
    peek() {
      for (const group of this._groups.values()) {
        if (group.isReady) {
          return group;
        }
        if (this._strictOrder) {
          return null;
        }
      }
      return null;
    }

    /** Release the next fully ready group, or null if none can depart. */
    release() {
      const group = this.peek();
      if (group !== null) {
        this._remove(group);
      }
      return group;
    }

    /** Release every group that can currently depart, in order. */
    releaseAll() {
      const released = [];
      for (let group = this.release(); group !== null; group = this.release()) {
        released.push(group);
      }
      return released;
    }

    /** Waiting groups, in arrival order. */
    get groups() {
      return Array.from(this._groups.values());
    }

    /** Number of waiting groups, like len(queue). */
    get size() {
      return this._groups.size;
    }

    /** Whether `member` is waiting in the queue, like `member in queue`. */
    contains(member) {
      return this._memberIndex.has(member);
    }

    /** Python's repr() of the queue. */
    toString() {
      const ready = this.groups.filter((group) => group.isReady).length;
      return (
        `TitoQueue(strict_order=${pyRepr(this._strictOrder)}, ` +
        `groups=${this._groups.size}, ready=${ready})`
      );
    }

    /** The group holding a queued `member`; refuses anyone else. */
    _holderOf(member) {
      const group = this.groupOf(member);
      if (group === null) {
        throw new TitoError(
          `${pyRepr(member)} is not in the queue; admit the group it ` +
            `belongs to first, or it may already have departed`
        );
      }
      return group;
    }

    /** The waiting group admitted as `groupId`; refuses any other id. */
    _waiting(groupId) {
      const group = this.get(groupId);
      if (group === null) {
        throw new TitoError(
          `group ${pyRepr(groupId)} is not in the queue; it was never ` +
            `admitted, or it has already departed`
        );
      }
      return group;
    }

    _remove(group) {
      this._groups.delete(group.groupId);
      for (const member of group._members) {
        this._memberIndex.delete(member);
      }
    }
  }

  const tito = { TitoError, Group, TitoQueue, pyRepr };
  if (typeof module === 'object' && module.exports) {
    module.exports = tito;
  } else {
    window.tito = tito;
  }
})();
