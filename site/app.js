// The playground on the demo website. It drives the queue in tito.js, and
// logs the Python call behind each click together with what Python returns.

'use strict';

(function () {
  const { TitoError, TitoQueue, pyRepr } = window.tito;

  // Names the playground accepts: pyRepr() quotes them exactly as Python's
  // repr() does, and in double quotes they are valid Python string literals.
  const NAME = /^[\p{L}\p{M}\p{N}_.-]{1,24}$/u;

  // The README's opening diagram: ann and cy are ready, bob is not.
  const SAMPLE = [
    { id: 'party-1', members: ['ann', 'bob'], ready: ['ann'] },
    { id: 'party-2', members: ['cy'], ready: ['cy'] },
  ];

  const byId = (id) => document.getElementById(id);
  const form = byId('admit-form');
  const groupIdInput = byId('group-id');
  const membersInput = byId('members');
  const lane = byId('queue-lane');
  const transcript = byId('transcript');

  let queue;
  let departures; // { group, how } for each group that left, oldest first

  const literal = (name) => `"${name}"`;
  const literalList = (names) => `[${names.map(literal).join(', ')}]`;
  const list = (names) => names.join(', ');
  const count = (n, noun) => `${n} ${noun}${n === 1 ? '' : 's'}`;
  const isStrict = () => document.querySelector('input[name="policy"]:checked').value === 'strict';

  function el(tag, className, text) {
    const node = document.createElement(tag);
    if (className) {
      node.className = className;
    }
    if (text !== undefined) {
      node.textContent = text;
    }
    return node;
  }

  function announce(message) {
    byId('status').textContent = message;
  }

  function setFormError(message) {
    byId('admit-error').textContent = message;
  }

  /** Add a line of Python to the transcript, with an optional comment line. */
  function log(code, comment, isError) {
    transcript.append(el('span', 'code', `${code}\n`));
    if (comment !== undefined) {
      transcript.append(el('span', isError ? 'comment error' : 'comment', `${comment}\n`));
    }
    const scroller = transcript.parentElement;
    scroller.scrollTop = scroller.scrollHeight;
  }

  /**
   * Make one queue call and log it with what it returns. Hands back
   * { result }, or { error } if the call raised a TitoError.
   */
  function call(code, action) {
    try {
      const result = action();
      log(code, `# → ${pyRepr(result)}`);
      return { result };
    } catch (error) {
      if (!(error instanceof TitoError)) {
        throw error;
      }
      log(code, `# ✗ TitoError: ${error.message}`, true);
      return { error };
    }
  }

  /** Why release() found nothing to release. */
  function whyNothingDeparts() {
    const groups = queue.groups;
    if (groups.length === 0) {
      return 'The queue is empty.';
    }
    if (!queue.strictOrder) {
      return 'No group has every member ready yet.';
    }
    const head = groups[0];
    const held = groups.filter((group) => group.isReady).map((group) => group.groupId);
    let why = `${head.groupId} is first in line and still waiting on ${list(head.waitingMembers)}.`;
    if (held.length) {
      why += ` Strict order keeps ${list(held)} behind it.`;
    }
    return why;
  }

  function describe() {
    const next = queue.peek();
    return next ? `${next.groupId} is next to depart.` : whyNothingDeparts();
  }

  /** The first party-N id that is not waiting and has not left. */
  function nextGroupId() {
    let highest = 0;
    for (const group of queue.groups.concat(departures.map((departure) => departure.group))) {
      const match = /^party-(\d{1,6})$/.exec(group.groupId);
      if (match) {
        highest = Math.max(highest, Number(match[1]));
      }
    }
    return `party-${highest + 1}`;
  }

  function button(text, className, data) {
    const node = el('button', className, text);
    node.type = 'button';
    Object.assign(node.dataset, data);
    return node;
  }

  function renderCard(group, next, head) {
    const card = el('li', 'card');
    card.dataset.group = group.groupId;
    let badge = 'Waiting';
    if (group === next) {
      card.classList.add('is-next');
      badge = 'Next to depart';
    } else if (group.isReady) {
      card.classList.add('is-ready');
      badge = queue.strictOrder && !head.isReady ? `Ready, blocked by ${head.groupId}` : 'Ready';
    }

    const title = el('h4', 'card-title', group.groupId);
    title.id = `group-${group.sequence}`;
    const top = el('div', 'card-top');
    top.append(title, el('span', 'badge', badge));

    const waiting = group.waitingMembers;
    const progress = `ready ${group.readyCount}/${group.size}`;
    const meta = el('p', 'card-meta', waiting.length ? `${progress} · waiting on ${list(waiting)}` : progress);

    const chips = el('ul', 'chips');
    for (const member of group.members) {
      const ready = !waiting.includes(member);
      const chip = button('', 'chip', { member, focus: `member:${member}` });
      chip.setAttribute('aria-pressed', String(ready));
      chip.title = ready ? `Mark ${member} waiting again` : `Mark ${member} ready`;
      const tick = el('span', 'tick', ready ? '✓' : '·');
      tick.setAttribute('aria-hidden', 'true');
      chip.append(tick, member);
      const item = el('li');
      item.append(chip);
      chips.append(item);
    }

    const actions = el('div', 'card-actions');
    for (const [text, action] of [['All ready', 'ready'], ['Cancel', 'cancel']]) {
      const control = button(text, 'button small', { action, focus: `${action}:${group.groupId}` });
      control.setAttribute('aria-describedby', title.id);
      actions.append(control);
    }

    card.append(top, meta, chips, actions);
    return card;
  }

  function renderDeparture({ group, how }) {
    const item = el('li', `departure ${how}`);
    const state = how === 'released' ? how : `${how} at ${group.readyCount}/${group.size} ready`;
    item.append(el('strong', '', group.groupId), ' ', el('span', 'how', state), ` ${list(group.members)}`);
    return item;
  }

  function render() {
    // Re-rendering replaces the cards, so put focus back where it was.
    const active = document.activeElement;
    const focusKey = active && active.dataset ? active.dataset.focus : undefined;

    const groups = queue.groups;
    const next = queue.peek();
    lane.replaceChildren(...groups.map((group) => renderCard(group, next, groups[0])));
    byId('queue-empty').hidden = groups.length > 0;
    byId('queue-repr').textContent = String(queue);
    byId('departed').replaceChildren(...departures.map(renderDeparture));
    byId('departed-empty').hidden = departures.length > 0;

    if (focusKey !== undefined) {
      const target = Array.from(lane.querySelectorAll('button')).find(
        (node) => node.dataset.focus === focusKey
      );
      (target || byId('queue-title')).focus();
    }
  }

  /** Start a new queue holding `groups`, with their `ready` members marked. */
  function start(strictOrder, groups) {
    queue = new TitoQueue(strictOrder);
    departures = [];
    transcript.textContent = '';
    log('from tito import TitoQueue');
    log(`queue = TitoQueue(strict_order=${pyRepr(strictOrder)})`);
    for (const group of groups) {
      call(`queue.admit(${literal(group.id)}, ${literalList(group.members)})`, () =>
        queue.admit(group.id, group.members)
      );
    }
    for (const group of groups) {
      for (const member of group.ready) {
        call(`queue.mark_ready(${literal(member)})`, () => queue.markReady(member));
      }
    }
    groupIdInput.value = nextGroupId();
    setFormError('');
    render();
  }

  function depart(groups, how) {
    for (const group of groups) {
      departures.push({ group, how });
    }
  }

  form.addEventListener('submit', (event) => {
    event.preventDefault();
    const groupId = groupIdInput.value.trim();
    const members = membersInput.value.split(/[\s,]+/).filter(Boolean);
    const invalid = [groupId].concat(members).find((name) => !NAME.test(name));
    if (invalid !== undefined) {
      setFormError(
        invalid === ''
          ? 'Enter a group id.'
          : `“${invalid}” is not a name the playground accepts: use up to 24 letters, digits, “.”, “_” or “-”.`
      );
      (invalid === groupId ? groupIdInput : membersInput).focus();
      return;
    }
    const { error } = call(`queue.admit(${literal(groupId)}, ${literalList(members)})`, () =>
      queue.admit(groupId, members)
    );
    if (error) {
      setFormError(`TitoError: ${error.message}`);
      announce('');
    } else {
      setFormError('');
      membersInput.value = '';
      groupIdInput.value = nextGroupId();
      announce(`Admitted ${groupId} with ${list(members)}.`);
    }
    render();
  });

  lane.addEventListener('click', (event) => {
    const control = event.target.closest('button');
    if (!control) {
      return;
    }
    const groupId = control.closest('[data-group]').dataset.group;
    const { member, action } = control.dataset;
    if (member !== undefined) {
      const group = queue.groupOf(member);
      if (group.waitingMembers.includes(member)) {
        const { result } = call(`queue.mark_ready(${literal(member)})`, () => queue.markReady(member));
        announce(
          result
            ? `${member} is ready, so all of ${groupId} is ready. ${describe()}`
            : `${member} is ready. ${groupId} is still waiting on ${list(group.waitingMembers)}.`
        );
      } else {
        call(`queue.mark_waiting(${literal(member)})`, () => queue.markWaiting(member));
        announce(`${member} is waiting again: ${groupId} keeps its place, but cannot depart without them.`);
      }
    } else if (action === 'ready') {
      call(`queue.mark_group_ready(${literal(groupId)})`, () => queue.markGroupReady(groupId));
      announce(`Every member of ${groupId} is ready. ${describe()}`);
    } else if (action === 'cancel') {
      const { result } = call(`queue.cancel(${literal(groupId)})`, () => queue.cancel(groupId));
      depart([result], 'cancelled');
      announce(`${groupId} was withdrawn whole, with ${result.readyCount} of ${count(result.size, 'member')} ready.`);
    }
    render();
  });

  byId('release').addEventListener('click', () => {
    const { result } = call('queue.release()', () => queue.release());
    if (result) {
      depart([result], 'released');
      announce(`${result.groupId} departed with ${list(result.members)}.`);
    } else {
      announce(`release() returned None. ${whyNothingDeparts()}`);
    }
    render();
  });

  byId('release-all').addEventListener('click', () => {
    const { result } = call('queue.release_all()', () => queue.releaseAll());
    depart(result, 'released');
    announce(
      result.length
        ? `Released ${count(result.length, 'group')}: ${list(result.map((group) => group.groupId))}.`
        : `release_all() returned []. ${whyNothingDeparts()}`
    );
    render();
  });

  byId('peek').addEventListener('click', () => {
    const { result } = call('queue.peek()', () => queue.peek());
    announce(result ? `${result.groupId} is next to depart.` : `peek() returned None. ${whyNothingDeparts()}`);
  });

  byId('clear').addEventListener('click', () => {
    const { result } = call('queue.clear()', () => queue.clear());
    depart(result, 'cleared');
    announce(
      result.length
        ? `Withdrew ${count(result.length, 'group')}: ${list(result.map((group) => group.groupId))}.`
        : 'The queue was already empty.'
    );
    render();
  });

  byId('start-over').addEventListener('click', () => {
    start(isStrict(), SAMPLE);
    announce(`Started over with the sample groups. ${describe()}`);
  });

  for (const radio of document.querySelectorAll('input[name="policy"]')) {
    radio.addEventListener('change', () => {
      const groups = queue.groups.map((group) => ({
        id: group.groupId,
        members: group.members,
        ready: group.readyMembers,
      }));
      start(isStrict(), groups);
      announce(
        `${isStrict() ? 'Strict' : 'Relaxed'} order: a new queue holds the same ` +
          `${count(groups.length, 'waiting group')}. ${describe()}`
      );
    });
  }

  start(isStrict(), SAMPLE);
  announce(describe());
  byId('playground-app').hidden = false;
})();
