import { isSameAssignee } from './ticket-assignment-outbox.service';

describe('isSameAssignee', () => {
  it.each([
    [606, '606'],
    ['606', 606],
    ['user-1', 'user-1'],
  ])('recognizes the same assignee for %p and %p', (current, requested) => {
    expect(isSameAssignee(current, requested)).toBe(true);
  });

  it.each([
    [606, '607'],
    [606, '0606'],
    ['user-1', 'user-2'],
    [null, 'null'],
    [undefined, 'undefined'],
  ])('keeps distinct values %p and %p separate', (current, requested) => {
    expect(isSameAssignee(current, requested)).toBe(false);
  });
});
