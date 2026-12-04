import { Logger } from '@nestjs/common';
import { BSON, Db } from 'mongodb';
import { Transaction } from 'sequelize';
import { Sequelize } from 'sequelize-typescript';
import { TicketRoleMappingOutboxService } from './ticket-role-mapping-outbox.service';

describe('TicketRoleMappingOutboxService', () => {
  const event = {
    review: { SupportTicketID: 42, TicketAssignedReviewHistoryID: 1009 },
    roleUser: {
      SupportTicketID: 42,
      TicketAssignedReviewHistoryID: 1009,
      TicketRoleUserID: 606,
      ToRole: 'STATEADMIN',
      UserID: 'user-1',
    },
  };

  function createWorker(initiallyReady = true) {
    let ready = initiallyReady;
    const query = jest.fn(async (sql: string, _options) => {
      if (sql.includes('CAST(pending_event.id'))
        return ready ? [{ id: '1' }] : [];
      if (sql.includes('CAST(payload AS CHAR'))
        return [{ payload: BSON.EJSON.stringify(event) }];
      if (sql.includes('SET synced_at') || sql.includes('SET available_at'))
        ready = false;
      return [];
    });
    const collections: string[] = [];
    const updateOne = jest.fn(async (_filter, _update, _options) => undefined);
    const session = {
      withTransaction: jest.fn(async (write: () => Promise<void>) => write()),
    };
    const db = {
      command: jest.fn(async () => ({ setName: 'test-replica-set' })),
      client: { withSession: (useSession) => useSession(session) },
      collection: (name: string) => {
        collections.push(name);
        return { updateOne };
      },
    };
    const sequelize = { query, transaction: (work) => work({}) };
    const worker = new TicketRoleMappingOutboxService(
      db as unknown as Db,
      sequelize as unknown as Sequelize,
    );
    return {
      worker,
      query,
      updateOne,
      collections,
      session,
      makeEventReady: () => {
        ready = true;
      },
      wasMarkedSynced: () =>
        query.mock.calls.some(([sql]) => sql.includes('SET synced_at')),
    };
  }

  beforeEach(() => {
    jest.useFakeTimers();
    jest.spyOn(Logger.prototype, 'warn').mockImplementation(() => undefined);
  });

  afterEach(() => {
    jest.clearAllTimers();
    jest.useRealTimers();
    jest.restoreAllMocks();
  });

  it('writes both SQL-linked records in one MongoDB session on an assignment signal', async () => {
    const { worker, updateOne, collections, session, wasMarkedSynced } =
      createWorker();
    worker.requestSync();
    await jest.advanceTimersByTimeAsync(0);

    expect(collections).toEqual([
      'support_ticket_assigned_role_user_master',
      'support_ticket_assigned_review_master',
    ]);
    expect(session.withTransaction).toHaveBeenCalledTimes(1);
    expect(
      updateOne.mock.calls.every(
        ([, , options]) => options.session === session,
      ),
    ).toBe(true);
    expect(updateOne).toHaveBeenLastCalledWith(
      { TicketAssignedReviewHistoryID: 1009 },
      { $setOnInsert: expect.objectContaining(event.review) },
      { session, upsert: true },
    );
    expect(wasMarkedSynced()).toBe(true);
  });

  it('keeps a failed mapping pending and replays the transaction on retry', async () => {
    const {
      worker,
      query,
      updateOne,
      session,
      makeEventReady,
      wasMarkedSynced,
    } = createWorker();
    updateOne
      .mockImplementationOnce(async () => undefined)
      .mockRejectedValueOnce(new Error('mapping write failed'));
    worker.requestSync();
    await jest.advanceTimersByTimeAsync(0);

    expect(
      query.mock.calls.some(([sql]) => sql.includes('SET available_at')),
    ).toBe(true);
    expect(wasMarkedSynced()).toBe(false);
    makeEventReady();
    await jest.advanceTimersByTimeAsync(30000);

    expect(session.withTransaction).toHaveBeenCalledTimes(2);
    expect(updateOne.mock.calls[2][0]).toEqual({ TicketRoleUserID: 606 });
    expect(wasMarkedSynced()).toBe(true);
  });

  it('enqueues the role-sync payload in the separate table using the caller transaction', async () => {
    const { worker, query, session } = createWorker();
    const transaction = {} as Transaction;

    await worker.enqueue(42, event, transaction);

    expect(query).toHaveBeenCalledWith(
      expect.stringContaining('INSERT INTO krph_ticket_role_mapping_outbox'),
      {
        replacements: { ticketId: 42, payload: BSON.EJSON.stringify(event) },
        transaction,
      },
    );
    expect(session.withTransaction).not.toHaveBeenCalled();
  });

  it('drains pending role-mapping events at startup', async () => {
    const { worker, session } = createWorker();
    worker.onApplicationBootstrap();
    await jest.advanceTimersByTimeAsync(0);
    expect(session.withTransaction).toHaveBeenCalledTimes(1);
  });

  it('recovers an event committed without a wake-up while the worker is idle', async () => {
    const { worker, session, makeEventReady, wasMarkedSynced } =
      createWorker(false);
    worker.onApplicationBootstrap();
    await jest.advanceTimersByTimeAsync(0);
    expect(session.withTransaction).not.toHaveBeenCalled();

    makeEventReady();
    await jest.advanceTimersByTimeAsync(30000);
    expect(session.withTransaction).toHaveBeenCalledTimes(1);
    expect(wasMarkedSynced()).toBe(true);
  });

  it('cancels idle recovery on shutdown', async () => {
    const { worker, query } = createWorker(false);
    worker.onApplicationBootstrap();
    await jest.advanceTimersByTimeAsync(0);
    query.mockClear();

    worker.onModuleDestroy();
    await jest.advanceTimersByTimeAsync(30000);
    expect(query).not.toHaveBeenCalled();
  });
});
