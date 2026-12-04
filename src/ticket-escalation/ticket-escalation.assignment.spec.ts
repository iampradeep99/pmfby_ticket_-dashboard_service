import { TicketEscalationService } from './ticket-escalation.service';

jest.mock('../commonServices/utilService', () => ({ UtilService: jest.fn() }));
jest.mock('../commonServices/redisWrapper', () => ({
  RedisWrapper: jest.fn(),
}));
jest.mock('../mail/mail.service', () => ({ MailService: jest.fn() }));
jest.mock('../commonServices/logger', () => jest.fn());
jest.mock('../environment/config', () => ({}));

describe('TicketEscalationService assignment', () => {
  const payload = {
    ticketIds: '10',
    assignedBy: 'agent',
    assignedTo: 'assignee',
    assignToName: 'Assignee',
    roleName: 2,
    districtID: 'AB123',
    stateID: '1',
    hasDocument: 1,
  };
  const review = {
    SupportTicketID: 10,
    TicketAssignedReviewHistoryID: 100,
    HasDocument: 1,
  };
  const roleUser = {
    TicketRoleUserID: 200,
    TicketAssignedReviewHistoryID: 100,
    UserID: 'assignee',
  };

  function createService() {
    const service = Object.create(
      TicketEscalationService.prototype,
    ) as TicketEscalationService;
    const transaction = {};
    const outbox = {
      lockAndGetAssignee: jest
        .fn<Promise<object>, [number, object]>()
        .mockResolvedValue({}),
      enqueue: jest.fn(),
    };
    const mappingOutbox = {
      getLatestSyncedRecords: jest.fn(),
      enqueue: jest.fn(),
      requestSync: jest.fn(),
    };
    const query = jest.fn(
      async (sql: string, _options: object): Promise<(number | object)[]> => {
        if (sql.includes('FROM district_master'))
          return [{ DistrictMasterID: 123 }];
        if (sql.includes('INSERT INTO support_ticket_assigned_review_master'))
          return [100];
        if (
          sql.includes('INSERT INTO support_ticket_assigned_role_user_master')
        )
          return [200];
        if (sql.includes('SELECT * FROM support_ticket_assigned_review_master'))
          return [review];
        if (
          sql.includes('SELECT * FROM support_ticket_assigned_role_user_master')
        )
          return [roleUser];
        return [];
      },
    );
    const sendSMS = jest.fn();
    Object.assign(service, {
      db: {
        collection: () => ({
          findOne: ({ SupportTicketID }) =>
            SupportTicketID === 10 ? { SupportTicketNo: 'T-10' } : null,
        }),
      },
      sequelize: { query, transaction: async (run) => run(transaction) },
      assignmentOutbox: outbox,
      roleMappingOutbox: mappingOutbox,
      sendSMSToUser: sendSMS,
    });
    return { service, transaction, query, outbox, mappingOutbox, sendSMS };
  }

  it('writes the review, role user and both outbox events in the same transaction', async () => {
    const { service, transaction, query, outbox, mappingOutbox } =
      createService();

    const result = await service.AssignTicketService({
      ...payload,
      ticketIds: '10,20',
    });

    expect(result.data).toEqual({
      totalTickets: 2,
      successCount: 1,
      failedCount: 1,
      details: [
        expect.objectContaining({ ticketId: 10, reasonCode: 'ASSIGNED' }),
        expect.objectContaining({
          ticketId: 20,
          reasonCode: 'TICKET_NOT_FOUND',
        }),
      ],
    });
    expect(query).toHaveBeenCalledWith(
      expect.stringContaining(
        'INSERT INTO support_ticket_assigned_review_master',
      ),
      expect.objectContaining({
        replacements: expect.objectContaining({ hasDocument: 1 }),
        transaction,
      }),
    );
    expect(query).toHaveBeenCalledWith(
      expect.stringContaining(
        'INSERT INTO support_ticket_assigned_role_user_master',
      ),
      expect.objectContaining({
        replacements: expect.objectContaining({ districtId: 123 }),
        transaction,
      }),
    );
    expect(outbox.enqueue).toHaveBeenCalledWith(
      expect.objectContaining({ SupportTicketID: 10 }),
      transaction,
      false,
    );
    expect(mappingOutbox.enqueue).toHaveBeenCalledWith(
      10,
      { review, roleUser },
      transaction,
    );
  });

  it('updates the linked review and mapping for an existing same-role assignment', async () => {
    const { service, transaction, outbox, mappingOutbox, query, sendSMS } =
      createService();
    outbox.lockAndGetAssignee.mockResolvedValue({ assignee: 'assignee' });
    query.mockImplementationOnce(async () => [{ DistrictMasterID: 123 }]);
    query.mockImplementationOnce(async () => [
      {
        reviewId: 100,
        TicketRoleUserID: 200,
        UserID: 'assignee',
        ToRole: 'STATEUSER',
        assigneeCount: 1,
      },
    ]);

    const result = await service.AssignTicketService(payload);

    expect(result.data.details[0].reasonCode).toBe('ASSIGNMENT_UPDATED');
    expect(query).toHaveBeenCalledWith(
      expect.stringContaining('UPDATE support_ticket_assigned_review_master'),
      expect.objectContaining({
        replacements: expect.objectContaining({
          reviewId: 100,
          hasDocument: 1,
        }),
        transaction,
      }),
    );
    expect(mappingOutbox.enqueue).toHaveBeenCalledWith(
      10,
      { review, roleUser, overwriteExisting: true },
      transaction,
    );
    expect(outbox.enqueue).toHaveBeenCalledWith(
      expect.objectContaining({ SupportTicketID: 10 }),
      transaction,
      true,
    );
    expect(sendSMS).not.toHaveBeenCalled();
  });

  it('keeps the original assignment date and avoids duplicate history for a legacy UAT assignment', async () => {
    const { service, transaction, outbox, mappingOutbox, sendSMS } =
      createService();
    const assignedDate = new Date('2026-01-01T00:00:00Z');
    outbox.lockAndGetAssignee.mockResolvedValue({
      assignee: 'assignee',
      legacyAssignment: { AssigneeRoleID: 2, AssignedDate: assignedDate },
    });

    const result = await service.AssignTicketService(payload);

    expect(result.data.details[0].reasonCode).toBe('ASSIGNMENT_UPDATED');
    expect(outbox.enqueue).toHaveBeenCalledWith(
      expect.objectContaining({ AssignedDate: assignedDate }),
      transaction,
      true,
    );
    expect(mappingOutbox.enqueue).toHaveBeenCalledWith(
      10,
      { review, roleUser },
      transaction,
    );
    expect(sendSMS).not.toHaveBeenCalled();
  });
});
