import { Inject, Injectable, Logger } from '@nestjs/common';
import { Cron } from '@nestjs/schedule';
import { BSON, Db, Document, ObjectId } from 'mongodb';
import { QueryTypes, Transaction } from 'sequelize';
import { Sequelize } from 'sequelize-typescript';

const outboxTable = 'krph_ticket_assignment_outbox';
const stateTable = 'krph_ticket_assignment_outbox_state';

type Assignee = string | number | null | undefined;
type Assignment = Document & { SupportTicketID: number; assignedTo: Assignee };

type LegacyAssignment = {
  assignedTo?: Assignee;
  AssignedDate?: Date;
  AssigneRoleName?: string;
  AssigneeRoleID?: number | string;
};

export function isSameAssignee(
  current: Assignee,
  requested: Assignee,
): boolean {
  if (current === requested) return true;
  if (typeof current === 'number' && typeof requested === 'string') {
    return String(current) === requested;
  }
  if (typeof current === 'string' && typeof requested === 'number') {
    return current === String(requested);
  }
  return false;
}

@Injectable()
export class TicketAssignmentOutboxService {
  private readonly logger = new Logger(TicketAssignmentOutboxService.name);

  constructor(
    @Inject('MONGO_DB') private readonly db: Db,
    @Inject('SEQUELIZE') private readonly sequelize: Sequelize,
  ) {}

  async lockAndGetAssignee(
    ticketId: number,
    transaction: Transaction,
  ): Promise<{ assignee: Assignee; legacyAssignment?: LegacyAssignment }> {
    const replacements = { ticketId };
    // The unique row serializes assignments for this ticket until SQL commits.
    await this.sequelize.query(
      `INSERT INTO ${stateTable} (ticket_id) VALUES (:ticketId)
       ON DUPLICATE KEY UPDATE ticket_id = ticket_id`,
      { replacements, transaction },
    );
    const [state] = await this.sequelize.query<{
      last_assignee: string | null;
    }>(
      `SELECT last_assignee FROM ${stateTable} WHERE ticket_id = :ticketId FOR UPDATE`,
      { replacements, transaction, type: QueryTypes.SELECT },
    );
    if (state.last_assignee !== null) {
      return { assignee: JSON.parse(state.last_assignee) };
    }

    // The first outbox assignment must still recognize the existing MongoDB assignee.
    const current = await this.db
      .collection<LegacyAssignment>('Ticket_Assignment')
      .findOne(
        { SupportTicketID: ticketId },
        {
          projection: {
            assignedTo: 1,
            AssignedDate: 1,
            AssigneRoleName: 1,
            AssigneeRoleID: 1,
          },
          timeoutMS: 5000,
        },
      );
    return { assignee: current?.assignedTo, legacyAssignment: current };
  }

  async enqueue(
    assignment: Assignment,
    transaction: Transaction,
    overwriteCurrent = false,
  ): Promise<void> {
    const ticketId = assignment.SupportTicketID;
    const payload = BSON.EJSON.stringify({
      assignment,
      historyId: overwriteCurrent ? null : new ObjectId(),
    });
    await this.sequelize.query(
      `INSERT INTO ${outboxTable} (ticket_id, payload) VALUES (:ticketId, :payload)`,
      { replacements: { ticketId, payload }, transaction },
    );
    await this.sequelize.query(
      `UPDATE ${stateTable} SET last_assignee = :lastAssignee WHERE ticket_id = :ticketId`,
      {
        replacements: {
          ticketId,
          lastAssignee: JSON.stringify(assignment.assignedTo ?? null),
        },
        transaction,
      },
    );
  }

  @Cron('*/5 * * * * *', { waitForCompletion: true })
  async syncPendingAssignments(): Promise<void> {
    const pending = await this.sequelize.query<{ id: string }>(
      `SELECT CAST(pending_event.id AS CHAR) AS id
       FROM ${outboxTable} AS pending_event
       WHERE pending_event.synced_at IS NULL AND pending_event.available_at <= CURRENT_TIMESTAMP(3)
         AND NOT EXISTS (
           SELECT 1 FROM ${outboxTable} AS earlier
           WHERE earlier.ticket_id = pending_event.ticket_id
             AND earlier.synced_at IS NULL AND earlier.id < pending_event.id
         )
       ORDER BY pending_event.id
       LIMIT 20`,
      { type: QueryTypes.SELECT },
    );

    for (const { id } of pending) {
      try {
        await this.syncAssignment(id);
      } catch (error) {
        this.logger.error(
          `Could not process assignment outbox event ${id}: ${error.name}`,
        );
      }
    }
  }

  private async syncAssignment(id: string): Promise<void> {
    await this.sequelize.transaction(async (transaction) => {
      const options = { replacements: { id }, transaction };
      const [event] = await this.sequelize.query<{ payload: string }>(
        `SELECT CAST(payload AS CHAR CHARACTER SET utf8mb4) AS payload
         FROM ${outboxTable}
         WHERE id = :id AND synced_at IS NULL AND available_at <= CURRENT_TIMESTAMP(3)
         FOR UPDATE`,
        { ...options, type: QueryTypes.SELECT },
      );
      if (!event) return;

      try {
        const { assignment, historyId } = BSON.EJSON.parse(event.payload) as {
          assignment: Assignment;
          historyId: ObjectId | null;
        };
        const sequence = BSON.Long.fromString(id);
        const { UpdatedDate, ...historyAssignment } = assignment;
        const currentAssignment = {
          ...historyAssignment,
          UpdatedDate,
          _assignmentOutboxId: sequence,
        };
        if (historyId) {
          await this.db.collection('Ticket_Assignment_History').updateOne(
            { _id: historyId },
            {
              $setOnInsert: {
                ...historyAssignment,
                CreatedDate: assignment.AssignedDate,
              },
            },
            { upsert: true, timeoutMS: 5000 },
          );
        }
        await this.db.collection('Ticket_Assignment').updateOne(
          { SupportTicketID: assignment.SupportTicketID },
          [
            {
              $replaceWith: {
                $cond: [
                  {
                    $gt: [sequence, { $ifNull: ['$_assignmentOutboxId', 0] }],
                  },
                  {
                    $mergeObjects: ['$$ROOT', { $literal: currentAssignment }],
                  },
                  '$$ROOT',
                ],
              },
            },
          ],
          { upsert: true, timeoutMS: 5000 },
        );
      } catch (error) {
        this.logger.warn(
          `Retrying assignment outbox event ${id} after ${error.name}`,
        );
        await this.sequelize.query(
          `UPDATE ${outboxTable}
           SET available_at = CURRENT_TIMESTAMP(3) + INTERVAL 30 SECOND
           WHERE id = :id`,
          options,
        );
        return;
      }

      await this.sequelize.query(
        `UPDATE ${outboxTable} SET synced_at = CURRENT_TIMESTAMP(3) WHERE id = :id`,
        options,
      );
    });
  }
}
