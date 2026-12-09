import {
  Inject,
  Injectable,
  Logger,
  OnApplicationBootstrap,
  OnModuleDestroy,
} from '@nestjs/common';
import { BSON, Db, Document, UpdateOptions } from 'mongodb';
import { QueryTypes, Transaction } from 'sequelize';
import { Sequelize } from 'sequelize-typescript';

const outboxTable = 'krishi_rakshak_pro.krph_ticket_role_mapping_outbox';
const recoveryIntervalSeconds = 30;
const retryDelaySeconds = 30;

export type AssignmentReviewRecords = {
  review: Document & { TicketAssignedReviewHistoryID: number };
  roleUser: Document & { TicketRoleUserID: number };
  overwriteExisting?: true;
};

@Injectable()
export class TicketRoleMappingOutboxService
  implements OnApplicationBootstrap, OnModuleDestroy
{
  private readonly logger = new Logger(TicketRoleMappingOutboxService.name);
  private syncRequested = false;
  private syncRunning = false;
  private stopped = false;
  private recoveryTimer?: ReturnType<typeof setTimeout>;

  constructor(
    @Inject('MONGO_DB') private readonly db: Db,
    @Inject('SEQUELIZE') private readonly sequelize: Sequelize,
  ) {}

  async enqueue(
    ticketId: number,
    reviewRecords: AssignmentReviewRecords,
    transaction: Transaction,
    restoredFromReviewId?: number,
  ): Promise<void> {
    const payload = BSON.EJSON.stringify(
      restoredFromReviewId === undefined
        ? reviewRecords
        : { ...reviewRecords, restoredFromReviewId },
    );
    await this.sequelize.query(
      `INSERT INTO ${outboxTable} (ticket_id, payload) VALUES (:ticketId, :payload)`,
      { replacements: { ticketId, payload }, transaction },
    );
  }

  async getLatestSyncedRecords(
    ticketId: number,
    transaction: Transaction,
  ): Promise<AssignmentReviewRecords | undefined> {
    const [event] = await this.sequelize.query<{
      payload: string;
      synced_at: Date | null;
    }>(
      `SELECT CAST(payload AS CHAR CHARACTER SET utf8mb4) AS payload, synced_at
       FROM ${outboxTable}
       WHERE ticket_id = :ticketId
       ORDER BY id DESC LIMIT 1`,
      {
        replacements: { ticketId },
        transaction,
        type: QueryTypes.SELECT,
      },
    );
    if (event?.synced_at) {
      return BSON.EJSON.parse(event.payload) as AssignmentReviewRecords;
    }
  }

  async isRestoredReview(
    ticketId: number,
    reviewId: number,
    transaction: Transaction,
  ): Promise<boolean> {
    const [event] = await this.sequelize.query<{ id: number }>(
      `SELECT id FROM ${outboxTable}
       WHERE ticket_id = :ticketId
         AND JSON_EXTRACT(payload, '$.restoredFromReviewId') IS NOT NULL
         AND JSON_UNQUOTE(JSON_EXTRACT(payload, '$.review.TicketAssignedReviewHistoryID')) = :reviewId
       LIMIT 1`,
      {
        replacements: { ticketId, reviewId: String(reviewId) },
        transaction,
        type: QueryTypes.SELECT,
      },
    );
    return Boolean(event);
  }

  onApplicationBootstrap(): void {
    this.requestSync();
  }

  onModuleDestroy(): void {
    this.stopped = true;
    clearTimeout(this.recoveryTimer);
  }

  requestSync(): void {
    if (this.stopped) return;
    clearTimeout(this.recoveryTimer);
    this.syncRequested = true;
    if (!this.syncRunning) void this.drainOutbox();
  }

  private async drainOutbox(): Promise<void> {
    this.syncRunning = true;
    try {
      while (this.syncRequested && !this.stopped) {
        this.syncRequested = false;
        await this.syncPendingMappings();
      }
    } catch (error) {
      this.logger.error(`Could not drain role-mapping outbox: ${error.name}`);
    } finally {
      this.syncRunning = false;
      this.scheduleRecovery();
    }
  }

  private scheduleRecovery(): void {
    if (this.stopped) return;
    // Recheck even an empty outbox in case another process committed without signaling.
    this.recoveryTimer = setTimeout(
      () => this.requestSync(),
      recoveryIntervalSeconds * 1000,
    );
    this.recoveryTimer.unref();
  }

  private async syncPendingMappings(): Promise<void> {
    while (!this.stopped) {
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

      if (pending.length === 0) return;
      for (const { id } of pending) {
        if (this.stopped) return;
        await this.syncMapping(id);
      }
    }
  }

  private async syncMapping(id: string): Promise<void> {
    await this.sequelize.transaction(async (transaction) => {
      const options = { replacements: { id }, transaction };
      const [event] = await this.sequelize.query<{ payload: string }>(
        `SELECT CAST(payload AS CHAR CHARACTER SET utf8mb4) AS payload FROM ${outboxTable}
         WHERE id = :id AND synced_at IS NULL AND available_at <= CURRENT_TIMESTAMP(3)
         FOR UPDATE`,
        { ...options, type: QueryTypes.SELECT },
      );
      if (!event) return;

      try {
        const records = BSON.EJSON.parse(
          event.payload,
        ) as AssignmentReviewRecords;
        await this.writeMapping(records);
      } catch (error) {
        this.logger.warn(
          `Retrying role-mapping outbox event ${id} after ${error.name}`,
        );
        await this.sequelize.query(
          `UPDATE ${outboxTable}
           SET available_at = CURRENT_TIMESTAMP(3) + INTERVAL ${retryDelaySeconds} SECOND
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

  private async writeMapping(records: AssignmentReviewRecords): Promise<void> {
    const topology = await this.db.command({ hello: 1 }, { timeoutMS: 5000 });
    const syncedAt = new Date();

    if (topology.setName || topology.msg === 'isdbgrid') {
      await this.db.client.withSession((session) =>
        session.withTransaction(
          () =>
            this.upsertMapping(records, syncedAt, { upsert: true, session }),
          { timeoutMS: 10000, writeConcern: { w: 'majority' } },
        ),
      );
      return;
    }

    await this.upsertMapping(records, syncedAt, {
      upsert: true,
      timeoutMS: 5000,
      writeConcern: { w: 1, journal: true },
    });
  }

  private async upsertMapping(
    { review, roleUser, overwriteExisting }: AssignmentReviewRecords,
    syncedAt: Date,
    options: UpdateOptions,
  ): Promise<void> {
    const mappingKey = {
      syncUniqueKey: `assignment-outbox:role-user:${roleUser.TicketRoleUserID}`,
    };
    const reviewKey = {
      syncUniqueKey: `assignment-outbox:review:${review.TicketAssignedReviewHistoryID}`,
    };

    // The listing starts from the review. Publish it only after its mapping exists.
    await this.db
      .collection('support_ticket_assigned_role_user_master')
      .updateOne(
        { TicketRoleUserID: roleUser.TicketRoleUserID },
        overwriteExisting
          ? { $set: { ...roleUser, syncedAt }, $setOnInsert: mappingKey }
          : { $setOnInsert: { ...roleUser, ...mappingKey, syncedAt } },
        options,
      );
    await this.db
      .collection('support_ticket_assigned_review_master')
      .updateOne(
        { TicketAssignedReviewHistoryID: review.TicketAssignedReviewHistoryID },
        overwriteExisting
          ? { $set: { ...review, syncedAt }, $setOnInsert: reviewKey }
          : { $setOnInsert: { ...review, ...reviewKey, syncedAt } },
        options,
      );
  }
}
