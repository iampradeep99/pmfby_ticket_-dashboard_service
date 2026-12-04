// Run with mongosh against the intended krph_db deployment after pausing legacy writes.
const ticketDb = db.getSiblingDB('krph_db');
const identities = [
  {
    collection: 'support_ticket_assigned_review_master',
    field: 'TicketAssignedReviewHistoryID',
    index: 'uq_ticket_assigned_review_history_id',
  },
  {
    collection: 'support_ticket_assigned_role_user_master',
    field: 'TicketRoleUserID',
    index: 'uq_ticket_role_user_id',
  },
];

// Check both collections before building either index. Existing data is left for
// the operator to reconcile with MySQL if a source identity is missing or reused.
for (const { collection, field } of identities) {
  const records = ticketDb.getCollection(collection);
  const invalid = records.findOne(
    { $expr: { $not: [{ $isNumber: '$' + field }] } },
    { _id: 1 },
  );
  if (invalid) {
    throw new Error(
      collection +
        ' has a non-numeric or missing ' +
        field +
        ' at ' +
        invalid._id,
    );
  }

  const duplicates = records
    .aggregate([
      { $group: { _id: '$' + field, count: { $sum: 1 } } },
      { $match: { count: { $gt: 1 } } },
      { $limit: 1 },
    ])
    .toArray();
  if (duplicates.length) {
    throw new Error(
      collection + ' has a duplicate ' + field + ': ' + duplicates[0]._id,
    );
  }
}

for (const { collection, field, index } of identities) {
  const records = ticketDb.getCollection(collection);
  const existing = ticketDb.getCollectionInfos({ name: collection }).length
    ? records
        .getIndexes()
        .find(
          ({ key, unique, sparse, partialFilterExpression }) =>
            unique &&
            !sparse &&
            !partialFilterExpression &&
            Object.keys(key).length === 1 &&
            (key[field] === 1 || key[field] === -1),
        )
    : undefined;
  print(
    collection +
      ': ' +
      (existing?.name ??
        records.createIndex(
          { [field]: 1 },
          {
            name: index,
            unique: true,
          },
        )),
  );
}
