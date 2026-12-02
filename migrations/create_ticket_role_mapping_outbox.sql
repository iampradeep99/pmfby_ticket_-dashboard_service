CREATE TABLE IF NOT EXISTS krishi_rakshak_pro.krph_ticket_role_mapping_outbox (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  ticket_id BIGINT UNSIGNED NOT NULL,
  payload JSON NOT NULL,
  available_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  synced_at DATETIME(3) NULL DEFAULT NULL,
  PRIMARY KEY (id),
  KEY ix_role_mapping_outbox_ready (synced_at, available_at, id),
  KEY ix_role_mapping_outbox_ticket (ticket_id, synced_at, id)
) ENGINE = InnoDB;
