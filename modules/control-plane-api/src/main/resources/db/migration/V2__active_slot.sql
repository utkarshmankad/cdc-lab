-- The lab has a single source PostgreSQL cluster. Slot names are cluster-wide.
CREATE UNIQUE INDEX uq_cdc_sources_slot_active ON cdc_sources(slot_name)
    WHERE status <> 'DELETED';
